//! Bind a local database to a workspace with the signed-in session (ADR-096
//! section 5). The CLI creates databases (`nodespace database create`) but has no
//! CloudSyncService client to bind them. The daemon must already hold a session
//! (sign in first); it reads discovery itself, calls `bind_identity` and answers with
//! the typed outcome. A successful bind then waits for `ConfirmFirstSync`.
//!
//! Usage:
//!   cargo run -p nodespaced-sync --example bind_tenant -- <socket> <db_id> <tenant_schema> [person_node_id]
//!   cargo run -p nodespaced-sync --example bind_tenant -- <socket> <db_id>            # unbind
//!
//! The database is made the active one first: the RPC binds the active database.

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

pub mod pb {
    tonic::include_proto!("nodespace.sync.v1");
}

use pb::cloud_sync_service_client::CloudSyncServiceClient;
use pb::{ActivateDatabaseRequest, BindTenantRequest};

async fn uds(path: String) -> Result<Channel> {
    Endpoint::try_from("http://[::]:50051")?
        .connect_with_connector(service_fn(move |_: Uri| {
            let path = path.clone();
            async move {
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                    UnixStream::connect(path).await?,
                ))
            }
        }))
        .await
        .context("connect UDS")
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let socket = args
        .next()
        .context("usage: bind_tenant <socket> <db_id> <tenant_schema> [person_node_id]")?;
    let database_id = args.next().context("missing <db_id>")?;
    // An omitted schema means "unbind" (go local-only).
    let tenant_schema = args.next().unwrap_or_default();
    let person_node_id = args.next().unwrap_or_default();

    let mut client = CloudSyncServiceClient::new(uds(socket.clone()).await?);
    println!("✓ connected to daemon at {socket}");

    client
        .activate_database(ActivateDatabaseRequest {
            database_id: database_id.clone(),
        })
        .await
        .context("ActivateDatabase RPC")?;
    let resp = client
        .bind_tenant(BindTenantRequest {
            tenant_schema: tenant_schema.clone(),
            person_node_id,
        })
        .await
        .context("BindTenant RPC")?
        .into_inner();

    if tenant_schema.is_empty() {
        println!("✓ unbound database {database_id} — now local-only");
    } else if resp.message.is_empty() {
        println!(
            "✓ bound database {database_id} to workspace '{}' as person {} (outcome {:?}) — waiting for ConfirmFirstSync",
            resp.tenant_schema,
            resp.person_node_id,
            pb::BindOutcome::try_from(resp.outcome)
        );
    } else {
        println!("✗ not bound: {}", resp.message);
    }
    Ok(())
}
