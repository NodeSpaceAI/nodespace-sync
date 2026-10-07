//! Bind a local database to a cloud tenant and start syncing it (ADR-053
//! per-database cloud sync). This is the headless trigger for turning a
//! freshly-created, local-only database into a synced tenant — the CLI creates
//! databases (`nodespace database create`) but has no CloudSyncService client to
//! bind + activate them.
//!
//! Usage:
//!   cargo run -p nodespaced-sync --example bind_tenant -- <socket> <db_id> <schema> [collection]
//!   cargo run -p nodespaced-sync --example bind_tenant -- <socket> <db_id>            # unbind
//!
//! Example (headless multi-tenant switch validation):
//!   DBB=$(NODESPACED_SOCKET=/tmp/ns/a.sock nodespace database create "Demo" ...)
//!   cargo run -p nodespaced-sync --example bind_tenant -- /tmp/ns/a.sock "$DBB" tenant_demo c0000000-...-001

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

pub mod pb {
    tonic::include_proto!("nodespace.sync.v1");
}

use pb::cloud_sync_service_client::CloudSyncServiceClient;
use pb::BindTenantRequest;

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
        .context("usage: bind_tenant <socket> <db_id> <schema> [collection]")?;
    let database_id = args.next().context("missing <db_id>")?;
    // An omitted schema means "unbind" (go local-only).
    let schema = args.next().unwrap_or_default();
    let collection = args.next().unwrap_or_default();

    let mut client = CloudSyncServiceClient::new(uds(socket.clone()).await?);
    println!("✓ connected to daemon at {socket}");

    let resp = client
        .bind_tenant(BindTenantRequest {
            database_id: database_id.clone(),
            schema: schema.clone(),
            collection,
        })
        .await
        .context("BindTenant RPC")?
        .into_inner();

    if schema.is_empty() {
        println!("✓ unbound database {database_id} — now local-only");
    } else if resp.synced {
        println!(
            "✓ bound database {database_id} to tenant '{}' — syncing",
            resp.schema
        );
    } else {
        println!("✓ bound database {database_id} to tenant '{schema}' — no session started");
    }
    Ok(())
}
