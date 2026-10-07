//! Switch the daemon's active cloud-sync database (ADR-053 single-active sync).
//!
//! The CLI routes reads/writes per-request via the `x-ns-database-id` header, but
//! it has no CloudSyncService client — so this example is the headless trigger for
//! re-targeting *sync* to follow a switched database. It dials the Sync daemon's
//! UDS and calls `ActivateDatabase(<db_id>)`: the daemon deactivates the outgoing
//! tenant's session and, if the target database is bound to a tenant, starts a
//! fresh sync session against it. An empty id deactivates (go local-only).
//!
//! Usage:
//!   cargo run -p nodespaced-sync --example activate_db -- <socket_path> <database_id>
//!   cargo run -p nodespaced-sync --example activate_db -- <socket_path>          # deactivate
//!
//! Example (headless 3-tenant switch validation):
//!   DB_B=$(NODESPACED_SOCKET=/tmp/ns/a.sock nodespace database list ...)   # pick an id
//!   cargo run -p nodespaced-sync --example activate_db -- /tmp/ns/a.sock "$DB_B"

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

pub mod pb {
    tonic::include_proto!("nodespace.sync.v1");
}

use pb::cloud_sync_service_client::CloudSyncServiceClient;
use pb::ActivateDatabaseRequest;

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
        .context("usage: activate_db <socket_path> [database_id]")?;
    // An omitted database id means "deactivate" (go local-only).
    let database_id = args.next().unwrap_or_default();

    let mut client = CloudSyncServiceClient::new(uds(socket.clone()).await?);
    println!("✓ connected to daemon at {socket}");

    let resp = client
        .activate_database(ActivateDatabaseRequest {
            database_id: database_id.clone(),
        })
        .await
        .context("ActivateDatabase RPC")?
        .into_inner();

    if database_id.is_empty() {
        println!("✓ deactivated cloud sync (daemon is now local-only)");
    } else if resp.synced {
        println!(
            "✓ activated database {database_id} — syncing to tenant schema '{}'",
            resp.schema
        );
    } else {
        println!(
            "✓ activated database {database_id} — local-only (no bound tenant, no cloud session)"
        );
    }
    Ok(())
}
