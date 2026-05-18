//! `nodespaced-pro` — Pro-tier daemon binary.
//!
//! ## Composition
//!
//! - `SurrealStore` at `--db-path` (default `$HOME/.nodespace/daemon-pro-db`)
//! - `nodespace_core::NodeService` over the store
//! - gRPC `nodespace.v1.NodeService` via `nodespace_daemon::NodeServiceImpl`
//!   (embeddings disabled)
//! - gRPC `nodespace.pro.v1.CloudSyncService` via this crate's
//!   [`cloud_sync::CloudSyncSvc`]
//!
//! ## Sign-in paths
//!
//! - **PKCE** (production): UI calls `InitiateOAuth`, browser opens
//!   against the cloud-worker, daemon exchanges code for JWT, then
//!   spawns the `nodespace_sync::CloudSyncService` orchestrator on
//!   the authenticated handle.
//! - **`--auto-signin`** (dev/test only, gated by the
//!   `nodespace-sync/dev-auth` feature): the daemon signs in at
//!   boot via dev-auth and starts the orchestrator without a
//!   browser. Used by `examples/smoke.rs` to validate end-to-end
//!   propagation between two daemons.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use nodespace_core::{NodeService as CoreNodeService, SurrealStore};
use nodespace_daemon::{NodeServiceImpl, NodeServiceServer};
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tracing::{error, info};

mod auth;
mod cloud_sync;

/// Generated proto types for `nodespace.pro.v1`.
pub mod pb {
    tonic::include_proto!("nodespace.pro.v1");
}

use cloud_sync::{AutoSignin, CloudSyncSvc, ProConfig};
use pb::cloud_sync_service_server::CloudSyncServiceServer;

#[derive(Parser, Debug, Clone)]
#[command(name = "nodespaced-pro", about = "NodeSpace Pro-tier daemon")]
struct Args {
    /// gRPC bind address. ADR-031 default is loopback only.
    #[arg(long, env = "NODESPACED_ADDR", default_value = "[::1]:50051")]
    addr: SocketAddr,

    /// Local SurrealKV path. Two-daemon demo uses different paths so
    /// the two daemons don't race on the single-writer lock.
    #[arg(long, env = "NODESPACED_DB_PATH")]
    db_path: Option<PathBuf>,

    /// Cloud SurrealDB endpoint. Used by `InitiateOAuth` (or
    /// `--auto-signin`) to authenticate the daemon's outgoing handle.
    #[arg(
        long,
        env = "NODESPACED_PRO_CLOUD_ENDPOINT",
        default_value = "ws://127.0.0.1:8001"
    )]
    cloud_endpoint: String,

    /// Cloud namespace.
    #[arg(
        long,
        env = "NODESPACED_PRO_NAMESPACE",
        default_value = "nodespace_demo"
    )]
    namespace: String,

    /// Cloud database.
    #[arg(long, env = "NODESPACED_PRO_DATABASE", default_value = "main")]
    database: String,

    /// User identity. Picks the dev-auth account (`<id>@local`) and
    /// the `user:<id>` stamping tag. Two daemons MUST use distinct
    /// values.
    #[arg(long, env = "NODESPACED_PRO_USER_ID", default_value = "default")]
    user_id: String,

    /// Default access-tag collection. Two daemons MUST share at
    /// least one collection to see each other's nodes.
    #[arg(long, env = "NODESPACED_PRO_COLLECTION", default_value = "col:demo")]
    collection: String,

    /// Skip the PKCE flow and bring up the sync orchestrator at
    /// boot via dev-auth. Dev/test only.
    #[arg(long, env = "NODESPACED_PRO_AUTO_SIGNIN", default_value_t = false)]
    auto_signin: bool,
}

fn resolve_db_path(args: &Args) -> Result<PathBuf> {
    if let Some(p) = args.db_path.clone() {
        return Ok(p);
    }
    let home = std::env::var("HOME").context("HOME unset and --db-path not provided")?;
    Ok(PathBuf::from(home).join(".nodespace").join("daemon-pro-db"))
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let db_path = resolve_db_path(&args)?;
    if let Some(parent) = db_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create db parent dir {}", parent.display()))?;
    }
    info!(
        addr = %args.addr,
        db = %db_path.display(),
        cloud = %args.cloud_endpoint,
        user = %args.user_id,
        collection = %args.collection,
        auto_signin = args.auto_signin,
        "nodespaced-pro: starting"
    );

    // --- Local services ---------------------------------------------
    let mut store = Arc::new(
        SurrealStore::new(db_path.clone())
            .await
            .context("init SurrealStore")?,
    );
    let node_service = Arc::new(
        CoreNodeService::new(&mut store)
            .await
            .context("init NodeService")?,
    );

    let node_service_grpc = NodeServiceImpl::new(node_service.clone(), None);

    // --- Pro services -----------------------------------------------
    let cancel = CancellationToken::new();
    let pro_config = ProConfig {
        cloud_endpoint: args.cloud_endpoint.clone(),
        namespace: args.namespace.clone(),
        database: args.database.clone(),
        user_id: args.user_id.clone(),
        collection: args.collection.clone(),
    };
    let cloud_sync = CloudSyncSvc::new(pro_config.clone(), node_service.clone(), cancel.clone());
    let status_tx_for_auto = cloud_sync.status_tx_handle();

    // --- Optional auto-signin (dev/test) ----------------------------
    if args.auto_signin {
        let auto = AutoSignin {
            config: pro_config,
            node_service: node_service.clone(),
            status_tx: status_tx_for_auto,
            cancel: cancel.clone(),
        };
        tokio::spawn(async move {
            if let Err(e) = auto.run().await {
                error!(error = %e, "auto-signin failed");
            }
        });
    }

    // --- gRPC bind --------------------------------------------------
    info!(
        "gRPC: serving NodeService + CloudSyncService on {}",
        args.addr
    );
    let shutdown_cancel = cancel.clone();
    Server::builder()
        .add_service(NodeServiceServer::new(node_service_grpc))
        .add_service(CloudSyncServiceServer::new(cloud_sync))
        .serve_with_shutdown(args.addr, async move {
            shutdown_signal().await;
            shutdown_cancel.cancel();
        })
        .await
        .context("tonic server")?;

    info!("nodespaced-pro: shutdown complete");
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("install SIGTERM");
    let mut intr = signal(SignalKind::interrupt()).expect("install SIGINT");
    tokio::select! {
        _ = term.recv() => info!("SIGTERM received"),
        _ = intr.recv() => info!("SIGINT received"),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("Ctrl-C received");
}
