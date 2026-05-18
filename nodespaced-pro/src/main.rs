//! `nodespaced-pro` — Pro-tier daemon binary.
//!
//! ## What's wired today
//!
//! - SurrealStore at the configurable per-daemon `--db-path`.
//! - `nodespace_core::NodeService` over the store.
//! - gRPC `NodeService` (via `nodespace_daemon::NodeServiceImpl`) on
//!   the configurable `--addr`. Embeddings disabled.
//! - gRPC `CloudSyncService` (this crate's `cloud_sync::CloudSyncSvc`)
//!   with a working `WatchSyncStatus` stream and an `InitiateOAuth`
//!   handler that runs the full PKCE flow against the cloud-worker
//!   and authenticates the daemon's outgoing SurrealDB handle.
//!
//! ## What's not wired yet
//!
//! - The full push/pull/echo/stamp orchestrator from
//!   `nodespace_sync::CloudSyncService`. Authenticated db handle is
//!   parked after `InitiateOAuth` completes; spawning the
//!   orchestrator on top of it is the remaining #40 scope.
//! - Embeddings + agent sessions + import services from upstream
//!   `nodespace-daemon`. Out of scope for Pro day-1.
//! - System tray. Out of scope; we run headless.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use nodespace_core::{NodeService as CoreNodeService, SurrealStore};
use nodespace_daemon::{NodeServiceImpl, NodeServiceServer};
use tonic::transport::Server;
use tracing::info;

mod auth;
mod cloud_sync;

/// Generated proto types for `nodespace.pro.v1`.
pub mod pb {
    tonic::include_proto!("nodespace.pro.v1");
}

use cloud_sync::{CloudSyncSvc, ProConfig};
use pb::cloud_sync_service_server::CloudSyncServiceServer;

#[derive(Parser, Debug, Clone)]
#[command(name = "nodespaced-pro", about = "NodeSpace Pro-tier daemon")]
struct Args {
    /// gRPC bind address. ADR-031 default is loopback only.
    #[arg(long, env = "NODESPACED_ADDR", default_value = "[::1]:50051")]
    addr: SocketAddr,

    /// Local SurrealKV path. Two-window demo uses different paths so
    /// the two daemons don't race on the single-writer lock.
    #[arg(long, env = "NODESPACED_DB_PATH")]
    db_path: Option<PathBuf>,

    /// Cloud SurrealDB endpoint. Used during `InitiateOAuth` to
    /// authenticate the daemon's outgoing handle.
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

    // No embeddings (NLP model is optional; Pro day-1 demo skips it).
    let node_service_grpc = NodeServiceImpl::new(node_service.clone(), None);

    // --- Pro services -----------------------------------------------
    let cloud_sync = CloudSyncSvc::new(ProConfig {
        cloud_endpoint: args.cloud_endpoint.clone(),
        namespace: args.namespace.clone(),
        database: args.database.clone(),
    });
    let _ = &node_service; // held for orchestrator wiring (#40 follow-up)

    // --- gRPC bind --------------------------------------------------
    info!(
        "gRPC: serving NodeService + CloudSyncService on {}",
        args.addr
    );
    Server::builder()
        .add_service(NodeServiceServer::new(node_service_grpc))
        .add_service(CloudSyncServiceServer::new(cloud_sync))
        .serve_with_shutdown(args.addr, shutdown_signal())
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
