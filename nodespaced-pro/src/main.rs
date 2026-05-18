//! `nodespaced-pro` — Pro-tier daemon binary.
//!
//! ## Composition
//!
//! Mirrors `nodespace-daemon`'s startup (SurrealStore → NodeService →
//! `tonic::Server::builder()`) and adds `CloudSyncService` to the
//! server. The Tauri desktop app in `nodespace-core` is unchanged —
//! it probes for the Pro `CloudSyncService` at startup and shows
//! sync UI only when the probe succeeds.
//!
//! ## Status (May 18 scaffold)
//!
//! Day-1 scaffold: proto compiled, gRPC stub registered. Wiring the
//! real `nodespace_sync::CloudSyncService` orchestrator into the
//! handler is the next work item, tracked in #40's remaining scope.

use std::net::SocketAddr;

use anyhow::{Context, Result};
use clap::Parser;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use tracing::info;

/// Generated proto types for `nodespace.pro.v1`.
pub mod pb {
    tonic::include_proto!("nodespace.pro.v1");
}

use pb::cloud_sync_service_server::{CloudSyncService, CloudSyncServiceServer};
use pb::{
    InitiateOAuthRequest, InitiateOAuthResponse, MigrationProgressEvent, MigrationRequest,
    SyncStatusEvent, TriggerSyncRequest, TriggerSyncResponse, WatchSyncStatusRequest,
};

/// CLI flags. Two-daemon demo uses `NODESPACED_ADDR` to bind each
/// instance to a different port; the env var is the upstream
/// convention so the Tauri app picks it up unchanged.
#[derive(Parser, Debug, Clone)]
#[command(name = "nodespaced-pro", about = "NodeSpace Pro-tier daemon")]
struct Args {
    /// gRPC bind address. Defaults to `[::1]:50051` per ADR-031.
    #[arg(long, env = "NODESPACED_ADDR", default_value = "[::1]:50051")]
    addr: SocketAddr,
}

/// Stub implementation. Returns `Unimplemented` for every RPC except
/// `WatchSyncStatus`, which immediately yields a single
/// `DISCONNECTED` event so the Tauri frontend's capability probe
/// succeeds (i.e. "this server speaks Pro").
#[derive(Default)]
struct CloudSyncStub;

#[tonic::async_trait]
impl CloudSyncService for CloudSyncStub {
    async fn initiate_o_auth(
        &self,
        _req: Request<InitiateOAuthRequest>,
    ) -> Result<Response<InitiateOAuthResponse>, Status> {
        Err(Status::unimplemented(
            "InitiateOAuth: scaffold stub — wire PKCE handler from nodespace_sync (issue #40)",
        ))
    }

    type InitiateMigrationStream = ReceiverStream<Result<MigrationProgressEvent, Status>>;

    async fn initiate_migration(
        &self,
        _req: Request<MigrationRequest>,
    ) -> Result<Response<Self::InitiateMigrationStream>, Status> {
        Err(Status::unimplemented(
            "InitiateMigration: scaffold stub — wire migration service from nodespace_sync (issue #16)",
        ))
    }

    type WatchSyncStatusStream = ReceiverStream<Result<SyncStatusEvent, Status>>;

    async fn watch_sync_status(
        &self,
        _req: Request<WatchSyncStatusRequest>,
    ) -> Result<Response<Self::WatchSyncStatusStream>, Status> {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        // Send one DISCONNECTED event so the client's capability
        // probe completes successfully. Real wiring comes from the
        // orchestrator's `watch::Receiver<SyncStatus>` once the
        // service is composed (issue #40 remaining scope).
        let evt = SyncStatusEvent {
            state: pb::sync_status_event::State::Disconnected as i32,
            detail: "scaffold stub: orchestrator not yet wired".into(),
        };
        let _ = tx.send(Ok(evt)).await;
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn trigger_sync(
        &self,
        _req: Request<TriggerSyncRequest>,
    ) -> Result<Response<TriggerSyncResponse>, Status> {
        Err(Status::unimplemented(
            "TriggerSync: scaffold stub — wire orchestrator force-reconcile (issue #40)",
        ))
    }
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
    info!(addr = %args.addr, "nodespaced-pro: starting (scaffold)");

    Server::builder()
        .add_service(CloudSyncServiceServer::new(CloudSyncStub))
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
