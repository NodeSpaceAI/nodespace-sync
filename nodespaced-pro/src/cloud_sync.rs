//! `CloudSyncService` gRPC adapter.
//!
//! Owns:
//! - A `watch::Sender<SyncStatusEvent>` that drives the
//!   `WatchSyncStatus` stream. `Watch` semantics (last-value-wins,
//!   no buffering) match what UI subscribers actually want — they
//!   render the current state, not a backlog.
//! - The Pro CLI args (worker URL, cloud endpoint, namespace, etc.)
//!   so `InitiateOAuth` knows what to call.
//!
//! ## InitiateOAuth flow
//!
//! 1. Status → `AUTHENTICATING`
//! 2. Spawn the PKCE flow in a background task (browser opens,
//!    localhost listener accepts the callback, code is exchanged
//!    for a JWT).
//! 3. Connect a `surrealdb` handle to the cloud endpoint, call
//!    `db.authenticate(jwt)`.
//! 4. Status → `CONNECTED`.
//!
//! Wiring the full `nodespace_sync::CloudSyncService` orchestrator
//! (push/pull/echo/stamp pipeline) on top of the authenticated db
//! handle is the next chunk; the daemon currently parks the
//! authenticated db handle in `AppState` and surfaces `CONNECTED`
//! without spawning the loops. Tracked in #40's remaining scope.

use std::time::Duration;

use anyhow::Context;
use surrealdb::engine::any;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};
use tracing::{error, info};

use crate::auth::Pkce;
use crate::pb::cloud_sync_service_server::CloudSyncService as CloudSyncServiceGrpc;
use crate::pb::sync_status_event::State as PbState;
use crate::pb::{
    InitiateOAuthRequest, InitiateOAuthResponse, MigrationProgressEvent, MigrationRequest,
    SyncStatusEvent, TriggerSyncRequest, TriggerSyncResponse, WatchSyncStatusRequest,
};

/// Per-daemon Pro config. Captured from CLI args at startup.
#[derive(Debug, Clone)]
pub struct ProConfig {
    pub cloud_endpoint: String,
    pub namespace: String,
    pub database: String,
}

/// gRPC service state.
///
/// Note: the upcoming orchestrator wiring (#40 remaining scope) will
/// need `Arc<NodeService>` here to drive the apply closure. Add it
/// back at that point — keeping it out for now per the no-dead-code
/// rule in CLAUDE.md.
pub struct CloudSyncSvc {
    pub config: ProConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    status_rx: watch::Receiver<SyncStatusEvent>,
}

impl CloudSyncSvc {
    pub fn new(config: ProConfig) -> Self {
        let init = SyncStatusEvent {
            state: PbState::Disconnected as i32,
            detail: "daemon boot — no sign-in attempt yet".into(),
        };
        let (status_tx, status_rx) = watch::channel(init);
        Self {
            config,
            status_tx,
            status_rx,
        }
    }
}

#[tonic::async_trait]
impl CloudSyncServiceGrpc for CloudSyncSvc {
    async fn initiate_o_auth(
        &self,
        req: Request<InitiateOAuthRequest>,
    ) -> Result<Response<InitiateOAuthResponse>, Status> {
        let req = req.into_inner();
        let worker_url = req.worker_url.clone();
        let user_hint = req.user_hint.clone();
        let attempt_id = uuid::Uuid::new_v4().to_string();
        info!(attempt = %attempt_id, worker = %worker_url, "InitiateOAuth: starting");

        // Snapshot what the background task needs. The handler
        // returns immediately so the gRPC client can subscribe to
        // WatchSyncStatus and follow along.
        let status_tx = self.status_tx.clone();
        let cloud_endpoint = self.config.cloud_endpoint.clone();
        let namespace = self.config.namespace.clone();
        let database = self.config.database.clone();

        tokio::spawn(async move {
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Authenticating as i32,
                detail: format!("opening browser to {worker_url}"),
            });

            let pkce = Pkce {
                worker_url: worker_url.clone(),
                user_hint,
                timeout: Duration::from_secs(300),
            };
            let outcome = match pkce.run().await {
                Ok(o) => o,
                Err(e) => {
                    error!(error = %e, "PKCE failed");
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::Error as i32,
                        detail: format!("PKCE failed: {e}"),
                    });
                    return;
                }
            };

            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Connecting as i32,
                detail: format!("authenticating against {cloud_endpoint}"),
            });

            let connect_result = (async {
                let db = any::connect(&cloud_endpoint)
                    .await
                    .with_context(|| format!("connect {cloud_endpoint}"))?;
                db.use_ns(&namespace).use_db(&database).await?;
                db.authenticate(outcome.jwt).await?;
                anyhow::Ok(db)
            })
            .await;

            match connect_result {
                Ok(_db) => {
                    // TODO(#40): pass `db` to `nodespace_sync::CloudSyncService::new(...)`
                    // and spawn the orchestrator. For now the daemon
                    // surfaces CONNECTED but doesn't push/pull yet.
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::Connected as i32,
                        detail: "authenticated — orchestrator wiring pending (#40)".into(),
                    });
                }
                Err(e) => {
                    error!(error = %e, "cloud authenticate failed");
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::Error as i32,
                        detail: format!("cloud authenticate failed: {e}"),
                    });
                }
            }
        });

        Ok(Response::new(InitiateOAuthResponse { attempt_id }))
    }

    type InitiateMigrationStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<MigrationProgressEvent, Status>>
                + Send
                + 'static,
        >,
    >;

    async fn initiate_migration(
        &self,
        _req: Request<MigrationRequest>,
    ) -> Result<Response<Self::InitiateMigrationStream>, Status> {
        Err(Status::unimplemented(
            "InitiateMigration: pending — needs bulk-stamping pipeline (#16)",
        ))
    }

    type WatchSyncStatusStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<SyncStatusEvent, Status>> + Send + 'static>,
    >;

    async fn watch_sync_status(
        &self,
        _req: Request<WatchSyncStatusRequest>,
    ) -> Result<Response<Self::WatchSyncStatusStream>, Status> {
        // `WatchStream::new` emits the current value immediately, so
        // the client gets the latest state without waiting for the
        // next transition. Subsequent transitions are coalesced by
        // the watch channel (last-value-wins) — fine for a UI pill.
        let stream = WatchStream::new(self.status_rx.clone()).map(Ok);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn trigger_sync(
        &self,
        _req: Request<TriggerSyncRequest>,
    ) -> Result<Response<TriggerSyncResponse>, Status> {
        Err(Status::unimplemented(
            "TriggerSync: pending — needs orchestrator handle (#40)",
        ))
    }
}
