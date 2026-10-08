//! The first-sync confirmation (ADR-096 section 5, "First sync needs confirmation").
//!
//! Binding a workspace never pushes the person's local content until the person
//! confirms. A freshly bound database therefore does not start its sync session:
//! the session's launch data is parked here, the status stream reports
//! `AWAITING_FIRST_SYNC_CONFIRMATION` with the workspace name and the number of
//! nodes the first push would share, and `ConfirmFirstSync` starts the session
//! with `sync_enabled` set.
//!
//! Declining or closing the prompt is not calling `ConfirmFirstSync`: the database
//! stays bound, nothing is pushed, and the prompt comes back the next time the
//! daemon starts the session.

use std::sync::Arc;

use nodespace_core::NodeService;
use tokio::sync::{watch, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{spawn_orchestrator, OrchestratorHandles, SyncConfig};
use crate::pb::sync_status_event::State as PbState;
use crate::pb::{FirstSyncPrompt, SyncStatusEvent};

/// Everything `spawn_orchestrator` needs, held until the person confirms.
pub struct Launch {
    pub handles: OrchestratorHandles,
    pub node_service: Arc<NodeService>,
    pub config: SyncConfig,
    /// The session's cancel token (from `SessionRegistrar::begin`).
    pub child: CancellationToken,
    /// The signed-in person's email for the status event; empty when unknown.
    pub user_email: String,
}

struct Pending {
    launch: Launch,
}

/// Why a confirmation could not start the session.
#[derive(Debug, PartialEq, Eq)]
pub enum ConfirmError {
    /// No first sync is waiting for confirmation.
    NothingPending,
    /// The session that was waiting ended (sign-out, a database switch): the
    /// person has to sign in again.
    SessionEnded,
    /// The consent flag could not be written.
    Failed(String),
}

/// What `start_or_await` did.
#[derive(Debug, PartialEq, Eq)]
pub enum Started {
    /// The database had already been confirmed: the session is running.
    Running,
    /// The session is held for the person's confirmation.
    AwaitingConfirmation,
}

/// The parked launch of an unconfirmed first sync, shared by every path that
/// would start a session (sign-in, database switch, daemon start).
#[derive(Clone)]
pub struct FirstSyncGate {
    pending: Arc<Mutex<Option<Pending>>>,
    status_tx: watch::Sender<SyncStatusEvent>,
}

impl FirstSyncGate {
    pub fn new(status_tx: watch::Sender<SyncStatusEvent>) -> Self {
        Self {
            pending: Arc::new(Mutex::new(None)),
            status_tx,
        }
    }

    /// Start the session when the database's first sync is already confirmed
    /// (`sync_enabled`); otherwise park it and ask. An unreadable flag counts as
    /// unconfirmed: the safe direction is to withhold.
    pub async fn start_or_await(&self, launch: Launch) -> Started {
        let confirmed = crate::sync_settings::get_sync_enabled(&launch.node_service)
            .await
            .unwrap_or_else(|e| {
                warn!(error = %e, "first sync: reading sync_enabled failed; asking for confirmation");
                false
            });
        if confirmed {
            self.pending.lock().await.take();
            spawn_orchestrator(
                launch.handles,
                launch.node_service,
                launch.config,
                self.status_tx.clone(),
                launch.child,
            );
            return Started::Running;
        }

        let workspace_name = launch
            .handles
            .sync_state
            .lock()
            .await
            .workspace_name()
            .map(str::to_string)
            .unwrap_or_else(|| launch.config.schema.clone());
        let node_count = match super::bind::count_nodes_to_share(
            &launch.node_service,
            &launch.handles.sync_state,
        )
        .await
        {
            Ok(n) => n,
            Err(e) => {
                warn!(error = %e, "first sync: counting the nodes to share failed");
                0
            }
        };
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::AwaitingFirstSyncConfirmation as i32,
            detail: format!("Confirm the first sync of {workspace_name}"),
            user_email: launch.user_email.clone(),
            first_sync: Some(FirstSyncPrompt {
                workspace_name,
                node_count,
            }),
        });
        info!(
            node_count,
            "first sync: waiting for the person's confirmation; nothing is pushed"
        );
        *self.pending.lock().await = Some(Pending { launch });
        Started::AwaitingConfirmation
    }

    /// The person confirmed: opt the database into pushing and start its session.
    pub async fn confirm(&self) -> Result<(), ConfirmError> {
        let mut slot = self.pending.lock().await;
        let Some(pending) = slot.take() else {
            return Err(ConfirmError::NothingPending);
        };
        if pending.launch.child.is_cancelled() {
            return Err(ConfirmError::SessionEnded);
        }
        if let Err(e) =
            crate::sync_settings::set_sync_enabled(&pending.launch.node_service, true).await
        {
            let msg = e.to_string();
            *slot = Some(pending);
            return Err(ConfirmError::Failed(msg));
        }
        let Launch {
            handles,
            node_service,
            config,
            child,
            ..
        } = pending.launch;
        spawn_orchestrator(handles, node_service, config, self.status_tx.clone(), child);
        Ok(())
    }

    /// Forget a parked first sync (sign-out, a database switch, an unbind).
    pub async fn clear(&self) {
        self.pending.lock().await.take();
    }

    /// Is a first sync waiting for confirmation?
    #[cfg(test)]
    pub async fn is_pending(&self) -> bool {
        self.pending.lock().await.is_some()
    }
}
