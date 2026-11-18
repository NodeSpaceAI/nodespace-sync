//! The daemon's side of the membership replay: the environment the worker runs in (the
//! signed-in session, the cloud call, the workspace status, the token refresh) and the task
//! that runs it. The worker itself and every decision are in `nodespace_sync`.
//!
//! The task is inert until an intent is recorded: with an empty queue it only waits.

use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nodespace_sync::membership_replay::WorkspaceState;
use nodespace_sync::membership_worker::{self, HttpAnswer, ReplayEnv, Sent, SessionView};
use nodespace_sync::pull::membership::call_membership_rpc_detailed;
use serde_json::Value;
use tracing::warn;

use super::identity::jwt_subject;
use super::status::{check_workspace_status, WorkspaceStatus};
use super::CloudSyncSvc;

/// How long a read of the workspace status is trusted when no refusal asks for a new one.
const STATUS_TTL: Duration = Duration::from_secs(60);

/// The worker's view of the daemon.
pub(super) struct SvcEnv {
    svc: CloudSyncSvc,
    status: StdMutex<Option<(Instant, WorkspaceState)>>,
}

impl SvcEnv {
    pub(super) fn new(svc: CloudSyncSvc) -> Self {
        Self {
            svc,
            status: StdMutex::new(None),
        }
    }

    fn cached_status(&self) -> Option<WorkspaceState> {
        let guard = self.status.lock().unwrap_or_else(|p| p.into_inner());
        guard
            .as_ref()
            .filter(|(at, _)| at.elapsed() < STATUS_TTL)
            .map(|(_, s)| *s)
    }

    fn remember(&self, state: Option<WorkspaceState>) {
        let mut guard = self.status.lock().unwrap_or_else(|p| p.into_inner());
        *guard = state.map(|s| (Instant::now(), s));
    }

    /// Read the workspace status of `schema` from the cloud, as the signed-in account.
    async fn read_status(&self, schema: &str) -> WorkspaceState {
        let Some(jwt) = self.svc.token_store.current().await.map(|t| t.access_token) else {
            return WorkspaceState::Unverified;
        };
        let mut config = self.svc.config.clone();
        config.schema = schema.to_string();
        match check_workspace_status(&config, &jwt).await {
            WorkspaceStatus::Active => WorkspaceState::Active,
            WorkspaceStatus::Suspended => WorkspaceState::Suspended,
            WorkspaceStatus::Removed => WorkspaceState::Removed,
            WorkspaceStatus::Unverified => WorkspaceState::Unverified,
        }
    }
}

impl ReplayEnv for SvcEnv {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }

    async fn active_db_id(&self) -> String {
        self.svc.active_or_default_db_id().await
    }

    async fn session(&self) -> SessionView {
        let token = self.svc.token_store.current().await;
        let signed_in_uid = token.as_ref().and_then(|t| jwt_subject(&t.access_token));
        let bound_schema = self.svc.active_schema().await;
        let workspace = if signed_in_uid.is_none() || bound_schema.is_empty() {
            WorkspaceState::Unverified
        } else if let Some(cached) = self.cached_status() {
            cached
        } else {
            let state = self.read_status(&bound_schema).await;
            // An unverified read is not remembered: the next look asks again.
            self.remember((state != WorkspaceState::Unverified).then_some(state));
            state
        };
        SessionView {
            signed_in_uid,
            bound_schema,
            workspace,
        }
    }

    async fn send(&self, schema: &str, rpc: &str, args: &Value) -> Sent {
        let Some(jwt) = self.svc.token_store.current().await.map(|t| t.access_token) else {
            return Sent::TransportFailure;
        };
        let http = match super::bounded_http_client() {
            Ok(h) => h,
            Err(e) => {
                warn!(error = %e, "membership replay: no HTTP client");
                return Sent::TransportFailure;
            }
        };
        match call_membership_rpc_detailed(
            &http,
            &self.svc.config.base_url,
            &self.svc.config.anon_key,
            schema,
            &jwt,
            rpc,
            args,
        )
        .await
        {
            Ok(a) => Sent::Answer(HttpAnswer {
                status: a.status,
                body: a.body,
                retry_after: a.retry_after,
            }),
            // No arguments or addresses in the log: the error names the function only.
            Err(e) => {
                warn!(rpc, error = %e, "membership replay: the call failed");
                Sent::TransportFailure
            }
        }
    }

    async fn recheck_status(&self, schema: &str) {
        let state = self.read_status(schema).await;
        self.remember((state != WorkspaceState::Unverified).then_some(state));
    }

    async fn refresh_session(&self) {
        let _ = self
            .svc
            .handles()
            .refresh_if_due(&self.svc.config.user_id)
            .await;
    }
}

impl CloudSyncSvc {
    /// Start the membership replay task. It runs until the daemon stops, and does nothing
    /// while the queue is empty.
    pub fn start_membership_worker(&self) {
        let env = SvcEnv::new(self.clone());
        let queue = self.membership_queue.clone();
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            membership_worker::run(&queue, &env, &cancel).await;
        });
    }
}
