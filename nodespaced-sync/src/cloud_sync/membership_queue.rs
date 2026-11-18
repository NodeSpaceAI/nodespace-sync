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

/// The last read of the workspace status, good only for the account and workspace it was
/// read for: another account or another workspace has a status of its own.
#[derive(Default)]
struct StatusMemory {
    entry: Option<(String, String, Instant, WorkspaceState)>,
}

impl StatusMemory {
    fn get(&self, uid: &str, schema: &str, now: Instant) -> Option<WorkspaceState> {
        self.entry
            .as_ref()
            .filter(|(u, sc, at, _)| {
                u == uid && sc == schema && now.duration_since(*at) < STATUS_TTL
            })
            .map(|(_, _, _, state)| *state)
    }

    fn put(&mut self, uid: &str, schema: &str, now: Instant, state: WorkspaceState) {
        self.entry = Some((uid.to_string(), schema.to_string(), now, state));
    }
}

/// The worker's view of the daemon.
pub(super) struct SvcEnv {
    svc: CloudSyncSvc,
    status: StdMutex<StatusMemory>,
}

impl SvcEnv {
    pub(super) fn new(svc: CloudSyncSvc) -> Self {
        Self {
            svc,
            status: StdMutex::new(StatusMemory::default()),
        }
    }

    fn remember(&self, uid: &str, schema: &str, state: WorkspaceState) {
        // An unverified read is not remembered: the next look asks again.
        if state != WorkspaceState::Unverified {
            let mut guard = self.status.lock().unwrap_or_else(|p| p.into_inner());
            guard.put(uid, schema, Instant::now(), state);
        }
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
        let workspace = match &signed_in_uid {
            Some(uid) if !bound_schema.is_empty() => {
                let cached = {
                    let guard = self.status.lock().unwrap_or_else(|p| p.into_inner());
                    guard.get(uid, &bound_schema, Instant::now())
                };
                match cached {
                    Some(state) => state,
                    None => {
                        let state = self.read_status(&bound_schema).await;
                        self.remember(uid, &bound_schema, state);
                        state
                    }
                }
            }
            _ => WorkspaceState::Unverified,
        };
        SessionView {
            signed_in_uid,
            bound_schema,
            workspace,
        }
    }

    async fn send(&self, author_uid: &str, schema: &str, rpc: &str, args: &Value) -> Sent {
        // Only the account the change was made for may send it: a sign-in as someone else
        // can land at any moment, and the token is read here, at the call.
        let Some(jwt) = self.svc.token_store.current().await.map(|t| t.access_token) else {
            return Sent::NotSent;
        };
        if jwt_subject(&jwt).as_deref() != Some(author_uid) {
            return Sent::NotSent;
        }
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
        let Some(uid) = self
            .svc
            .token_store
            .current()
            .await
            .and_then(|t| jwt_subject(&t.access_token))
        else {
            return;
        };
        let state = self.read_status(schema).await;
        self.remember(&uid, schema, state);
    }

    async fn refresh_session(&self) {
        // The cloud rejected the token, so it is no good whatever its recorded expiry says:
        // mark it due, then refresh (a still-fresh-looking token would otherwise be skipped
        // and the same rejection would repeat).
        if let Some(mut entry) = self.svc.token_store.current().await {
            entry.expires_at = Utc::now();
            self.svc.token_store.set(entry).await;
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_remembered_status_is_good_only_for_the_same_account_and_workspace_and_for_a_minute() {
        let mut m = StatusMemory::default();
        let t0 = Instant::now();
        assert_eq!(m.get("u1", "a", t0), None);
        m.put("u1", "a", t0, WorkspaceState::Active);
        assert_eq!(m.get("u1", "a", t0), Some(WorkspaceState::Active));
        // Another account, another workspace: nothing remembered for them.
        assert_eq!(m.get("u2", "a", t0), None);
        assert_eq!(m.get("u1", "b", t0), None);
        // Good for a minute, then asked again.
        assert_eq!(
            m.get("u1", "a", t0 + STATUS_TTL - Duration::from_millis(1)),
            Some(WorkspaceState::Active)
        );
        assert_eq!(m.get("u1", "a", t0 + STATUS_TTL), None);
        // A new read for another account replaces it; the first is no longer remembered.
        m.put("u2", "a", t0, WorkspaceState::Removed);
        assert_eq!(m.get("u2", "a", t0), Some(WorkspaceState::Removed));
        assert_eq!(m.get("u1", "a", t0), None);
    }
}
