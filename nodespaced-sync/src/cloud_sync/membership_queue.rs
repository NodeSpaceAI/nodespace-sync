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
use nodespace_sync::state::WorkspaceTerminal;
use serde_json::Value;
use tracing::warn;

use super::identity::jwt_subject;
use super::status::{check_workspace_status, WorkspaceStatus};
use super::CloudSyncSvc;
use crate::auth::TokenStore;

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

/// Mark the stored token due for a refresh (its recorded expiry becomes `now`), only if the
/// store still holds the session that was read: a sign-out or a sign-in as another account
/// that lands in between must stand, so the write is a compare-and-set on the refresh token.
/// Without a refresh token there is nothing to refresh with and nothing is written.
/// `between` runs after the read and before the write (a seam for the test).
async fn mark_token_due<F, Fut>(store: &TokenStore, now: DateTime<Utc>, between: F) -> bool
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let Some(mut entry) = store.current().await else {
        return false;
    };
    let Some(refresh_token) = entry.refresh_token.clone() else {
        return false;
    };
    entry.expires_at = now;
    between().await;
    store.set_if_refresh_token(&refresh_token, entry).await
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
        mark_token_due(&self.svc.token_store, Utc::now(), || async {}).await;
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
        let svc = self.clone();
        tokio::spawn(async move {
            // Before anything is replayed: a database that was removed from its workspace leaves
            // no queue or cached people lists behind, even if it was never opened again.
            svc.sweep_removed_membership_data().await;
            membership_worker::run(&queue, &env, &cancel).await;
        });
    }

    /// Drop the queued changes and cached people lists of every registered database whose
    /// workspace is recorded as removed (or its wipe pending). A database with no sync-state
    /// file has nothing recorded and is left alone.
    pub(crate) async fn sweep_removed_membership_data(&self) {
        let ids: Vec<String> = self
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .map(|l| l.entry.id.to_string())
            .collect();
        for id in ids {
            let on_disk = id == self.default_db_id
                || super::sync_state_path(&self.state_root, &self.config.user_id, &id).exists();
            if !on_disk {
                continue;
            }
            let state = match self.sync_state_of(&id).await {
                Ok(state) => state,
                Err(e) => {
                    warn!(error = %e, "could not read a database's workspace state to sweep its membership files");
                    continue;
                }
            };
            let removed = matches!(
                state.lock().await.workspace_terminal(),
                Some(WorkspaceTerminal::Removed | WorkspaceTerminal::RemovedPendingWipe)
            );
            if removed {
                self.discard_membership_data(&id).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_removed_workspace_drops_the_cache_of_its_database_and_no_other() {
        use nodespace_sync::membership_read_cache::{cache_path, record_people};
        use nodespace_sync::state::{SyncStateManager, WorkspaceTerminal};
        for (terminal, gone) in [
            (None, false),
            (Some(WorkspaceTerminal::Suspended), false),
            (Some(WorkspaceTerminal::Removed), true),
            (Some(WorkspaceTerminal::RemovedPendingWipe), true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let state =
                SyncStateManager::load(super::super::sync_state_path(root, "alice", "db-1"))
                    .unwrap();
            let state = std::sync::Arc::new(tokio::sync::Mutex::new(state));
            if let Some(t) = terminal {
                state.lock().await.set_workspace_terminal(t);
            }
            for (acct, db) in [("a1", "db-1"), ("a2", "db-1"), ("a1", "db-2")] {
                record_people(root, acct, db, "t", acct, vec![], chrono::Utc::now()).unwrap();
            }
            super::super::discard_membership_cache_if_removed(root, "alice", &state).await;
            for (acct, db, mine) in [
                ("a1", "db-1", true),
                ("a2", "db-1", true),
                ("a1", "db-2", false),
            ] {
                assert_eq!(
                    !cache_path(root, acct, db).unwrap().exists(),
                    gone && mine,
                    "{terminal:?} {acct} {db}"
                );
            }
        }
    }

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

    fn entry(
        access: &str,
        refresh: Option<&str>,
        expires_in_hours: i64,
    ) -> crate::auth::TokenEntry {
        crate::auth::TokenEntry {
            access_token: access.into(),
            refresh_token: refresh.map(Into::into),
            expires_at: Utc::now() + chrono::Duration::hours(expires_in_hours),
        }
    }

    #[tokio::test]
    async fn marking_the_token_due_changes_only_its_expiry_and_only_if_it_is_still_the_same_session(
    ) {
        let now = Utc::now();
        // The session is still there: only the expiry moves.
        let store = TokenStore::new();
        store.set(entry("a1", Some("rt1"), 1)).await;
        assert!(mark_token_due(&store, now, || async {}).await);
        let cur = store.current().await.unwrap();
        assert_eq!(
            (cur.access_token.as_str(), cur.refresh_token.as_deref()),
            ("a1", Some("rt1"))
        );
        assert_eq!(cur.expires_at, now);
        // A sign-out lands between the read and the write: it stands.
        let store = TokenStore::new();
        store.set(entry("a1", Some("rt1"), 1)).await;
        let s2 = store.clone();
        assert!(!mark_token_due(&store, now, || async move { s2.clear().await }).await);
        assert!(
            store.current().await.is_none(),
            "the sign-out was not undone"
        );
        // A sign-in as another account lands in between: the new session is kept.
        let store = TokenStore::new();
        store.set(entry("a1", Some("rt1"), 1)).await;
        let s2 = store.clone();
        let later = now + chrono::Duration::hours(5);
        assert!(
            !mark_token_due(&store, now, || async move {
                s2.set(entry("b9", Some("rt-other"), 9)).await;
            })
            .await
        );
        let cur = store.current().await.unwrap();
        assert_eq!(cur.access_token, "b9");
        assert!(
            cur.expires_at > later,
            "the new account's expiry was not touched"
        );
        // No refresh token: nothing to force, nothing written.
        let store = TokenStore::new();
        store.set(entry("a1", None, 1)).await;
        let before = store.current().await.unwrap().expires_at;
        assert!(!mark_token_due(&store, now, || async {}).await);
        assert_eq!(store.current().await.unwrap().expires_at, before);
        // Signed out: nothing.
        assert!(!mark_token_due(&TokenStore::new(), now, || async {}).await);
    }
}
