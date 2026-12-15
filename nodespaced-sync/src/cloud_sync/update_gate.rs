//! The daemon's side of an app update: stop syncing, let the live session finish what it is
//! sending, and say whether it did, before the updater stops this process.
//!
//! Every cloud-sync session (the orchestrator loop and, around it, the supervisor that follows
//! a database the daemon reopens) is spawned on the gate's task tracker, so the gate can wait
//! for every one of them to end. Once the gate is held, a session that begins is cancelled as
//! it begins: nothing pushes again in this process.
//!
//! Ending a session is the same cancellation a database switch or a daemon shutdown uses. The
//! push consumer checks it between changes, never inside one, so the change it is sending
//! completes; the deletes it had not handled yet are recorded in the sync state's
//! pending-delete outbox and saved. A local create or edit that was not sent leaves no mark in
//! the sync state, and the connect sweep of the next start finds it by comparing the database
//! with the sync state. Nothing waiting to sync lives only in memory.

use std::future::Future;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// How long `PrepareForUpdate` waits for the live session when the request names no limit.
pub const DEFAULT_PREPARE_LIMIT: Duration = Duration::from_secs(60);

/// The longest wait a request may ask for.
pub const MAX_PREPARE_LIMIT: Duration = Duration::from_secs(300);

/// The wait for a request's `timeout_secs`: 0 is the default, anything above the maximum is
/// the maximum.
pub fn prepare_limit(timeout_secs: u32) -> Duration {
    if timeout_secs == 0 {
        DEFAULT_PREPARE_LIMIT
    } else {
        Duration::from_secs(u64::from(timeout_secs)).min(MAX_PREPARE_LIMIT)
    }
}

/// Shared by the service, its session registrar and every session's handles.
#[derive(Clone, Default)]
pub struct UpdateGate {
    held: CancellationToken,
    sessions: TaskTracker,
}

impl UpdateGate {
    /// From now on no session runs in this process.
    pub fn hold(&self) {
        self.held.cancel();
    }

    /// Whether [`Self::hold`] was called.
    pub fn is_held(&self) -> bool {
        self.held.is_cancelled()
    }

    /// Spawn a session task the gate waits for.
    pub fn spawn<F>(&self, task: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.sessions.spawn(task);
    }

    /// Wait up to `limit` for every session task to end; true when they all did. Tasks spawned
    /// after this returns are tracked as before.
    pub async fn sessions_ended_within(&self, limit: Duration) -> bool {
        self.sessions.close();
        let ended = tokio::time::timeout(limit, self.sessions.wait())
            .await
            .is_ok();
        self.sessions.reopen();
        ended
    }
}

impl super::CloudSyncSvc {
    /// What `PrepareForUpdate` does: hold the gate (no session starts again), end the live
    /// session, wait up to `limit` for every session task to end, then save every loaded sync
    /// state. Returns whether the sessions ended in time and whether every state was saved.
    pub(crate) async fn stop_for_update(&self, limit: Duration) -> (bool, bool) {
        self.update_gate.hold();
        // Cancel the live session and leave no session recorded: the guard is dropped at once.
        drop(self.session_registrar().cancel_current().await);
        let drained = self.update_gate.sessions_ended_within(limit).await;
        let saved = self.states.save_all().await;
        (drained, saved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[test]
    fn the_limit_defaults_to_a_minute_and_is_capped() {
        assert_eq!(prepare_limit(0), Duration::from_secs(60));
        assert_eq!(prepare_limit(5), Duration::from_secs(5));
        assert_eq!(prepare_limit(300), Duration::from_secs(300));
        assert_eq!(prepare_limit(u32::MAX), Duration::from_secs(300));
    }

    #[tokio::test]
    async fn no_session_has_ended_at_once() {
        let gate = UpdateGate::default();
        assert!(gate.sessions_ended_within(Duration::from_millis(1)).await);
    }

    #[tokio::test]
    async fn waits_for_a_session_that_finishes_what_it_is_sending() {
        let gate = UpdateGate::default();
        let session = CancellationToken::new();
        let finished = Arc::new(AtomicBool::new(false));
        {
            let session = session.clone();
            let finished = finished.clone();
            gate.spawn(async move {
                session.cancelled().await;
                // The change in flight when the session was cancelled.
                tokio::time::sleep(Duration::from_millis(150)).await;
                finished.store(true, Ordering::SeqCst);
            });
        }
        session.cancel();
        assert!(gate.sessions_ended_within(Duration::from_secs(5)).await);
        assert!(finished.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_session_that_does_not_end_is_reported_after_the_limit() {
        let gate = UpdateGate::default();
        gate.spawn(std::future::pending());
        let started = std::time::Instant::now();
        assert!(!gate.sessions_ended_within(Duration::from_millis(100)).await);
        assert!(started.elapsed() >= Duration::from_millis(100));
    }

    #[tokio::test]
    async fn a_task_spawned_after_a_wait_is_still_tracked() {
        let gate = UpdateGate::default();
        assert!(gate.sessions_ended_within(Duration::from_millis(1)).await);
        gate.spawn(std::future::pending());
        assert!(!gate.sessions_ended_within(Duration::from_millis(50)).await);
    }

    #[test]
    fn holding_is_permanent() {
        let gate = UpdateGate::default();
        assert!(!gate.is_held());
        gate.clone().hold();
        assert!(gate.is_held());
    }
}
