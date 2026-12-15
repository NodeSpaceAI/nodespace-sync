//! The daemon's side of an app update: pause syncing, let the live session finish what it is
//! sending, and say whether it did, before the updater stops this process.
//!
//! The pause always ends. The updater stops this process (launchd's bootout) once the app has
//! quit; a new process syncs as at login. If that does not happen (the person cancels the quit,
//! the app or the helper fails, the password prompt is declined), the pause ends by itself after
//! the hold the request named (10 minutes by default, at most 30), or at once with
//! `ReleaseUpdateHold`: the database that was syncing is activated again and its session starts
//! as after a database switch. While paused, the status says so.
//!
//! Every cloud-sync session (the orchestrator loop and, around it, the supervisor that follows
//! a database the daemon reopens) is spawned on the gate's task tracker, so the gate can wait
//! for every one of them to end. While the gate is held, a session that begins is cancelled as
//! it begins.
//!
//! Ending a session is the same cancellation a database switch or a daemon shutdown uses. The
//! push consumer checks it between changes, never inside one, so the change it is sending
//! completes; the deletes it had not handled yet are recorded in the sync state's
//! pending-delete outbox and saved. A local create or edit that was not sent leaves no mark in
//! the sync state, and the connect sweep of the next session finds it by comparing the
//! database with the sync state. Nothing waiting to sync lives only in memory.
//!
//! Who may call it: any client of the daemon's socket, like every other call that changes
//! something. The socket is the person's own (owner-only); a process of another user cannot
//! reach it, and a process of the same user could stop the daemon anyway.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::task::TaskTracker;
use tracing::{info, warn};

use crate::pb::sync_status_event::State as PbState;
use crate::pb::SyncStatusEvent;

/// How long `PrepareForUpdate` waits for the live session when the request names no limit.
pub const DEFAULT_PREPARE_LIMIT: Duration = Duration::from_secs(60);

/// The longest wait a request may ask for.
pub const MAX_PREPARE_LIMIT: Duration = Duration::from_secs(300);

/// How long sync stays paused when the request names no hold.
pub const DEFAULT_HOLD: Duration = Duration::from_secs(10 * 60);

/// The longest pause a request may ask for.
pub const MAX_HOLD: Duration = Duration::from_secs(30 * 60);

/// What the status says while sync is paused.
pub const PAUSED_DETAIL: &str =
    "Sync is paused while NodeSpace Sync installs an update. It resumes by itself.";

/// The wait for a request's `timeout_secs`: 0 is the default, anything above the maximum is
/// the maximum.
pub fn prepare_limit(timeout_secs: u32) -> Duration {
    if timeout_secs == 0 {
        DEFAULT_PREPARE_LIMIT
    } else {
        Duration::from_secs(u64::from(timeout_secs)).min(MAX_PREPARE_LIMIT)
    }
}

/// The pause for a request's `hold_secs`: 0 is the default, anything above the maximum is the
/// maximum.
pub fn hold_limit(hold_secs: u32) -> Duration {
    if hold_secs == 0 {
        DEFAULT_HOLD
    } else {
        Duration::from_secs(u64::from(hold_secs)).min(MAX_HOLD)
    }
}

/// A pause in force.
#[derive(Clone)]
struct Hold {
    /// Which pause this is: a deadline of an earlier pause never ends a later one.
    epoch: u64,
    /// The database that was syncing, activated again when the pause ends.
    resume_db: Option<String>,
    /// The status before the pause, put back when it ends.
    prior_status: SyncStatusEvent,
}

/// Shared by the service, its session registrar and every session's handles.
#[derive(Clone, Default)]
pub struct UpdateGate {
    hold: Arc<Mutex<Option<Hold>>>,
    epochs: Arc<AtomicU64>,
    sessions: TaskTracker,
}

/// What a pause that ended leaves to do.
pub(crate) struct Released {
    pub resume_db: Option<String>,
    pub prior_status: SyncStatusEvent,
}

impl UpdateGate {
    /// Pause: until [`Self::release`], no session runs in this process. A second pause keeps the
    /// first one's database and status (the pause had already replaced them) and gets a new
    /// epoch. Returns the epoch.
    fn hold(&self, resume_db: Option<String>, prior_status: SyncStatusEvent) -> u64 {
        let epoch = self.epochs.fetch_add(1, Ordering::SeqCst) + 1;
        let mut hold = self.hold.lock().unwrap_or_else(|e| e.into_inner());
        let (resume_db, prior_status) = match hold.take() {
            Some(earlier) => (earlier.resume_db, earlier.prior_status),
            None => (resume_db, prior_status),
        };
        *hold = Some(Hold {
            epoch,
            resume_db,
            prior_status,
        });
        epoch
    }

    /// Whether a pause is in force.
    pub fn is_held(&self) -> bool {
        self.hold
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// End the pause: any pause (`None`), or only the one of `epoch`. None when there was no such
    /// pause.
    fn release(&self, epoch: Option<u64>) -> Option<Released> {
        let mut hold = self.hold.lock().unwrap_or_else(|e| e.into_inner());
        match hold.as_ref() {
            Some(h) if epoch.is_none_or(|e| e == h.epoch) => hold.take().map(|h| Released {
                resume_db: h.resume_db,
                prior_status: h.prior_status,
            }),
            _ => None,
        }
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
    /// What `PrepareForUpdate` does: pause (no session starts), end the live session, say so in
    /// the status, wait up to `limit` for every session task to end, then save every loaded sync
    /// state. The pause ends by itself after `hold`. Returns whether the sessions ended in time
    /// and whether every state was saved.
    pub(crate) async fn stop_for_update(&self, limit: Duration, hold: Duration) -> (bool, bool) {
        let resume_db = self.active.lock().await.as_ref().map(|a| a.db_id.clone());
        let prior_status = self.status_tx.borrow().clone();
        let epoch = self.update_gate.hold(resume_db, prior_status);
        // Cancel the live session and leave no session recorded: the guard is dropped at once.
        drop(self.session_registrar().cancel_current().await);
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::Disconnected as i32,
            detail: PAUSED_DETAIL.to_string(),
            ..Default::default()
        });
        let svc = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(hold).await;
            if svc.resume_after_update(Some(epoch)).await {
                info!(
                    hold_secs = hold.as_secs(),
                    "the update did not happen in time; sync resumed"
                );
            }
        });
        let drained = self.update_gate.sessions_ended_within(limit).await;
        let saved = self.states.save_all().await;
        (drained, saved)
    }

    /// End the pause (any pause, or only the one of `epoch`): put the status back and activate
    /// the database that was syncing, which starts its session again. False when no such pause
    /// was in force.
    pub(crate) async fn resume_after_update(&self, epoch: Option<u64>) -> bool {
        let Some(released) = self.update_gate.release(epoch) else {
            return false;
        };
        let _ = self.status_tx.send(released.prior_status);
        // A session that began while paused was cancelled as it began but is still recorded:
        // clear it, so the activation below starts a session rather than finding one.
        drop(self.session_registrar().cancel_current().await);
        if let Some(db_id) = released.resume_db {
            if let Err(error) = self.activate(db_id.clone()).await {
                warn!(database = %db_id, error = %format!("{error:#}"), "sync could not resume after the update pause");
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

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
    fn the_hold_defaults_to_ten_minutes_and_is_capped() {
        assert_eq!(hold_limit(0), Duration::from_secs(600));
        assert_eq!(hold_limit(5), Duration::from_secs(5));
        assert_eq!(hold_limit(u32::MAX), Duration::from_secs(1800));
    }

    #[test]
    fn a_pause_ends_once_and_a_stale_deadline_never_ends_a_later_one() {
        let gate = UpdateGate::default();
        assert!(!gate.is_held());
        let first = gate.hold(Some("db-a".into()), SyncStatusEvent::default());
        assert!(gate.is_held());
        // A second pause keeps what the first one recorded.
        let second = gate.hold(None, SyncStatusEvent::default());
        assert!(
            gate.release(Some(first)).is_none(),
            "the first deadline is stale"
        );
        assert!(gate.is_held());
        let released = gate.release(Some(second)).expect("the current pause ends");
        assert_eq!(released.resume_db.as_deref(), Some("db-a"));
        assert!(!gate.is_held());
        assert!(gate.release(None).is_none(), "nothing left to end");
        gate.hold(None, SyncStatusEvent::default());
        assert!(gate.release(None).is_some(), "a release ends any pause");
    }
}
