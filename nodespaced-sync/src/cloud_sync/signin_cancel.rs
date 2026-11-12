//! The one browser sign-in the daemon has in progress, and how to cancel it.
//!
//! A sign-in holds a loopback listener open while the person is in the browser
//! (up to five minutes). [`SigninSlot`] is the single registry of that attempt:
//! `CancelSignIn` takes the attempt out of it and fires its token, which drops the
//! listener (so the port is closed and a redirect that arrives later reaches
//! nothing) and ends the pending task without binding anything.
//!
//! The slot is also the arbiter between a cancel and a sign-in that is finishing:
//! whoever takes the attempt out of the slot first wins. A task that finished the
//! browser step takes the attempt itself (see [`SigninSlot::finish`]) before it
//! binds, so a cancel that comes later finds an empty slot and changes nothing,
//! and a cancel that came first makes the task drop its outcome.

use std::sync::Arc;

use tokio::sync::{watch, Mutex};
use tokio_util::sync::CancellationToken;

use crate::pb::sync_status_event::State as PbState;
use crate::pb::SyncStatusEvent;

struct Attempt {
    id: String,
    cancel: CancellationToken,
    /// The status the daemon reported before this attempt announced itself; a
    /// cancel puts it back so the app leaves the "signing in" state.
    prior: SyncStatusEvent,
}

/// The attempt in progress, if any. Cheap to clone; all clones share the slot.
#[derive(Clone, Default)]
pub(crate) struct SigninSlot(Arc<Mutex<Option<Attempt>>>);

impl SigninSlot {
    /// Record `id` as the attempt in progress and announce it on the status
    /// stream. A newer attempt replaces an older one: the older one is cancelled
    /// silently (its listener closes) and the status to go back to stays the one
    /// from before the older attempt began.
    pub(crate) async fn register(
        &self,
        id: &str,
        status_tx: &watch::Sender<SyncStatusEvent>,
    ) -> CancellationToken {
        let mut slot = self.0.lock().await;
        let prior = match slot.take() {
            Some(old) => {
                old.cancel.cancel();
                old.prior
            }
            None => status_tx.borrow().clone(),
        };
        let cancel = CancellationToken::new();
        *slot = Some(Attempt {
            id: id.to_string(),
            cancel: cancel.clone(),
            prior,
        });
        // Sent under the slot lock, so a cancel can never be overtaken by it.
        let _ = status_tx.send(SyncStatusEvent {
            state: PbState::Authenticating as i32,
            detail: "opening the browser to sign in".into(),
            ..Default::default()
        });
        cancel
    }

    /// The browser step of attempt `id` ended (a code, a failure or a timeout).
    /// Returns whether the attempt is still the live one. `false` means it was
    /// cancelled or replaced meanwhile, and the task must drop its outcome.
    #[cfg(test)]
    pub(crate) async fn finish(&self, id: &str) -> bool {
        self.finish_with_prior(id).await.is_some()
    }

    /// As [`Self::finish`], and gives back the status the daemon reported before the
    /// attempt announced itself, which a sign-in that ends later without binding restores.
    pub(crate) async fn finish_with_prior(&self, id: &str) -> Option<SyncStatusEvent> {
        let mut slot = self.0.lock().await;
        match slot.as_ref() {
            Some(a) if a.id == id => slot.take().map(|a| a.prior),
            _ => None,
        }
    }

    /// Whether another attempt is in progress. An attempt that already took itself out of
    /// the slot (`finish`) finds one here only when a newer attempt began after it.
    pub(crate) async fn newer_attempt_in_progress(&self) -> bool {
        self.0.lock().await.is_some()
    }

    /// Cancel the attempt in progress. Returns whether there was one. With none
    /// (never started, finished, already cancelled) nothing changes and nothing is
    /// sent: cancelling is idempotent.
    pub(crate) async fn cancel(&self, status_tx: &watch::Sender<SyncStatusEvent>) -> bool {
        let mut slot = self.0.lock().await;
        Self::cancel_locked(&mut slot, status_tx)
    }

    fn cancel_locked(
        slot: &mut Option<Attempt>,
        status_tx: &watch::Sender<SyncStatusEvent>,
    ) -> bool {
        let Some(attempt) = slot.take() else {
            return false;
        };
        attempt.cancel.cancel();
        // Put the earlier status back, unless something else has already moved the
        // stream on from the "signing in" report.
        if status_tx.borrow().state == PbState::Authenticating as i32 {
            let _ = status_tx.send(attempt.prior);
        }
        true
    }

    /// A cancel that lands while a task is already waiting to take its attempt out
    /// of the slot: the cancel takes the slot, lets `during` run (so the task is
    /// parked on the lock), then cancels.
    #[cfg(test)]
    pub(crate) async fn cancel_while_a_task_waits<F>(
        &self,
        status_tx: &watch::Sender<SyncStatusEvent>,
        during: F,
    ) -> bool
    where
        F: std::future::Future<Output = ()>,
    {
        let mut slot = self.0.lock().await;
        during.await;
        Self::cancel_locked(&mut slot, status_tx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(state: PbState, detail: &str) -> SyncStatusEvent {
        SyncStatusEvent {
            state: state as i32,
            detail: detail.into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn whoever_takes_the_attempt_first_wins() {
        let (tx, _rx) = watch::channel(status(PbState::Disconnected, "boot"));
        let slot = SigninSlot::default();

        // The browser step ends first: the attempt is live, and a cancel finds nothing.
        let token = slot.register("a", &tx).await;
        assert!(slot.finish("a").await);
        assert!(!slot.cancel(&tx).await);
        assert!(!token.is_cancelled());

        // The cancel comes first: the task must drop its outcome.
        let token = slot.register("b", &tx).await;
        assert!(slot.cancel(&tx).await);
        assert!(token.is_cancelled());
        assert!(!slot.finish("b").await);
    }

    #[tokio::test]
    async fn a_cancel_leaves_a_status_that_moved_on_alone() {
        let (tx, _rx) = watch::channel(status(PbState::Disconnected, "boot"));
        let slot = SigninSlot::default();
        slot.register("a", &tx).await;
        let _ = tx.send(status(PbState::Error, "something else happened"));

        assert!(slot.cancel(&tx).await);

        assert_eq!(tx.borrow().detail, "something else happened");
    }

    #[tokio::test]
    async fn a_stale_attempt_cannot_finish_the_newer_one() {
        let (tx, _rx) = watch::channel(status(PbState::Disconnected, "boot"));
        let slot = SigninSlot::default();
        let old = slot.register("old", &tx).await;
        slot.register("new", &tx).await;

        assert!(old.is_cancelled(), "a newer attempt cancels the older");
        assert!(!slot.finish("old").await);
        assert!(slot.finish("new").await);
    }
}
