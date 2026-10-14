//! Replaying what the live pull did not deliver after a burst of changes.
//!
//! Realtime carries the `nodes` and `relationships` tables as two separate streams and
//! checks row access for every row and every subscriber, so a bulk change (a
//! `nodespace import` of a docs folder is thousands of nodes and as many parent links)
//! reaches a device that stayed online late, in pieces, or not at all: the document
//! roots arrive and their lines do not, and the device shows empty pages until its next
//! reconnect. Nothing else fetches the missed rows (the live cursor moved past them),
//! so after a burst the daemon runs the same catch-up cycle a reconnect runs, which
//! replays the nodes and every parent link past the cursors.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply};

/// How often the number of live changes is looked at.
pub(super) const BURST_CHECK_EVERY: Duration = Duration::from_secs(15);

/// Live changes in one look that make a burst. An ordinary edit session applies a
/// handful per interval.
pub(super) const BURST_CHANGES: u64 = 100;

/// An apply that counts the changes the live pull hands it, for [`take_burst`].
pub(super) struct CountingApply<A> {
    inner: A,
    applied: Arc<AtomicU64>,
}

impl<A> CountingApply<A> {
    pub(super) fn new(inner: A) -> (Self, Arc<AtomicU64>) {
        let applied = Arc::new(AtomicU64::new(0));
        (
            Self {
                inner,
                applied: applied.clone(),
            },
            applied,
        )
    }
}

impl<A: ApplySupabase> ApplySupabase for CountingApply<A> {
    fn apply(
        &self,
        change: RemoteApply,
    ) -> Pin<Box<dyn Future<Output = Result<Option<u64>>> + Send + '_>> {
        self.applied.fetch_add(1, Ordering::Relaxed);
        self.inner.apply(change)
    }

    fn subscription_lost(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.inner.subscription_lost()
    }

    fn subscribed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.inner.subscribed()
    }
}

/// Whether the live changes counted since the last look were a burst; starts the
/// next count.
pub(super) fn take_burst(applied: &AtomicU64) -> bool {
    applied.swap(0, Ordering::Relaxed) >= BURST_CHANGES
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Recorder(Arc<AtomicU64>);
    impl ApplySupabase for Recorder {
        fn apply(
            &self,
            _change: RemoteApply,
        ) -> Pin<Box<dyn Future<Output = Result<Option<u64>>> + Send + '_>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(None) })
        }
    }

    fn change() -> RemoteApply {
        RemoteApply::RelDeleteById { id: "e".into() }
    }

    #[tokio::test]
    async fn every_change_is_counted_and_handed_on() {
        let seen = Arc::new(AtomicU64::new(0));
        let (apply, counted) = CountingApply::new(Recorder(seen.clone()));
        for _ in 0..7 {
            apply.apply(change()).await.unwrap();
        }
        assert_eq!(counted.load(Ordering::Relaxed), 7);
        assert_eq!(seen.load(Ordering::Relaxed), 7);
    }

    #[test]
    fn a_burst_is_a_hundred_changes_between_two_looks() {
        let applied = AtomicU64::new(BURST_CHANGES - 1);
        assert!(!take_burst(&applied), "one short of a burst");
        applied.store(BURST_CHANGES, Ordering::Relaxed);
        assert!(take_burst(&applied));
        assert!(!take_burst(&applied), "taking starts a new count");
    }
}
