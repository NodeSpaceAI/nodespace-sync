//! Replaying what the live pull did not deliver after a burst of changes.
//!
//! Realtime carries the `nodes` and `relationships` tables as two separate streams and
//! checks row access for every row and every subscriber, so a bulk change (a
//! `nodespace import` of a docs folder is thousands of nodes and as many parent links)
//! reaches a device that stayed online late, in pieces, or not at all: the document
//! roots arrive and their lines do not, and the device shows empty pages until its next
//! reconnect. Nothing else fetches the missed parent links (the relationship cursor
//! only moves in a catch-up cycle), so once a burst has eased the daemon runs the same
//! catch-up cycle a reconnect runs. Its limit: a NODE row Realtime dropped that lies
//! below the live node cursor is not fetched by it (only a reconnect that resets the
//! cursor window does); dropped parent links and nodes past the cursor are.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply};
use tokio::time::Instant;

use super::catch_up_backoff::CatchUpBackoff;

/// How often the number of live changes is looked at.
pub(super) const BURST_CHECK_EVERY: Duration = Duration::from_secs(15);

/// Live changes in two looks in a row that make a burst. An ordinary edit session
/// applies a handful per look.
pub(super) const BURST_CHANGES: u64 = 100;

/// A look with fewer live changes than this is quiet: the burst has eased.
pub(super) const QUIET_CHANGES: u64 = 10;

/// Looks a burst may go on before the catch-up runs anyway (a trickle that never
/// goes quiet).
pub(super) const MAX_LOOKS_OWED: u32 = 4;

/// Cycles in a row that are re-armed because the previous one found something new.
/// With a look every [`BURST_CHECK_EVERY`] this bounds the time a very long import is
/// followed; the cycles stop as soon as one finds nothing.
pub(super) const MAX_BULK_FOLLOW_UPS: u32 = 40;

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

    fn refetch_node(
        &self,
        sync_seq: u64,
        node_id: Option<String>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.applied.fetch_add(1, Ordering::Relaxed);
        self.inner.refetch_node(sync_seq, node_id)
    }

    fn subscription_lost(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.inner.subscription_lost()
    }

    fn subscribed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.inner.subscribed()
    }
}

/// Decides, look by look, when the catch-up runs after a burst of live changes.
///
/// The burst is the changes of two looks together, so one that straddles a look
/// still counts. The catch-up then waits for a quiet look (the import is over, the
/// parent links it made are committed), or at most [`MAX_LOOKS_OWED`] looks.
#[derive(Default)]
pub(super) struct BurstWatch {
    previous: u64,
    owed: bool,
    looks_owed: u32,
}

impl BurstWatch {
    /// One look, with the live changes counted since the last one. `true`: run the
    /// catch-up now.
    pub(super) fn look(&mut self, applied: u64) -> bool {
        let window = self.previous.saturating_add(applied);
        self.previous = applied;
        if window >= BURST_CHANGES {
            self.owed = true;
        }
        if !self.owed {
            return false;
        }
        self.looks_owed += 1;
        if applied < QUIET_CHANGES || self.looks_owed >= MAX_LOOKS_OWED {
            self.owed = false;
            self.looks_owed = 0;
            return true;
        }
        false
    }

    /// A look as [`Self::look`], except that while a failed cycle's backoff is still
    /// running the catch-up stays owed instead of running: it is due at the first look
    /// after the wait.
    pub(super) fn look_unless_backing_off(
        &mut self,
        applied: u64,
        backoff: &CatchUpBackoff,
        now: Instant,
    ) -> bool {
        if !self.look(applied) {
            return false;
        }
        if backoff.holds(now) {
            self.retry();
            return false;
        }
        true
    }

    /// The catch-up did not complete: it is owed again at the next look.
    pub(super) fn retry(&mut self) {
        self.owed = true;
    }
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

        fn refetch_node(
            &self,
            _sync_seq: u64,
            _node_id: Option<String>,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async {})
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
        // A row to fetch again is a live change too, and must reach the inner sink:
        // the daemon's is what holds the cursor for it.
        apply.refetch_node(9, None).await;
        assert_eq!(counted.load(Ordering::Relaxed), 8);
        assert_eq!(seen.load(Ordering::Relaxed), 8);
    }

    fn run(looks: &[u64]) -> Vec<bool> {
        let mut watch = BurstWatch::default();
        looks.iter().map(|n| watch.look(*n)).collect()
    }

    #[test]
    fn an_import_is_replayed_once_it_has_gone_quiet() {
        assert_eq!(run(&[150, 0, 0]), [false, true, false]);
    }

    #[test]
    fn an_import_straddling_two_looks_still_counts() {
        assert_eq!(run(&[60, 91, 3, 0]), [false, false, true, false]);
    }

    #[test]
    fn ordinary_editing_never_replays() {
        assert_eq!(run(&[5, 8, 3, 9, 0, 6]), [false; 6]);
    }

    #[test]
    fn a_burst_that_never_goes_quiet_is_replayed_anyway() {
        let looks = [200; 6];
        assert_eq!(run(&looks), [false, false, false, true, false, false]);
    }

    #[test]
    fn a_catch_up_that_did_not_complete_is_owed_again() {
        let mut watch = BurstWatch::default();
        assert!(!watch.look(150));
        assert!(watch.look(0));
        watch.retry();
        assert!(watch.look(0), "retried at the next look");
        assert!(!watch.look(0), "and only once");
    }

    fn backoff() -> CatchUpBackoff {
        // The top of the jitter range: the waits are the ceilings 15 s, 30 s, 60 s...
        CatchUpBackoff::new(
            BURST_CHECK_EVERY,
            Duration::from_secs(300),
            Box::new(|| 1.0),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_catch_up_waits_out_its_backoff_and_is_then_run() {
        let mut watch = BurstWatch::default();
        let mut b = backoff();
        let t0 = Instant::now();
        assert!(!watch.look_unless_backing_off(150, &b, t0));
        assert!(watch.look_unless_backing_off(0, &b, t0));
        // It failed twice: the wait is now 30 s.
        b.failed(t0, None);
        let wait = b.failed(t0, None);
        assert_eq!(wait, Duration::from_secs(30));
        watch.retry();
        let look = BURST_CHECK_EVERY;
        assert!(!watch.look_unless_backing_off(0, &b, t0 + look), "15 s in");
        assert!(
            watch.look_unless_backing_off(0, &b, t0 + look * 2),
            "30 s in"
        );
        assert!(!watch.look_unless_backing_off(0, &b, t0 + look * 3), "once");
    }

    #[tokio::test(start_paused = true)]
    async fn progress_is_followed_up_at_every_look_whatever_failed_before() {
        // A completed cycle ends the backoff: the follow-up of a catch-up that found
        // new rows runs at the very next look, as before the backoff existed.
        let mut watch = BurstWatch::default();
        let mut b = backoff();
        let t0 = Instant::now();
        b.failed(t0, None);
        b.failed(t0, None);
        assert!(b.succeeded());
        watch.retry();
        for n in 1..=5u32 {
            let now = t0 + BURST_CHECK_EVERY * n;
            assert!(watch.look_unless_backing_off(0, &b, now), "look {n}");
            watch.retry(); // the cycle found something new
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_look_with_nothing_owed_never_runs_a_catch_up() {
        let mut watch = BurstWatch::default();
        let b = backoff();
        assert!(!watch.look_unless_backing_off(3, &b, Instant::now()));
    }
}
