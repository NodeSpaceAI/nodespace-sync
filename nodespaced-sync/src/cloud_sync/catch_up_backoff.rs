//! Backoff for a catch-up cycle that failed.
//!
//! A cycle fails when the cloud is down, slow or throttling (a timeout, a 5xx, a
//! 429). Re-arming it at a fixed cadence then repeats a replay, a relationship sweep
//! and a membership call against a cloud that cannot answer them. Each failure here
//! lengthens the wait before the next attempt (doubling, capped, with jitter so
//! devices that failed together do not return together), the cloud's `Retry-After`
//! is a floor on it, and the first cycle that completes puts the wait back.
//!
//! A cycle that completed is never delayed: the cadence while a healthy cloud is
//! still delivering new rows is not this module's business.

use std::time::Duration;

use tokio::time::Instant;

/// Source of jitter: a fraction in `[0, 1)`. Injected so tests are deterministic.
pub(super) type Jitter = Box<dyn FnMut() -> f64 + Send>;

/// The real jitter source.
pub(super) fn random_jitter() -> Jitter {
    Box::new(rand::random::<f64>)
}

/// Share of a computed wait that is kept as a floor; the rest is randomised, so a
/// wait lies in `[ceiling / 2, ceiling]`.
const JITTER_FLOOR: f64 = 0.5;

/// Extra randomised wait on top of a `Retry-After`, as a share of it: devices the
/// cloud told to come back at the same moment should not all do so at that moment.
const RETRY_AFTER_SPREAD: f64 = 0.1;

pub(super) struct CatchUpBackoff {
    base: Duration,
    cap: Duration,
    failures: u32,
    not_before: Option<Instant>,
    jitter: Jitter,
}

impl CatchUpBackoff {
    pub(super) fn new(base: Duration, cap: Duration, jitter: Jitter) -> Self {
        Self {
            base,
            cap,
            failures: 0,
            not_before: None,
            jitter,
        }
    }

    /// A cycle failed at `now`: how long to wait before the next attempt. `retry_after`
    /// is the cloud's own request, a floor on the wait.
    pub(super) fn failed(&mut self, now: Instant, retry_after: Option<Duration>) -> Duration {
        self.failures = self.failures.saturating_add(1);
        let doublings = (self.failures - 1).min(20);
        let ceiling = self.base.saturating_mul(1 << doublings).min(self.cap);
        let unit = (self.jitter)().clamp(0.0, 1.0);
        let mut wait = ceiling.mul_f64(JITTER_FLOOR + (1.0 - JITTER_FLOOR) * unit);
        if let Some(asked) = retry_after {
            let asked = asked.min(self.cap);
            let asked = asked + asked.mul_f64(RETRY_AFTER_SPREAD * unit);
            wait = wait.max(asked);
        }
        self.not_before = Some(now + wait);
        wait
    }

    /// Whether the wait set by the last failure is still running at `now`.
    pub(super) fn holds(&self, now: Instant) -> bool {
        self.not_before.is_some_and(|t| now < t)
    }

    /// A cycle completed. Returns whether a wait or an escalation was being served.
    pub(super) fn succeeded(&mut self) -> bool {
        let was_failing = self.failures > 0;
        self.failures = 0;
        self.not_before = None;
        was_failing
    }

    /// Consecutive failures since the last completed cycle.
    pub(super) fn failures(&self) -> u32 {
        self.failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: Duration = Duration::from_secs(15);
    const CAP: Duration = Duration::from_secs(300);

    fn backoff(jitter: f64) -> CatchUpBackoff {
        CatchUpBackoff::new(BASE, CAP, Box::new(move || jitter))
    }

    fn secs(d: Duration) -> f64 {
        d.as_secs_f64()
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_doubles_with_each_failure_up_to_the_cap() {
        let mut b = backoff(0.999_999);
        let now = Instant::now();
        let waits: Vec<u64> = (0..7).map(|_| b.failed(now, None).as_secs()).collect();
        // Top of the jitter range: the ceiling itself (rounded down).
        assert_eq!(waits, [14, 29, 59, 119, 239, 299, 299]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_wait_does_not_exceed_the_cadence_of_today() {
        // A failed cycle used to be retried at the next 15 s look.
        let mut b = backoff(0.999_999);
        assert!(b.failed(Instant::now(), None) <= BASE);
    }

    #[tokio::test(start_paused = true)]
    async fn jitter_spreads_the_wait_between_half_and_all_of_the_ceiling() {
        let low = backoff(0.0).failed(Instant::now(), None);
        let high = backoff(0.999_999).failed(Instant::now(), None);
        assert!((secs(low) - 7.5).abs() < 0.01, "{low:?}");
        assert!(secs(high) > 14.9 && secs(high) <= 15.0, "{high:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_clouds_retry_after_is_a_floor() {
        let mut b = backoff(0.0);
        let wait = b.failed(Instant::now(), Some(Duration::from_secs(120)));
        assert!(wait >= Duration::from_secs(120), "{wait:?}");
        assert!(wait <= Duration::from_secs(132), "{wait:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn devices_told_the_same_retry_after_do_not_all_return_at_that_moment() {
        let early = backoff(0.0).failed(Instant::now(), Some(Duration::from_secs(120)));
        let late = backoff(0.999_999).failed(Instant::now(), Some(Duration::from_secs(120)));
        assert_eq!(early, Duration::from_secs(120));
        assert!(
            late > Duration::from_secs(131) && late <= Duration::from_secs(132),
            "{late:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_short_retry_after_does_not_shorten_the_backoff() {
        let mut b = backoff(0.999_999);
        b.failed(Instant::now(), None);
        let wait = b.failed(Instant::now(), Some(Duration::from_secs(1)));
        assert!(wait >= Duration::from_secs(29), "{wait:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_holds_until_it_has_run_out() {
        let mut b = backoff(0.999_999);
        let now = Instant::now();
        assert!(!b.holds(now), "nothing failed yet");
        let wait = b.failed(now, None);
        assert!(b.holds(now));
        assert!(b.holds(now + wait - Duration::from_millis(1)));
        assert!(!b.holds(now + wait));
    }

    #[tokio::test(start_paused = true)]
    async fn a_completed_cycle_ends_the_wait_and_the_escalation() {
        let mut b = backoff(0.999_999);
        let now = Instant::now();
        b.failed(now, None);
        b.failed(now, None);
        assert_eq!(b.failures(), 2);
        assert!(b.succeeded(), "a wait was being served");
        assert_eq!(b.failures(), 0);
        assert!(!b.holds(now), "the wait is over");
        assert_eq!(b.failed(now, None).as_secs(), 14, "back to the first wait");
        b.succeeded();
        assert!(!b.succeeded(), "nothing to report the second time");
    }

    #[tokio::test(start_paused = true)]
    async fn an_absurd_retry_after_is_bounded_by_the_largest_wait_allowed() {
        let mut b = backoff(0.999_999);
        let wait = b.failed(Instant::now(), Some(Duration::from_secs(86_400)));
        assert!(wait <= CAP + CAP / 10, "{wait:?}");
    }
}
