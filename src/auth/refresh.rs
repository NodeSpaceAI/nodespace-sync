//! JWT-refresh loop — keeps the shared access-token bus fresh (T9).
//!
//! Supabase access tokens expire (~60 min). Both sync paths carry the user JWT —
//! the pull side in every `phx_join` (drives realtime RLS) and the push side in
//! the `Authorization` header (drives PostgREST RLS) — so an expired token breaks
//! both. This task refreshes the session *before* expiry and publishes the new
//! access token on a [`watch`] channel ("the token bus"). The realtime client
//! reacts to a change by `phx_leave`+`phx_join` (resetting the WALRUS identity to
//! the fresh token); the push path simply reads the current token per write.
//!
//! GoTrue rotates the refresh token on each refresh, so the loop tracks the
//! latest one internally; callers never see it.

use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use rand::Rng;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::supabase::{refresh_session, SupabaseSession};

/// THE refresh margin: how long before an access token expires the daemon
/// refreshes it. Every refresh path derives from this one value: the daemon's
/// proactive threshold (`RefreshConfig::proactive_threshold`), its in-session
/// wake lead (`WAKE_BEFORE_EXPIRY`, one minute inside this window so the wake
/// is always due), and this library loop's schedule.
///
/// Three minutes is what the architecture documents state ("refreshes about 3
/// minutes before expiry"). The margin is also a floor on token lifetimes: a
/// token that lives no longer than the margin would be due the moment it is
/// issued and cause a refresh storm, so the daemon treats a refresh response
/// with `expires_in <= REFRESH_MARGIN` as a reason to sign in again. The e2e
/// rig issues 240 s tokens, which stays above this floor; do not raise the
/// margin to 240 s or more without changing the rig. For a 60-minute token the
/// refresh happens at about T+57m.
pub const REFRESH_MARGIN: Duration = Duration::from_secs(3 * 60);
/// Never schedule a refresh sooner than this, even for an oddly short token —
/// guards against a busy refresh loop.
const MIN_REFRESH_DELAY: Duration = Duration::from_secs(30);
/// Assumed lifetime when GoTrue omits `expires_in` (it normally sends 3600).
const DEFAULT_EXPIRES_IN: i64 = 3600;
/// Backoff bounds for a *failed* refresh (network blip, transient 5xx).
const RETRY_BASE: Duration = Duration::from_secs(2);
const RETRY_MAX: Duration = Duration::from_secs(60);
/// Per-refresh request timeout — a hung refresh must not stall the loop forever.
const REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

/// When to refresh, given the token's advertised lifetime. Pure so the schedule
/// is unit-testable: `expires_in - REFRESH_MARGIN`, floored at [`MIN_REFRESH_DELAY`].
pub fn next_refresh_delay(expires_in: Option<i64>) -> Duration {
    let secs = expires_in.unwrap_or(DEFAULT_EXPIRES_IN).max(0) as u64;
    Duration::from_secs(secs)
        .saturating_sub(REFRESH_MARGIN)
        .max(MIN_REFRESH_DELAY)
}

/// Run the refresh loop until `cancel` fires (or the bus receivers all drop).
///
/// Seeds from `initial` (the sign-in session). On each tick it refreshes using
/// the latest rotated refresh token, publishes the new access token on `token_tx`,
/// and reschedules from the new `expires_in`. A token with no refresh token can't
/// be refreshed, so the loop logs and exits (the static token rides out its life).
pub async fn run_refresh_loop(
    base_url: String,
    anon_key: String,
    initial: SupabaseSession,
    token_tx: watch::Sender<String>,
    cancel: CancellationToken,
) {
    // One shared, timeout-bounded client for every refresh in this loop.
    let http = match reqwest::Client::builder().timeout(REFRESH_TIMEOUT).build() {
        Ok(c) => c,
        Err(e) => {
            warn!(error = %e, "auth refresh: could not build http client — stopping");
            return;
        }
    };
    refresh_loop(
        move |rt| {
            let http = http.clone();
            let base_url = base_url.clone();
            let anon_key = anon_key.clone();
            async move { refresh_session(&http, &base_url, &anon_key, &rt).await }
        },
        initial,
        token_tx,
        cancel,
    )
    .await
}

/// The scheduling core, generic over the refresh call so the retry timing is
/// unit-testable without a network.
///
/// **The pre-emptive [`next_refresh_delay`] sleep happens once per cycle, BEFORE
/// the refresh.** A *failed* refresh retries on the backoff alone (an inner loop)
/// — it must NOT re-wait the full pre-emptive margin, or the retry lands a whole
/// margin-less lifetime later, well past the token's expiry, defeating the before-expiry design.
async fn refresh_loop<F, Fut>(
    mut do_refresh: F,
    mut session: SupabaseSession,
    token_tx: watch::Sender<String>,
    cancel: CancellationToken,
) where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = Result<SupabaseSession>>,
{
    loop {
        let Some(refresh_token) = session.refresh_token.clone() else {
            info!("auth refresh: no refresh token — access token will ride out its lifetime");
            return;
        };

        // Pre-emptive: wait until shortly before this token expires.
        let delay = next_refresh_delay(session.expires_in);
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }

        // Refresh, retrying on backoff (NOT the full margin) until it succeeds.
        let mut retry = RETRY_BASE;
        let fresh = loop {
            match do_refresh(refresh_token.clone()).await {
                Ok(fresh) => break fresh,
                Err(e) => {
                    let wait = jittered(retry);
                    warn!(error = %e, retry_in_ms = wait.as_millis() as u64, "auth refresh: refresh failed, retrying");
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = tokio::time::sleep(wait) => {}
                    }
                    retry = (retry * 2).min(RETRY_MAX);
                }
            }
        };

        // Publishing the new token drives the realtime identity reset and
        // rotates the push header.
        if token_tx.send(fresh.access_token.clone()).is_err() {
            info!("auth refresh: token bus closed — stopping refresh loop");
            return;
        }
        info!(expires_in = ?fresh.expires_in, "auth refresh: rotated access token");
        session = fresh;
    }
}

/// ±25% jitter so many daemons refreshing at once don't thundering-herd GoTrue.
fn jittered(base: Duration) -> Duration {
    let millis = base.as_millis() as f64;
    let factor = rand::thread_rng().gen_range(0.75..1.25);
    Duration::from_millis((millis * factor) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_hour_token_refreshes_at_57_min() {
        // 3600s lifetime − 3min margin = 3420s (57 min).
        assert_eq!(next_refresh_delay(Some(3600)), Duration::from_secs(3420));
    }

    #[test]
    fn margin_boundaries_of_the_schedule() {
        let m = REFRESH_MARGIN.as_secs() as i64;
        // Exactly one margin plus the floor: the delay is exactly the floor.
        let floor = MIN_REFRESH_DELAY.as_secs() as i64;
        assert_eq!(next_refresh_delay(Some(m + floor)), MIN_REFRESH_DELAY);
        // One second more than that is one second above the floor.
        assert_eq!(
            next_refresh_delay(Some(m + floor + 1)),
            MIN_REFRESH_DELAY + Duration::from_secs(1)
        );
        // The rig's 240 s token: refreshes 60 s in (240 - 180), above the floor.
        assert_eq!(next_refresh_delay(Some(240)), Duration::from_secs(60));
        // A token exactly the margin long is floored, never zero.
        assert_eq!(next_refresh_delay(Some(m)), MIN_REFRESH_DELAY);
    }

    #[test]
    fn the_margin_is_three_minutes() {
        assert_eq!(REFRESH_MARGIN, Duration::from_secs(180));
    }

    #[test]
    fn missing_expires_in_assumes_one_hour() {
        assert_eq!(next_refresh_delay(None), Duration::from_secs(3420));
    }

    #[test]
    fn short_token_is_floored_not_negative() {
        // A token shorter than the margin would compute a negative/zero delay;
        // the floor keeps the loop from spinning.
        assert_eq!(next_refresh_delay(Some(60)), MIN_REFRESH_DELAY);
        assert_eq!(next_refresh_delay(Some(0)), MIN_REFRESH_DELAY);
        assert_eq!(next_refresh_delay(Some(-10)), MIN_REFRESH_DELAY);
    }

    #[test]
    fn jitter_stays_within_bounds() {
        let base = Duration::from_secs(2);
        for _ in 0..200 {
            let j = jittered(base).as_millis();
            assert!((1500..=2500).contains(&j), "jitter {j} out of range");
        }
    }

    /// Regression for the retry bug: a failed refresh must retry on the seconds
    /// backoff, NOT by re-waiting the full pre-emptive margin. With a 4-hour token
    /// the margin is ~3.75h; three attempts (2 failures + success) must complete
    /// within roughly one margin, not two.
    #[tokio::test(start_paused = true)]
    async fn failed_refresh_retries_on_backoff_not_full_margin() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let expires_in = 14_400; // 4h ⇒ pre-emptive sleep = 14_400 - REFRESH_MARGIN
        let margin = next_refresh_delay(Some(expires_in));
        let attempts = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = watch::channel(String::new());
        let cancel = CancellationToken::new();
        let session = SupabaseSession {
            access_token: "old".into(),
            refresh_token: Some("r0".into()),
            expires_in: Some(expires_in),
        };

        let a = attempts.clone();
        let start = tokio::time::Instant::now();
        let handle = tokio::spawn(refresh_loop(
            move |_rt| {
                let a = a.clone();
                async move {
                    // Fail the first two attempts, then succeed.
                    if a.fetch_add(1, Ordering::SeqCst) < 2 {
                        anyhow::bail!("transient")
                    } else {
                        Ok(SupabaseSession {
                            access_token: "new".into(),
                            refresh_token: Some("r1".into()),
                            expires_in: Some(3600),
                        })
                    }
                }
            },
            session,
            tx,
            cancel.clone(),
        ));

        rx.changed().await.unwrap();
        assert_eq!(*rx.borrow(), "new", "refreshed token published");
        let elapsed = start.elapsed();
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "two failures then a success"
        );
        // One pre-emptive margin elapsed, plus only seconds of backoff — the bug
        // would have spent a SECOND margin between attempts.
        assert!(
            elapsed >= margin,
            "the pre-emptive margin still elapsed: {elapsed:?}"
        );
        assert!(
            elapsed < margin + Duration::from_secs(60),
            "retried within the margin window, not after a second margin: {elapsed:?}"
        );

        cancel.cancel();
        let _ = handle.await;
    }
}
