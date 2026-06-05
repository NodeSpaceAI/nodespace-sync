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

use std::time::Duration;

use rand::Rng;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::supabase::{refresh_session, SupabaseSession};

/// Refresh this long *before* the token actually expires, so a refresh (and, for
/// the realtime socket, a leave+join) completes while the old token is still
/// valid. 15 min before a 60-min token ⇒ refresh at ~T+45m.
const REFRESH_MARGIN: Duration = Duration::from_secs(15 * 60);
/// Never schedule a refresh sooner than this, even for an oddly short token —
/// guards against a busy refresh loop.
const MIN_REFRESH_DELAY: Duration = Duration::from_secs(30);
/// Assumed lifetime when GoTrue omits `expires_in` (it normally sends 3600).
const DEFAULT_EXPIRES_IN: i64 = 3600;
/// Backoff bounds for a *failed* refresh (network blip, transient 5xx).
const RETRY_BASE: Duration = Duration::from_secs(2);
const RETRY_MAX: Duration = Duration::from_secs(60);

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
    let mut session = initial;
    let mut retry = RETRY_BASE;
    loop {
        let Some(refresh_token) = session.refresh_token.clone() else {
            info!("auth refresh: no refresh token — access token will ride out its lifetime");
            return;
        };

        let delay = next_refresh_delay(session.expires_in);
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }

        match refresh_session(&base_url, &anon_key, &refresh_token).await {
            Ok(fresh) => {
                // Publishing the new token is what drives the realtime identity
                // reset and rotates the push header.
                if token_tx.send(fresh.access_token.clone()).is_err() {
                    info!("auth refresh: token bus closed — stopping refresh loop");
                    return;
                }
                info!(expires_in = ?fresh.expires_in, "auth refresh: rotated access token");
                session = fresh;
                retry = RETRY_BASE;
            }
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
    fn standard_hour_token_refreshes_at_45_min() {
        // 3600s lifetime − 15min margin = 2700s (45 min).
        assert_eq!(next_refresh_delay(Some(3600)), Duration::from_secs(2700));
    }

    #[test]
    fn missing_expires_in_assumes_one_hour() {
        assert_eq!(next_refresh_delay(None), Duration::from_secs(2700));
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
}
