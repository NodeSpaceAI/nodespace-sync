//! In-memory token holder.
//!
//! Single source of truth for the daemon's authentication material —
//! the running `Surreal<Any>` handle's session is *driven from* this
//! holder during reauth, not the other way round. Decoupling lets the
//! refresh path (re-running `Surreal::signin` or `Surreal::authenticate`
//! with the new JWT) stay independent of where the JWT came from
//! (PKCE first sign-in vs. refresh-grant vs. dev-auth re-signup).

use chrono::{DateTime, Duration, Utc};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

/// A single set of authentication material — what the Worker handed
/// us on the last successful sign-in or refresh. The `refresh_token`
/// is optional because today's Worker doesn't always issue one
/// (`/token` happy-path returns access-only); when it's `None` the
/// refresh path can't run and the orchestrator must escalate to
/// `ReauthRequired` on expiry.
#[derive(Debug, Clone)]
pub struct TokenEntry {
    pub access_token: String,
    pub refresh_token: Option<String>,
    /// Absolute wall-clock expiry. Computed from the `expires_in`
    /// the Worker returns (or estimated from the JWT `exp` claim if
    /// the Worker omits `expires_in`).
    pub expires_at: DateTime<Utc>,
}

impl TokenEntry {
    /// `true` if the entry expires within `threshold` of now (or has
    /// already expired). Used by the proactive refresh path to decide
    /// "are we close enough to renewal that we should pre-emptively
    /// refresh?" — typical caller passes `Duration::seconds(180)`
    /// to match #11's T-3min spec.
    pub fn is_due_for_refresh(&self, threshold: Duration, now: DateTime<Utc>) -> bool {
        self.expires_at <= now + threshold
    }
}

/// Thread-safe holder. Cheap to clone — internally an `Arc<Mutex<…>>`
/// — so the PKCE flow, the refresh primitive, and the reconnect
/// loop can all share one source of truth without threading the
/// holder through every signature.
///
/// A sibling [`Notify`] fires on every `set` / `clear` so the
/// orchestrator's no-token wait-loop can be woken immediately when
/// PKCE / autosignin populates the store — no need to sit out a
/// full backoff sleep before noticing the new entry.
#[derive(Clone, Default)]
pub struct TokenStore {
    inner: Arc<Mutex<Option<TokenEntry>>>,
    notify: Arc<Notify>,
}

impl TokenStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn set(&self, entry: TokenEntry) {
        *self.inner.lock().await = Some(entry);
        self.notify.notify_waiters();
    }

    pub async fn clear(&self) {
        *self.inner.lock().await = None;
        self.notify.notify_waiters();
    }

    /// Read a snapshot. Returns `None` if no sign-in has happened yet
    /// (initial daemon boot) or if `clear` was called after a failed
    /// refresh.
    pub async fn current(&self) -> Option<TokenEntry> {
        self.inner.lock().await.clone()
    }

    /// Wait until the store contents change (either populated or
    /// cleared). Used by the orchestrator loop's no-token path to
    /// wake up immediately when a sign-in lands, rather than sitting
    /// out a backoff sleep. The wait does NOT carry any payload —
    /// callers re-read via [`Self::current`] after waking.
    ///
    /// Notify semantics: a waiter that registers *after* a
    /// `notify_waiters` call misses it. The loop pattern is
    /// register → re-check `current` → only wait if still empty —
    /// safe because Notify's `notified()` is documented to capture
    /// notifications that fire between creation and the first poll.
    pub async fn wait_for_change(&self) {
        self.notify.notified().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(expires_at: DateTime<Utc>, refresh: Option<&str>) -> TokenEntry {
        TokenEntry {
            access_token: "jwt".into(),
            refresh_token: refresh.map(|s| s.to_string()),
            expires_at,
        }
    }

    #[test]
    fn due_for_refresh_inside_threshold() {
        let now = Utc::now();
        let e = entry(now + Duration::seconds(120), None);
        assert!(e.is_due_for_refresh(Duration::seconds(180), now));
        assert!(!e.is_due_for_refresh(Duration::seconds(60), now));
    }

    #[tokio::test]
    async fn set_clear_current_round_trip() {
        let store = TokenStore::new();
        assert!(store.current().await.is_none());

        let now = Utc::now();
        let e = entry(now + Duration::seconds(60), Some("rt"));
        store.set(e.clone()).await;

        let got = store.current().await.expect("set persists");
        assert_eq!(got.access_token, "jwt");
        assert_eq!(got.refresh_token.as_deref(), Some("rt"));

        store.clear().await;
        assert!(store.current().await.is_none());
    }
}
