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
use tokio::sync::Mutex;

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
#[derive(Clone, Default)]
pub struct TokenStore {
    inner: Arc<Mutex<Option<TokenEntry>>>,
}

impl TokenStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn set(&self, entry: TokenEntry) {
        *self.inner.lock().await = Some(entry);
    }

    pub async fn clear(&self) {
        *self.inner.lock().await = None;
    }

    /// Read a snapshot. Returns `None` if no sign-in has happened yet
    /// (initial daemon boot) or if `clear` was called after a failed
    /// refresh.
    pub async fn current(&self) -> Option<TokenEntry> {
        self.inner.lock().await.clone()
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
