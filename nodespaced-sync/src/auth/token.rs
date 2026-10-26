//! In-memory token holder.
//!
//! Single source of truth for the daemon's authentication material — the
//! Supabase push/pull paths read the acting JWT *from* this holder, so the
//! refresh path stays independent of where the JWT came from (PKCE first
//! sign-in vs. refresh-grant).

use chrono::{DateTime, Duration, Utc};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

/// A single set of authentication material — what the Worker handed
/// us on the last successful sign-in or refresh. The `refresh_token`
/// is optional because today's Worker doesn't always issue one
/// (`/token` happy-path returns access-only); when it's `None` the
/// refresh path can't run and the orchestrator must escalate to
/// `ReauthRequired` on expiry.
#[derive(Clone)]
pub struct TokenEntry {
    pub access_token: String,
    pub refresh_token: Option<String>,
    /// Absolute wall-clock expiry. Computed from the `expires_in`
    /// the Worker returns (or estimated from the JWT `exp` claim if
    /// the Worker omits `expires_in`).
    pub expires_at: DateTime<Utc>,
}

// Hand-written so neither token can reach a log line through `{:?}`.
impl std::fmt::Debug for TokenEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenEntry")
            .field("access_token", &"<redacted>")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl TokenEntry {
    /// `true` if the entry expires within `threshold` of now (or has
    /// already expired). Used by the proactive refresh path to decide
    /// "are we close enough to renewal that we should pre-emptively
    /// refresh?" — typical caller passes
    /// [`crate::auth::refresh::proactive_threshold`] (3 minutes).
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

    /// Clear the store **only if** it still holds the entry identified by
    /// `access_token`. Returns `true` if it cleared, `false` if the current
    /// entry differs (a concurrent [`set`](Self::set) landed a newer token) or
    /// the store was already empty.
    ///
    /// The refresh path escalates a dead token to `ReauthRequired` by clearing
    /// the store, but the round-trip that decides that is `await`ed without the
    /// store lock held — so an interactive OAuth sign-in can `set` a fresh token
    /// in the meantime. An unconditional `clear` would silently drop that
    /// sign-in; comparing against the token the refresh started with clears only
    /// the entry we meant to escalate and leaves a newer one untouched.
    pub async fn clear_if_unchanged(&self, access_token: &str) -> bool {
        let cleared = {
            let mut guard = self.inner.lock().await;
            match guard.as_ref() {
                Some(entry) if entry.access_token == access_token => {
                    *guard = None;
                    true
                }
                _ => false,
            }
        };
        if cleared {
            self.notify.notify_waiters();
        }
        cleared
    }

    /// `true` when the store currently holds an entry whose refresh token is
    /// `refresh_token`.
    pub async fn holds_refresh_token(&self, refresh_token: &str) -> bool {
        self.inner
            .lock()
            .await
            .as_ref()
            .is_some_and(|e| e.refresh_token.as_deref() == Some(refresh_token))
    }

    /// Replace the entry **only if** the store still holds the one whose refresh
    /// token is `redeemed` (compare-and-set). Returns `true` if it replaced.
    ///
    /// A refresh redeems a refresh token over HTTP without the store lock held. A
    /// sign-out (store emptied) or a fresh sign-in (store holds another token) that
    /// lands in that window must stand: a plain [`set`](Self::set) would resurrect
    /// the signed-out session or overwrite the new one with the spent lineage.
    pub async fn set_if_refresh_token(&self, redeemed: &str, entry: TokenEntry) -> bool {
        let replaced = {
            let mut guard = self.inner.lock().await;
            if guard
                .as_ref()
                .is_some_and(|e| e.refresh_token.as_deref() == Some(redeemed))
            {
                *guard = Some(entry);
                true
            } else {
                false
            }
        };
        if replaced {
            self.notify.notify_waiters();
        }
        replaced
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
    /// `notify_waiters` call misses it. The wait registers when this is
    /// called, not when it is first polled, so the loop pattern is
    /// call → re-check `current` → await: a change that lands between
    /// the call and the first poll still wakes it.
    pub fn wait_for_change(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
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
    fn the_debug_output_never_shows_either_token() {
        let mut e = entry(Utc::now(), Some("refresh-secret"));
        e.access_token = "access-secret".into();
        let shown = format!("{e:?}");
        assert!(
            !shown.contains("access-secret") && !shown.contains("refresh-secret"),
            "{shown}"
        );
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

    /// A wait registers when it is created, not when it is first polled: a change that
    /// lands in between (the caller re-reads the store there) still wakes it.
    #[tokio::test]
    async fn a_wait_for_change_sees_a_change_made_before_it_is_polled() {
        let store = TokenStore::new();
        store
            .set(entry(Utc::now() + Duration::seconds(60), Some("rt")))
            .await;

        let changed = store.wait_for_change();
        store.clear().await;

        tokio::time::timeout(std::time::Duration::from_secs(1), changed)
            .await
            .expect("the clear wakes the wait created before it");
    }

    fn entry_with_token(access: &str, expires_at: DateTime<Utc>) -> TokenEntry {
        TokenEntry {
            access_token: access.into(),
            refresh_token: Some("rt".into()),
            expires_at,
        }
    }

    #[tokio::test]
    async fn clear_if_unchanged_clears_the_matching_token() {
        let store = TokenStore::new();
        let now = Utc::now();
        store.set(entry_with_token("dead", now)).await;

        assert!(
            store.clear_if_unchanged("dead").await,
            "matching token clears"
        );
        assert!(store.current().await.is_none());
    }

    #[tokio::test]
    async fn clear_if_unchanged_preserves_a_token_set_during_the_refresh() {
        // The token-refresh-vs-sign-in race: a dead-token refresh escalates to ReauthRequired
        // while an interactive OAuth sign-in `set`s a fresh token mid-flight.
        // Clearing must key on the dead token so the fresh sign-in survives.
        let store = TokenStore::new();
        let now = Utc::now();
        store.set(entry_with_token("dead", now)).await;

        // Interactive sign-in lands a fresh token during the round-trip.
        store
            .set(entry_with_token("fresh", now + Duration::seconds(3600)))
            .await;

        assert!(
            !store.clear_if_unchanged("dead").await,
            "a newer token must not be cleared"
        );
        let survived = store.current().await.expect("fresh token survives");
        assert_eq!(survived.access_token, "fresh");
    }

    #[tokio::test]
    async fn clear_if_unchanged_is_a_noop_on_empty_store() {
        let store = TokenStore::new();
        assert!(!store.clear_if_unchanged("anything").await);
    }

    #[tokio::test]
    async fn set_if_refresh_token_replaces_only_the_redeemed_lineage() {
        let now = Utc::now();
        let store = TokenStore::new();
        store.set(entry_with_token("old", now)).await;
        let mut next = entry_with_token("next", now);
        next.refresh_token = Some("rt2".into());
        assert!(store.set_if_refresh_token("rt", next).await);
        assert_eq!(store.current().await.unwrap().access_token, "next");

        // The store moved on (fresh sign-in): a stale redeemed token does not win.
        assert!(
            !store
                .set_if_refresh_token("rt", entry_with_token("stale", now))
                .await
        );
        assert_eq!(store.current().await.unwrap().access_token, "next");

        // Signed out: nothing is resurrected.
        store.clear().await;
        assert!(
            !store
                .set_if_refresh_token("rt2", entry_with_token("zombie", now))
                .await
        );
        assert!(store.current().await.is_none());
        assert!(!store.holds_refresh_token("rt2").await);
    }
}
