//! Refresh primitive — the surface #57 swaps into
//! `ReconnectFlow::reauth`.
//!
//! [`refresh_if_due`] is the only entry point today: proactive,
//! checks `TokenStore` against a threshold (default 3 minutes),
//! runs the refresh round-trip only if needed, returns whether it
//! actually refreshed. Safe to call on every reconnect tick — cheap
//! when no-op. An on-demand `refresh_now` variant that always
//! attempts will be added when the reconnect loop needs the "retry
//! after seeing auth error" shape (#57).
//!
//! Serialized through the shared `refresh_lock: Arc<Mutex<()>>` so
//! two concurrent attempts collapse into one round-trip — the
//! second caller waits, observes the just-refreshed [`TokenStore`],
//! and skips the network call.
//!
//! ## Cooperation with [`crate::auth::state::AuthState`]
//!
//! Refresh transitions the auth state machine:
//!
//! ```text
//! Authenticated → Refreshing → { Authenticated | ReauthRequired | AuthUnavailable }
//! ```
//!
//! Caller passes the `state_tx` so the gRPC `WatchSyncStatus` stream
//! observes these transitions in real time without a polling layer.

use anyhow::{anyhow, Result};
use chrono::{Duration, Utc};
use serde::Deserialize;
use std::sync::Arc;
use tokio::sync::{watch, Mutex};
use tracing::{debug, info, warn};

use crate::auth::state::{AuthState, ReauthReason};
use crate::auth::token::{TokenEntry, TokenStore};

/// Defaults match #11's spec: proactive threshold at T-3min before
/// expiry, request timeout 15s (same as the initial `/token`
/// exchange in `pkce.rs`).
#[derive(Debug, Clone)]
pub struct RefreshConfig {
    pub worker_url: String,
    pub proactive_threshold: Duration,
    pub request_timeout: std::time::Duration,
}

impl RefreshConfig {
    pub fn new(worker_url: impl Into<String>) -> Self {
        Self {
            worker_url: worker_url.into(),
            proactive_threshold: Duration::minutes(3),
            request_timeout: std::time::Duration::from_secs(15),
        }
    }
}

/// Outcome of a single refresh attempt — surfaced so callers (e.g.
/// the reconnect flow) can branch on "actually refreshed" vs "no-op,
/// still valid" without re-fetching state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshOutcome {
    /// Token was within the proactive threshold; refresh round-trip
    /// completed and `TokenStore` now holds the new entry.
    Refreshed,
    /// Token was outside the threshold; nothing happened. Caller can
    /// safely continue using the existing token.
    Skipped,
    /// Refresh attempt failed in a way that requires the user to
    /// re-auth (refresh token missing, Worker returned 401/400, etc.).
    /// `TokenStore` has been cleared; `AuthState` is now
    /// `ReauthRequired`.
    ReauthRequired,
}

/// Proactive refresh. No-op if the current token has more than
/// `config.proactive_threshold` left on its lifetime.
pub async fn refresh_if_due(
    tokens: &TokenStore,
    refresh_lock: &Arc<Mutex<()>>,
    state_tx: &watch::Sender<AuthState>,
    config: &RefreshConfig,
) -> Result<RefreshOutcome> {
    let now = Utc::now();
    let Some(entry) = tokens.current().await else {
        debug!("refresh_if_due: no token — treating as ReauthRequired");
        let _ = state_tx.send(AuthState::ReauthRequired {
            reason: ReauthReason::TokenExpired,
        });
        return Ok(RefreshOutcome::ReauthRequired);
    };
    if !entry.is_due_for_refresh(config.proactive_threshold, now) {
        debug!(
            expires_at = %entry.expires_at,
            "refresh_if_due: token still fresh, skipping"
        );
        return Ok(RefreshOutcome::Skipped);
    }
    do_refresh(tokens, refresh_lock, state_tx, config, entry).await
}

async fn do_refresh(
    tokens: &TokenStore,
    refresh_lock: &Arc<Mutex<()>>,
    state_tx: &watch::Sender<AuthState>,
    config: &RefreshConfig,
    initial: TokenEntry,
) -> Result<RefreshOutcome> {
    // Serialize. A concurrent refresher will sit here; once it
    // releases, the *new* `TokenStore` snapshot is checked and we
    // skip if the other thread already refreshed past our threshold.
    let _guard = refresh_lock.lock().await;

    // Re-check inside the lock — another caller may have refreshed
    // while we waited.
    if let Some(current) = tokens.current().await {
        if current.access_token != initial.access_token
            && !current.is_due_for_refresh(config.proactive_threshold, Utc::now())
        {
            debug!("refresh: another caller already refreshed while we waited");
            return Ok(RefreshOutcome::Refreshed);
        }
    }

    let Some(refresh_token) = initial.refresh_token.as_ref() else {
        warn!("refresh: no refresh_token available — escalating to ReauthRequired");
        tokens.clear().await;
        let _ = state_tx.send(AuthState::ReauthRequired {
            reason: ReauthReason::TokenExpired,
        });
        return Ok(RefreshOutcome::ReauthRequired);
    };

    let _ = state_tx.send(AuthState::Refreshing);

    let outcome =
        exchange_refresh_token(&config.worker_url, refresh_token, config.request_timeout).await;

    match outcome {
        Ok(new_entry) => {
            info!(
                expires_at = %new_entry.expires_at,
                "refresh: succeeded"
            );
            tokens.set(new_entry).await;
            let _ = state_tx.send(AuthState::Authenticated);
            Ok(RefreshOutcome::Refreshed)
        }
        Err(RefreshError::Reauth(reason)) => {
            warn!(reason = %reason, "refresh: Worker rejected — ReauthRequired");
            tokens.clear().await;
            let _ = state_tx.send(AuthState::ReauthRequired {
                reason: ReauthReason::TokenExpired,
            });
            Ok(RefreshOutcome::ReauthRequired)
        }
        Err(RefreshError::Network(e)) => {
            warn!(error = %e, "refresh: transient failure — keeping current token");
            // Don't clear the store on a transient error — caller
            // can decide to retry. Signal Unavailable but keep the
            // (possibly stale) token usable for the immediate next
            // operation; the next reconnect tick re-runs
            // `refresh_if_due` and tries again.
            let _ = state_tx.send(AuthState::AuthUnavailable {
                reason: format!("Worker /token transient failure: {e}"),
                retry_at: Utc::now() + Duration::seconds(30),
            });
            Err(anyhow!("refresh transient failure: {e}"))
        }
    }
}

#[derive(Debug)]
enum RefreshError {
    /// Worker rejected the refresh token (401, 400, etc.) — user
    /// must re-auth.
    Reauth(String),
    /// Transport or 5xx — likely transient.
    Network(anyhow::Error),
}

#[derive(Deserialize)]
struct RefreshResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    /// Seconds until expiry. Some IdPs return this; if absent we
    /// fall back to a conservative 1-hour default. Real production
    /// configs that omit `expires_in` should be flagged upstream.
    #[serde(default)]
    expires_in: Option<i64>,
}

async fn exchange_refresh_token(
    worker_url: &str,
    refresh_token: &str,
    timeout: std::time::Duration,
) -> std::result::Result<TokenEntry, RefreshError> {
    let url = format!("{}/token", worker_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| RefreshError::Network(anyhow!(e)))?;
    let resp = client
        .post(&url)
        .json(&serde_json::json!({
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        }))
        .send()
        .await
        .map_err(|e| RefreshError::Network(anyhow!(e).context("POST /token (refresh)")))?;

    let status = resp.status();
    if status.is_client_error() {
        // 4xx — Worker says the refresh token is no good. Strong
        // signal we need re-auth, not retry.
        let body = resp.text().await.unwrap_or_default();
        return Err(RefreshError::Reauth(format!("{status}: {body}")));
    }
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(RefreshError::Network(anyhow!(
            "Worker returned {status}: {body}"
        )));
    }

    let parsed: RefreshResponse = resp
        .json()
        .await
        .map_err(|e| RefreshError::Network(anyhow!(e).context("decode /token response")))?;

    // Conservative default if Worker omits expires_in — the next
    // `refresh_if_due` will catch us in time as long as the real
    // lifetime is at least this long.
    let expires_in_secs = parsed.expires_in.unwrap_or(3600).max(60);
    Ok(TokenEntry {
        access_token: parsed.access_token,
        refresh_token: parsed.refresh_token,
        expires_at: Utc::now() + Duration::seconds(expires_in_secs),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::token::TokenEntry;

    fn channels() -> (
        Arc<Mutex<()>>,
        watch::Sender<AuthState>,
        watch::Receiver<AuthState>,
    ) {
        let lock = Arc::new(Mutex::new(()));
        let (tx, rx) = watch::channel(AuthState::Authenticated);
        (lock, tx, rx)
    }

    #[tokio::test]
    async fn refresh_if_due_skips_when_token_fresh() {
        let tokens = TokenStore::new();
        let (lock, tx, _rx) = channels();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + Duration::minutes(30),
            })
            .await;

        let config = RefreshConfig::new("http://example.invalid");
        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("skip path is infallible");
        assert_eq!(outcome, RefreshOutcome::Skipped);
        // State channel should NOT have transitioned.
        assert_eq!(*tx.borrow(), AuthState::Authenticated);
    }

    #[tokio::test]
    async fn refresh_if_due_with_no_token_signals_reauth() {
        let tokens = TokenStore::new();
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::new("http://example.invalid");

        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("no-token path is infallible");
        assert_eq!(outcome, RefreshOutcome::ReauthRequired);
        assert!(matches!(
            *tx.borrow(),
            AuthState::ReauthRequired {
                reason: ReauthReason::TokenExpired
            }
        ));
    }

    #[tokio::test]
    async fn refresh_if_due_with_missing_refresh_token_escalates() {
        let tokens = TokenStore::new();
        let (lock, tx, _rx) = channels();
        // Access token due for refresh, refresh token absent —
        // today's Worker shape. Refresh path can't run; must escalate.
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: None,
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;

        let config = RefreshConfig::new("http://example.invalid");
        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("missing-refresh-token is graceful");
        assert_eq!(outcome, RefreshOutcome::ReauthRequired);
        assert!(tokens.current().await.is_none(), "token cleared");
        assert!(matches!(
            *tx.borrow(),
            AuthState::ReauthRequired {
                reason: ReauthReason::TokenExpired
            }
        ));
    }

    #[tokio::test]
    async fn config_defaults_match_spec() {
        // #11 spec: T-3min proactive threshold; 15s request timeout
        // (matching the initial /token exchange).
        let config = RefreshConfig::new("http://example.invalid");
        assert_eq!(config.proactive_threshold, Duration::minutes(3));
        assert_eq!(config.request_timeout, std::time::Duration::from_secs(15));
    }
}
