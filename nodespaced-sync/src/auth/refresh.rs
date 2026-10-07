//! Refresh primitive — the surface swaps into
//! `ReconnectFlow::reauth`.
//!
//! [`refresh_if_due`] is the only entry point today: proactive,
//! checks `TokenStore` against a threshold (default 3 minutes),
//! runs the refresh round-trip only if needed, returns whether it
//! actually refreshed. Safe to call on every reconnect tick — cheap
//! when no-op. An on-demand `refresh_now` variant that always
//! attempts will be added when the reconnect loop needs the "retry
//! after seeing auth error" shape.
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
use nodespace_sync::error::SyncErrorCategory;

/// Where a refresh grant is redeemed. Two auth modes reach the same
/// `TokenStore`-as-source-of-truth refresh path through different HTTP legs:
/// production OAuth refreshes through the cloud Worker; the dev/test
/// password-grant (`--auto-signin`) session has no Worker and refreshes directly
/// against Supabase Auth (GoTrue).
#[derive(Debug, Clone)]
pub enum RefreshBackend {
    /// Worker-brokered OAuth: `POST {worker_url}/token` with
    /// `grant_type=refresh_token`.
    Worker { worker_url: String },
    /// Direct Supabase Auth (GoTrue) for the password-grant `--auto-signin` path,
    /// which has no Worker to broker the refresh. Redeems the grant via
    /// [`nodespace_sync::auth::supabase::refresh_session`] — the same GoTrue
    /// endpoint the password grant used (`POST
    /// {base_url}/auth/v1/token?grant_type=refresh_token`, `apikey` header) — which
    /// rotates and returns a fresh refresh token.
    SupabaseAuth { base_url: String, anon_key: String },
}

/// Defaults match's spec: proactive threshold at T-3min before
/// expiry, request timeout 15s (same as the initial `/token`
/// exchange in `pkce.rs`).
#[derive(Debug, Clone)]
pub struct RefreshConfig {
    pub backend: RefreshBackend,
    pub proactive_threshold: Duration,
    pub request_timeout: std::time::Duration,
}

impl RefreshConfig {
    /// Worker-brokered refresh (production OAuth path).
    pub fn worker(worker_url: impl Into<String>) -> Self {
        Self {
            backend: RefreshBackend::Worker {
                worker_url: worker_url.into(),
            },
            proactive_threshold: Duration::minutes(3),
            request_timeout: std::time::Duration::from_secs(15),
        }
    }

    /// Direct Supabase-Auth (GoTrue) refresh for the dev/test `--auto-signin`
    /// password-grant session, which has no Worker to refresh against.
    pub fn supabase(base_url: impl Into<String>, anon_key: impl Into<String>) -> Self {
        Self {
            backend: RefreshBackend::SupabaseAuth {
                base_url: base_url.into(),
                anon_key: anon_key.into(),
            },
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

/// Mutex payload guarding refresh attempts. Combines serialization
/// (the bare lock is the synchronization point) with rate-limiting
/// (`next_retry_at` debounces transient-failure storms — `TriggerSync`
/// callers don't have their own backoff, so we own it here).
///
/// `next_retry_at = Some(t)` means a previous attempt hit a transient
/// failure; we should reject the next attempt until `now >= t`.
/// `None` is the steady state.
#[derive(Debug, Default)]
pub struct RefreshGate {
    next_retry_at: Option<chrono::DateTime<Utc>>,
}

impl RefreshGate {
    /// When the next refresh attempt is allowed, if a transient failure
    /// (throttle, outage, transport error) is being waited out. The in-session
    /// refresh loop sleeps until this instant so a `Retry-After` is honoured.
    pub fn retry_at(&self) -> Option<chrono::DateTime<Utc>> {
        self.next_retry_at
    }
}

/// Fallback wait after a transient refresh failure that names no delay.
const DEFAULT_TRANSIENT_BACKOFF: Duration = Duration::seconds(30);
/// Smallest wait honoured from a `Retry-After` (a `0` must not become a spin).
const MIN_RETRY_AFTER: Duration = Duration::seconds(1);
/// Largest wait honoured from a `Retry-After`. The Worker's window is 60s; a
/// larger value is a misconfigured or hostile intermediary, and the access
/// token (about an hour) outlives a few minutes of waiting, so cap it.
const MAX_RETRY_AFTER: Duration = Duration::minutes(5);

/// Parse a `Retry-After` header value. Only the delta-seconds form is
/// understood (what the Worker sends); an HTTP-date or garbage yields `None`
/// so the caller falls back to its default backoff. Clamped to
/// `[MIN_RETRY_AFTER, MAX_RETRY_AFTER]`.
fn parse_retry_after(raw: &str) -> Option<Duration> {
    let secs: i64 = raw.trim().parse().ok()?;
    Some(Duration::seconds(secs.max(0)).clamp(MIN_RETRY_AFTER, MAX_RETRY_AFTER))
}

/// Proactive refresh. No-op if the current token has more than
/// `config.proactive_threshold` left on its lifetime.
pub async fn refresh_if_due(
    tokens: &TokenStore,
    refresh_lock: &Arc<Mutex<RefreshGate>>,
    state_tx: &watch::Sender<AuthState>,
    config: &RefreshConfig,
) -> Result<RefreshOutcome> {
    let now = Utc::now();
    let Some(entry) = tokens.current().await else {
        debug!("refresh_if_due: no token — treating as ReauthRequired");
        let _ = state_tx.send(AuthState::ReauthRequired {
            reason: ReauthReason::NeverAuthenticated,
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
    refresh_lock: &Arc<Mutex<RefreshGate>>,
    state_tx: &watch::Sender<AuthState>,
    config: &RefreshConfig,
    initial: TokenEntry,
) -> Result<RefreshOutcome> {
    // Serialize. A concurrent refresher will sit here; once it
    // releases, the *new* `TokenStore` snapshot is checked and we
    // skip if the other thread already refreshed past our threshold.
    let mut guard = refresh_lock.lock().await;

    // Debounce: if a previous attempt hit a transient failure and we
    // haven't reached its retry-at yet, short-circuit. Otherwise a
    // flapping Worker burns one round-trip per `TriggerSync` (subject
    // only to the 15s request timeout) since callers don't have their
    // own backoff.
    let now = Utc::now();
    if let Some(retry_at) = guard.next_retry_at {
        if now < retry_at {
            let wait_secs = (retry_at - now).num_seconds().max(0);
            debug!(
                wait_secs,
                "refresh: debounced — previous attempt hit transient failure"
            );
            return Err(anyhow!(
                "refresh debounced; retry in {wait_secs}s after recent transient failure"
            ));
        }
        // Past the retry window — clear and proceed.
        guard.next_retry_at = None;
    }

    // Re-check inside the lock — another caller may have changed
    // the store while we waited. Three cases:
    //   - Some(swapped) && fresh: another caller already refreshed.
    //     Return Refreshed without re-running the round-trip.
    //   - None: another caller hit ReauthRequired and cleared the
    //     store. Honor that decision; don't quietly repopulate.
    //   - Anything else: proceed with `initial` as planned.
    match tokens.current().await {
        Some(current)
            if current.access_token != initial.access_token
                && !current.is_due_for_refresh(config.proactive_threshold, Utc::now()) =>
        {
            debug!("refresh: another caller already refreshed while we waited");
            return Ok(RefreshOutcome::Refreshed);
        }
        None => {
            debug!("refresh: store cleared while we waited — honoring ReauthRequired");
            // Don't re-emit state; the caller that cleared already did.
            return Ok(RefreshOutcome::ReauthRequired);
        }
        _ => {}
    }

    let Some(refresh_token) = initial.refresh_token.as_ref() else {
        warn!("refresh: no refresh_token available — escalating to ReauthRequired");
        // Compare-and-clear so a fresh sign-in that raced this escalation stands.
        tokens.clear_if_unchanged(&initial.access_token).await;
        let _ = state_tx.send(AuthState::ReauthRequired {
            reason: ReauthReason::TokenExpired,
        });
        return Ok(RefreshOutcome::ReauthRequired);
    };

    let _ = state_tx.send(AuthState::Refreshing);

    let outcome = exchange_refresh_token(
        &config.backend,
        refresh_token,
        config.request_timeout,
        config.proactive_threshold,
    )
    .await;

    match outcome {
        Ok(new_entry) => {
            info!(
                expires_at = %new_entry.expires_at,
                "refresh: succeeded"
            );
            tokens.set(new_entry).await;
            let _ = state_tx.send(AuthState::Authenticated);
            // Successful round-trip — clear any prior transient gate.
            guard.next_retry_at = None;
            Ok(RefreshOutcome::Refreshed)
        }
        Err(RefreshError::Reauth(reason)) => {
            warn!(reason = %reason, "refresh: Worker rejected — ReauthRequired");
            // The round-trip above ran without the token lock held, so an
            // interactive OAuth sign-in may have `set` a fresh token in the
            // meantime. Clear only the dead token we were refreshing — never a
            // newer one — so that concurrent sign-in isn't silently dropped.
            if tokens.clear_if_unchanged(&initial.access_token).await {
                let _ = state_tx.send(AuthState::ReauthRequired {
                    reason: ReauthReason::TokenExpired,
                });
            } else {
                // A newer token landed during the round-trip; it stands, and
                // its own sign-in owns the auth state — don't escalate to reauth.
                debug!("refresh: a newer token was set during the round-trip — keeping it");
            }
            guard.next_retry_at = None;
            Ok(RefreshOutcome::ReauthRequired)
        }
        Err(RefreshError::Transient {
            error,
            category,
            retry_after,
        }) => {
            warn!(
                error = %error,
                category = ?category,
                retry_after_secs = retry_after.map(|d| d.num_seconds()),
                "refresh: transient failure — keeping current token"
            );
            // Don't clear the store on a transient error (a throttle or an
            // outage says nothing about the token) — caller can decide to
            // retry. Signal Unavailable, never ReauthRequired; debounce future
            // attempts via the gate so a flapping or throttling Worker doesn't
            // get a round-trip per call. A `Retry-After` sets the wait.
            let retry_at = Utc::now() + retry_after.unwrap_or(DEFAULT_TRANSIENT_BACKOFF);
            guard.next_retry_at = Some(retry_at);
            let _ = state_tx.send(AuthState::AuthUnavailable {
                reason: format!("Worker /token transient failure ({category:?}): {error}"),
                retry_at,
            });
            Err(anyhow!("refresh transient failure: {error}"))
        }
    }
}

#[derive(Debug)]
enum RefreshError {
    /// The server says this credential is bad (see [`classify_status`]) —
    /// user must re-auth.
    Reauth(String),
    /// Nothing is known to be wrong with the token: transport failure, a
    /// throttle (429), a timeout (408) or an outage (5xx). Keep the session and
    /// retry; `retry_after` is the server-stated delay (already clamped) when
    /// it sent one, otherwise the default backoff applies.
    Transient {
        error: anyhow::Error,
        category: SyncErrorCategory,
        retry_after: Option<Duration>,
    },
}

impl RefreshError {
    fn transport(error: anyhow::Error) -> Self {
        Self::Transient {
            error,
            category: SyncErrorCategory::Network,
            retry_after: None,
        }
    }
}

/// What an HTTP status on a refresh grant means for the session.
#[derive(Debug, PartialEq, Eq)]
enum StatusVerdict {
    /// The refresh token (or the account behind it) is rejected: clear and
    /// require sign-in.
    Reauth,
    /// Keep the session and retry later, classified for logging.
    Transient(SyncErrorCategory),
}

/// The refresh-error taxonomy for a non-success status. Only statuses that
/// say "this credential is bad" end the session; anything that says "slow
/// down" or "try later", and anything that is not about the credential, keeps
/// it.
///
/// - `400`, `401`: invalid or revoked grant (GoTrue answers `400
///   invalid_grant`, the Worker `401`). Reauth.
/// - `403`: the account is refused (banned or removed). Reauth.
/// - `422`: GoTrue's "this request cannot be processed" for a bad token. Reauth.
/// - `429`: throttled; the Worker shares one per-address limit between code
///   exchange and refresh, so people behind one address hit it with a valid
///   token. Transient (`RateLimit`).
/// - `408`: request timeout. Transient (`Timeout`).
/// - `5xx`: outage. Transient (`CloudOutage`).
/// - every other status (404/405 from a mis-pointed URL, 3xx, 413, ...): says
///   nothing about the token, so keeping the session and retrying with backoff
///   is the safe side; signing someone out over a deployment or proxy fault is
///   not recoverable by them. Transient (`Network`).
fn classify_status(status: reqwest::StatusCode) -> StatusVerdict {
    match status.as_u16() {
        400 | 401 | 403 | 422 => StatusVerdict::Reauth,
        429 => StatusVerdict::Transient(SyncErrorCategory::RateLimit),
        408 => StatusVerdict::Transient(SyncErrorCategory::Timeout),
        500..=599 => StatusVerdict::Transient(SyncErrorCategory::CloudOutage),
        _ => StatusVerdict::Transient(SyncErrorCategory::Network),
    }
}

/// Turn a non-success status (plus optional raw `Retry-After` and body) into a
/// [`RefreshError`] per [`classify_status`].
fn error_for_status(
    status: reqwest::StatusCode,
    retry_after: Option<&str>,
    body: &str,
) -> RefreshError {
    match classify_status(status) {
        StatusVerdict::Reauth => RefreshError::Reauth(format!("{status}: {body}")),
        StatusVerdict::Transient(category) => RefreshError::Transient {
            error: anyhow!("token endpoint returned {status}: {body}"),
            category,
            retry_after: retry_after.and_then(parse_retry_after),
        },
    }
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

/// Redeem the rotating refresh token for a fresh [`TokenEntry`], routing the HTTP
/// leg by backend. Everything around it — threshold, serialization, escalation,
/// rotation, persistence — is shared in [`do_refresh`], so both auth modes get the
/// same correctness guarantees; only the endpoint differs.
async fn exchange_refresh_token(
    backend: &RefreshBackend,
    refresh_token: &str,
    timeout: std::time::Duration,
    proactive_threshold: Duration,
) -> std::result::Result<TokenEntry, RefreshError> {
    match backend {
        RefreshBackend::Worker { worker_url } => {
            exchange_via_worker(worker_url, refresh_token, timeout, proactive_threshold).await
        }
        RefreshBackend::SupabaseAuth { base_url, anon_key } => {
            exchange_via_supabase(
                base_url,
                anon_key,
                refresh_token,
                timeout,
                proactive_threshold,
            )
            .await
        }
    }
}

async fn exchange_via_worker(
    worker_url: &str,
    refresh_token: &str,
    timeout: std::time::Duration,
    proactive_threshold: Duration,
) -> std::result::Result<TokenEntry, RefreshError> {
    let url = format!("{}/token", worker_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| RefreshError::transport(anyhow!(e)))?;
    let resp = client
        .post(&url)
        .json(&serde_json::json!({
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        }))
        .send()
        .await
        .map_err(|e| RefreshError::transport(anyhow!(e).context("POST /token (refresh)")))?;

    let status = resp.status();
    if !status.is_success() {
        // Not every 4xx means "the token is dead": 429 is the Worker's
        // per-address throttle. See `classify_status`.
        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let body = resp.text().await.unwrap_or_default();
        return Err(error_for_status(status, retry_after.as_deref(), &body));
    }

    let parsed: RefreshResponse = resp
        .json()
        .await
        .map_err(|e| RefreshError::transport(anyhow!(e).context("decode /token response")))?;

    // Reject expires_in shorter than the proactive threshold. With
    // a tiny lifetime (say 30s) and a 180s threshold, every
    // subsequent `refresh_if_due` would see the new token already
    // "due" and trigger another round-trip → refresh storm. Surface
    // this as a Reauth so the user signs in fresh; the upstream
    // misconfiguration (IdP returning sub-threshold lifetimes) gets
    // visible in logs rather than burning Worker QPS.
    token_entry_from_response(parsed, proactive_threshold)
}

/// GoTrue refresh for the `--auto-signin` password-grant session: reuse the sync
/// crate's [`nodespace_sync::auth::supabase::refresh_session`] — the same grant the
/// password sign-in used — which rotates and returns a new refresh token. The
/// sub-threshold guard applies identically to the Worker path.
async fn exchange_via_supabase(
    base_url: &str,
    anon_key: &str,
    refresh_token: &str,
    timeout: std::time::Duration,
    proactive_threshold: Duration,
) -> std::result::Result<TokenEntry, RefreshError> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| RefreshError::transport(anyhow!(e)))?;
    match nodespace_sync::auth::supabase::refresh_session(
        &client,
        base_url,
        anon_key,
        refresh_token,
    )
    .await
    {
        Ok(session) => token_entry_from_response(
            RefreshResponse {
                access_token: session.access_token,
                refresh_token: session.refresh_token,
                expires_in: session.expires_in,
            },
            proactive_threshold,
        ),
        Err(e) => Err(classify_supabase_refresh_error(e)),
    }
}

/// Map a [`nodespace_sync::auth::supabase::refresh_session`] failure onto the
/// refresh-error taxonomy ([`classify_status`], the same table as the Worker
/// path): a typed non-success answer is classified by its status and
/// `Retry-After`; anything else (transport error, undecodable body) is
/// transient, so the current token is kept for a retry.
fn classify_supabase_refresh_error(err: anyhow::Error) -> RefreshError {
    match err.downcast_ref::<nodespace_sync::auth::supabase::RefreshRejected>() {
        Some(r) => error_for_status(r.status, r.retry_after.as_deref(), &r.body),
        None => RefreshError::transport(err),
    }
}

fn token_entry_from_response(
    parsed: RefreshResponse,
    proactive_threshold: Duration,
) -> std::result::Result<TokenEntry, RefreshError> {
    let threshold_secs = proactive_threshold.num_seconds().max(0);
    // Conservative default if Worker omits expires_in entirely —
    // assume 1 hour. The threshold check below catches the
    // misconfigured-IdP case where this default itself is too short.
    let raw_expires_in = parsed.expires_in.unwrap_or(3600);
    if raw_expires_in <= threshold_secs {
        return Err(RefreshError::Reauth(format!(
            "expires_in {raw_expires_in}s is at or below proactive_threshold {threshold_secs}s — \
             would refresh-storm; treating as ReauthRequired"
        )));
    }
    Ok(TokenEntry {
        access_token: parsed.access_token,
        refresh_token: parsed.refresh_token,
        expires_at: Utc::now() + Duration::seconds(raw_expires_in),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::keychain::InMemoryStore;
    use crate::auth::session;
    use crate::auth::token::TokenEntry;

    fn channels() -> (
        Arc<Mutex<RefreshGate>>,
        watch::Sender<AuthState>,
        watch::Receiver<AuthState>,
    ) {
        let lock = Arc::new(Mutex::new(RefreshGate::default()));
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

        let config = RefreshConfig::worker("http://example.invalid");
        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("skip path is infallible");
        assert_eq!(outcome, RefreshOutcome::Skipped);
        // State channel should NOT have transitioned.
        assert_eq!(*tx.borrow(), AuthState::Authenticated);
    }

    #[tokio::test]
    async fn refresh_if_due_with_no_token_signals_never_authenticated() {
        let tokens = TokenStore::new();
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::worker("http://example.invalid");

        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("no-token path is infallible");
        assert_eq!(outcome, RefreshOutcome::ReauthRequired);
        // Cold-boot semantics: emits `NeverAuthenticated`, not the
        // misleading `TokenExpired` (the user never signed in).
        assert!(matches!(
            *tx.borrow(),
            AuthState::ReauthRequired {
                reason: ReauthReason::NeverAuthenticated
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

        let config = RefreshConfig::worker("http://example.invalid");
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
        // Spec: T-3min proactive threshold; 15s request timeout
        // (matching the initial /token exchange).
        let config = RefreshConfig::worker("http://example.invalid");
        assert_eq!(config.proactive_threshold, Duration::minutes(3));
        assert_eq!(config.request_timeout, std::time::Duration::from_secs(15));
    }

    #[tokio::test]
    async fn debounce_short_circuits_after_transient() {
        // Seed the gate with a future retry_at — simulates a prior
        // transient failure. The next refresh attempt should bail
        // out without touching the network.
        let lock = Arc::new(Mutex::new(RefreshGate {
            next_retry_at: Some(Utc::now() + Duration::seconds(30)),
        }));
        let (tx, _rx) = watch::channel(AuthState::Authenticated);
        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let config = RefreshConfig::worker("http://example.invalid");

        let err = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect_err("debounced calls return Err");
        assert!(format!("{err}").contains("debounced"));
        // No state transition while debounced.
        assert_eq!(*tx.borrow(), AuthState::Authenticated);
    }

    #[test]
    fn token_entry_rejects_sub_threshold_expires_in() {
        // Worker returns 30s lifetime; our proactive threshold is
        // 180s. The post-refresh entry would be "already due" → tight
        // refresh storm. We surface this as Reauth instead.
        let resp = RefreshResponse {
            access_token: "new-jwt".into(),
            refresh_token: Some("new-rt".into()),
            expires_in: Some(30),
        };
        let result = token_entry_from_response(resp, Duration::seconds(180));
        match result {
            Err(RefreshError::Reauth(msg)) => {
                assert!(msg.contains("expires_in"));
                assert!(msg.contains("refresh-storm"));
            }
            other => panic!("expected Reauth, got {other:?}"),
        }
    }

    #[test]
    fn token_entry_accepts_normal_expires_in() {
        let resp = RefreshResponse {
            access_token: "new-jwt".into(),
            refresh_token: Some("new-rt".into()),
            expires_in: Some(3600),
        };
        let entry = token_entry_from_response(resp, Duration::seconds(180))
            .expect("normal expires_in accepted");
        assert_eq!(entry.access_token, "new-jwt");
    }

    /// Fake `/token` server: binds on 127.0.0.1:0, replies to every
    /// fully-drained POST with `status_line` + `body`, and counts
    /// *completed* incoming requests via a shared atomic counter.
    /// `status_line` is the reason phrase after the version, e.g.
    /// `"200 OK"` for the happy path or `"401 Unauthorized"` to model a
    /// server-side revoke (the refresh path maps any 4xx to reauth).
    ///
    /// Returns `(url, counter, JoinHandle)` so the test can abort the
    /// listener task at end-of-test rather than relying on tokio's
    /// runtime-drop cleanup — the latter is fragile against future
    /// test changes that hold the runtime longer.
    ///
    /// Hand-rolled HTTP is intentional: it avoids adding a
    /// test-only HTTP-server crate (wiremock / mockito). If a future
    /// test needs to inspect auth headers or simulate failure
    /// modes, swap in `mockito` then.
    async fn spawn_token_server(
        status_line: &'static str,
        body: &'static [u8],
    ) -> (
        String,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_token_server_with_headers(status_line, "", body).await
    }

    /// As [`spawn_token_server`], plus `extra_headers` (each line ending in
    /// `\r\n`, e.g. `"Retry-After: 60\r\n"`) in every response.
    async fn spawn_token_server_with_headers(
        status_line: &'static str,
        extra_headers: &'static str,
        body: &'static [u8],
    ) -> (
        String,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let counter = std::sync::Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("local_addr").port();
        let counter_for_handler = counter.clone();

        let handle = tokio::spawn(async move {
            loop {
                let (mut sock, _) = match listener.accept().await {
                    Ok(s) => s,
                    Err(_) => return,
                };
                let counter = counter_for_handler.clone();
                tokio::spawn(async move {
                    // Drain the HTTP request: read headers until
                    // `\r\n\r\n`, parse Content-Length, then read that
                    // many body bytes. A single small read is not
                    // enough — reqwest can send headers and body in
                    // separate TCP writes, and on a busy runner the
                    // second packet may not have arrived when the
                    // first `read` returns. Without the drain,
                    // closing the socket prematurely makes reqwest
                    // surface a transient error → flaky test.
                    let mut buf = Vec::with_capacity(4096);
                    let mut chunk = [0u8; 1024];
                    let header_end;
                    loop {
                        match sock.read(&mut chunk).await {
                            Ok(0) => return, // client closed early
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                            Err(_) => return,
                        }
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = pos + 4;
                            break;
                        }
                    }
                    let headers = std::str::from_utf8(&buf[..header_end]).unwrap_or("");
                    let content_length: usize = headers
                        .lines()
                        .find_map(|line| {
                            let lower = line.to_ascii_lowercase();
                            lower
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                        })
                        .unwrap_or(0);
                    while buf.len() - header_end < content_length {
                        match sock.read(&mut chunk).await {
                            Ok(0) => break,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                            Err(_) => break,
                        }
                    }

                    // Bump the counter only after a fully-drained
                    // request so dead connections (accept-then-drop)
                    // can't inflate the count.
                    counter.fetch_add(1, Ordering::SeqCst);

                    let response = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n\
                         {extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(response.as_bytes()).await;
                    let _ = sock.write_all(body).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        (format!("http://127.0.0.1:{port}"), counter, handle)
    }

    /// Happy-path `/token` server: returns a fresh access/refresh pair
    /// (`refreshed-jwt` / `refreshed-rt`) on every POST.
    async fn spawn_fake_token_server() -> (
        String,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_token_server(
            "200 OK",
            b"{\"access_token\":\"refreshed-jwt\",\
              \"refresh_token\":\"refreshed-rt\",\"expires_in\":3600}",
        )
        .await
    }

    /// Revoking `/token` server: returns `401 Unauthorized` on every
    /// POST, modelling a server-side refresh-token revoke. The refresh
    /// path maps any 4xx to `ReauthRequired`.
    async fn spawn_revoking_token_server() -> (
        String,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_token_server("401 Unauthorized", b"{\"error\":\"invalid_grant\"}").await
    }

    /// Concurrent-refresh test. N concurrent `refresh_if_due`
    /// calls against the same `TokenStore` + `RefreshGate` must
    /// collapse to a **single** network round-trip via the
    /// lock-then-recheck shape in `do_refresh`.
    ///
    /// Steps:
    /// 1. Spawn a fake `/token` server counting incoming POSTs.
    /// 2. Seed a refresh-token-bearing entry inside the proactive
    ///    threshold.
    /// 3. Spawn 10 concurrent `refresh_if_due` calls.
    /// 4. Assert the server saw exactly 1 request and every caller
    ///    came back with a usable token (`Refreshed` or `Skipped`,
    ///    never an error or `ReauthRequired`).
    /// 5. Bonus: the final `TokenStore` contents reflect the
    ///    refreshed pair (`refreshed-jwt` / `refreshed-rt`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_refresh_n10_collapses_to_one_round_trip() {
        let (worker_url, counter, server_handle) = spawn_fake_token_server().await;

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                // Inside the proactive threshold — every caller will
                // try to refresh.
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;

        let lock = Arc::new(Mutex::new(RefreshGate::default()));
        let (tx, _rx) = watch::channel(AuthState::Authenticated);
        let config = RefreshConfig::worker(worker_url);

        const N: usize = 10;
        // Barrier releases all 10 tasks at the same scheduler tick, so the
        // collapse is measured against genuinely concurrent callers rather than
        // against `tokio::spawn` order serializing them into ten sequential
        // calls. It makes the contention real; it cannot dictate the order the
        // scheduler then runs them in, which is why the assertions below turn on
        // the round-trip count rather than on who took which path.
        let barrier = Arc::new(tokio::sync::Barrier::new(N));

        let mut handles = Vec::with_capacity(N);
        for _ in 0..N {
            let tokens = tokens.clone();
            let lock = lock.clone();
            let tx = tx.clone();
            let config = config.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                // Per-call 10s timeout so a regression in the
                // lock-then-recheck logic (e.g. a deadlock from
                // taking the lock without releasing it) fails fast
                // with a useful message rather than the harness-wide
                // default timeout.
                tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    refresh_if_due(&tokens, &lock, &tx, &config),
                )
                .await
            }));
        }

        let mut outcomes = Vec::with_capacity(N);
        for h in handles {
            let outer = h.await.expect("join");
            let inner = outer.expect("refresh_if_due timed out");
            outcomes.push(inner.expect("refresh_if_due returned Err"));
        }

        // Every caller ends up with a usable token — nobody errors out and
        // nobody is bounced to re-auth. `Refreshed` and `Skipped` are both
        // correct outcomes: a caller that reaches its pre-lock due-check after
        // the winner has already swapped the store sees a fresh token and
        // returns `Skipped` without taking the gate. That is the design working,
        // not a defect, and which callers land on which side is decided by the
        // scheduler — asserting all N are `Refreshed` made this test fail on a
        // loaded machine. The invariant that actually matters is the round-trip
        // count below; `refresh_recheck_reports_refreshed_when_the_store_was_swapped`
        // covers the lock-then-recheck branch deterministically.
        for (i, outcome) in outcomes.iter().enumerate() {
            assert!(
                matches!(outcome, RefreshOutcome::Refreshed | RefreshOutcome::Skipped),
                "caller {i}: expected Refreshed or Skipped, got {outcome:?}"
            );
        }
        let refreshed = outcomes
            .iter()
            .filter(|o| **o == RefreshOutcome::Refreshed)
            .count();
        assert!(
            refreshed >= 1,
            "at least the caller that won the gate must report Refreshed"
        );

        // Exactly one network round-trip — every other caller either observed
        // the already-refreshed store via the lock-then-recheck branch or
        // skipped ahead of the gate. Neither issues a request.
        let request_count = counter.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            request_count, 1,
            "expected one /token POST across {N} concurrent callers, got {request_count}"
        );

        // Store reflects the refreshed pair.
        let current = tokens.current().await.expect("store populated");
        assert_eq!(current.access_token, "refreshed-jwt");
        assert_eq!(current.refresh_token.as_deref(), Some("refreshed-rt"));

        // Clean up the listener task explicitly rather than leaning
        // on tokio's runtime-drop behavior.
        server_handle.abort();
    }

    /// The lock-then-recheck branch, pinned deterministically. A caller that
    /// passed its due-check and then waited out the gate must report the token
    /// another caller installed while it waited as `Refreshed`, without a
    /// round-trip of its own.
    ///
    /// This drives `do_refresh` directly with the stale pre-gate snapshot rather
    /// than racing N tasks, because "who reaches the gate before the winner
    /// swaps the store" is the scheduler's decision, not the code's — the
    /// concurrent test above can only sample this branch by luck, so the branch
    /// needs a test that cannot miss it.
    #[tokio::test]
    async fn refresh_recheck_reports_refreshed_when_the_store_was_swapped() {
        let (worker_url, counter, server_handle) = spawn_fake_token_server().await;

        // The snapshot this caller took before it queued on the gate: due for
        // refresh, so it committed to `do_refresh` rather than skipping.
        let initial = TokenEntry {
            access_token: "jwt".into(),
            refresh_token: Some("rt".into()),
            expires_at: Utc::now() + Duration::seconds(60),
        };
        // While it waited, the winning caller completed its round-trip and
        // installed a fresh, differently-keyed token.
        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "refreshed-jwt".into(),
                refresh_token: Some("refreshed-rt".into()),
                expires_at: Utc::now() + Duration::seconds(3600),
            })
            .await;

        let lock = Arc::new(Mutex::new(RefreshGate::default()));
        let (tx, _rx) = watch::channel(AuthState::Authenticated);
        let config = RefreshConfig::worker(worker_url);

        let outcome = do_refresh(&tokens, &lock, &tx, &config, initial)
            .await
            .expect("recheck must not error");

        assert_eq!(
            outcome,
            RefreshOutcome::Refreshed,
            "a caller that waited out the gate must report the swapped token as Refreshed"
        );
        assert_eq!(
            counter.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the waiting caller must not re-run the round-trip the winner already made"
        );
        // The winner's token stands — the waiter must not have overwritten it.
        let current = tokens.current().await.expect("store populated");
        assert_eq!(current.access_token, "refreshed-jwt");

        server_handle.abort();
    }

    /// The other half of the recheck guard: a *different* token in the store is
    /// not on its own reason to stand down. If what the winner installed is
    /// itself already inside the proactive threshold, the waiting caller must
    /// still run its own round-trip rather than report someone else's
    /// about-to-expire token as `Refreshed` and leave the daemon holding it.
    ///
    /// Without this case, dropping the freshness half of the guard in
    /// `do_refresh` — reporting `Refreshed` on any swap — passes every other
    /// test in the suite while silently skipping a refresh that was due.
    #[tokio::test]
    async fn refresh_recheck_still_refreshes_when_the_swapped_token_is_also_due() {
        let (worker_url, counter, server_handle) = spawn_fake_token_server().await;

        let initial = TokenEntry {
            access_token: "jwt".into(),
            refresh_token: Some("rt".into()),
            expires_at: Utc::now() + Duration::seconds(60),
        };
        // A different token landed while we waited — but it expires just as soon,
        // so it is no help to anyone.
        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "other-jwt".into(),
                refresh_token: Some("other-rt".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;

        let lock = Arc::new(Mutex::new(RefreshGate::default()));
        let (tx, _rx) = watch::channel(AuthState::Authenticated);
        let config = RefreshConfig::worker(worker_url);

        let outcome = do_refresh(&tokens, &lock, &tx, &config, initial)
            .await
            .expect("refresh must not error");

        assert_eq!(outcome, RefreshOutcome::Refreshed);
        assert_eq!(
            counter.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a swapped-but-still-due token must not short-circuit the refresh"
        );
        let current = tokens.current().await.expect("store populated");
        assert_eq!(
            current.access_token, "refreshed-jwt",
            "the store must end up holding the token this caller fetched"
        );

        server_handle.abort();
    }

    /// Rotation persists the newest token. A successful refresh rotates
    /// the refresh token inside `TokenStore`; the daemon then persists
    /// `TokenStore::current().refresh_token` to the keychain. This pins
    /// that the value reaching the keychain is the freshly-rotated token
    /// — never the pre-rotation one the Worker just superseded (a stale
    /// token re-save would resurrect a dead credential on the next boot).
    #[tokio::test]
    async fn rotation_persists_newest_refresh_token_never_the_old_one() {
        let (worker_url, _counter, server_handle) = spawn_fake_token_server().await;

        // A prior boot persisted `rt-old`; the live store carries it too,
        // inside the proactive window so the refresh round-trip fires.
        let keychain = InMemoryStore::default();
        session::save(&keychain, "u1", "rt-old", &worker_url).expect("seed prior session");

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt-old".into(),
                refresh_token: Some("rt-old".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::worker(worker_url.clone());

        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("refresh round-trip");
        assert_eq!(outcome, RefreshOutcome::Refreshed);

        // The store now holds the rotated pair; the pre-rotation token is gone.
        let current = tokens.current().await.expect("store populated");
        assert_eq!(current.refresh_token.as_deref(), Some("refreshed-rt"));

        // Persist step (mirrors the daemon's post-refresh persist): save
        // whatever the single-source-of-truth store now holds.
        let latest = current.refresh_token.expect("rotated refresh token");
        session::save(&keychain, "u1", &latest, &worker_url).expect("persist rotated session");

        let persisted = session::load(&keychain, "u1").expect("session round-trips");
        assert_eq!(
            persisted.refresh_token, "refreshed-rt",
            "the newest token is persisted"
        );
        assert_ne!(
            persisted.refresh_token, "rt-old",
            "the dead pre-rotation token is overwritten in place, never re-saved"
        );

        server_handle.abort();
    }

    /// Server-side revoke wipes the persisted keychain item. When the
    /// Worker rejects the refresh token (4xx), the proactive-refresh step
    /// resolves to `ReauthRequired`; the daemon then clears the persisted
    /// session so a restart can't resume the revoked session. This pins
    /// the revoke→wipe pairing using the real refresh decision (against a
    /// 401 `/token` server) plus the real `session::clear`, against the
    /// injected in-memory keychain.
    #[tokio::test]
    async fn server_revoke_forces_reauth_then_wipes_persisted_token() {
        let (worker_url, _counter, server_handle) = spawn_revoking_token_server().await;

        // A resumed session: a persisted (now-dead) token + the live store
        // seeded from it, due for refresh.
        let keychain = InMemoryStore::default();
        session::save(&keychain, "u1", "rt-dead", &worker_url).expect("seed persisted session");
        assert!(
            session::load(&keychain, "u1").is_some(),
            "precondition: session persisted"
        );

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt-dead".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::worker(worker_url);

        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("revoke path is graceful");
        assert_eq!(outcome, RefreshOutcome::ReauthRequired);
        assert!(
            tokens.current().await.is_none(),
            "in-memory token cleared on revoke"
        );

        // On ReauthRequired the daemon wipes the persisted item so a restart
        // cannot resume the revoked session.
        session::clear(&keychain, "u1").expect("delete succeeds");
        assert!(
            session::load(&keychain, "u1").is_none(),
            "persisted token wiped → a restart cannot resume the revoked session"
        );

        server_handle.abort();
    }

    /// A dead refresh token forces re-auth and is never silently retried.
    /// The first tick sends the token once, is rejected, and clears the
    /// store; every subsequent tick sees no token and short-circuits to
    /// `ReauthRequired` WITHOUT a network round-trip — so the dead token
    /// is never replayed against the Worker.
    #[tokio::test]
    async fn dead_refresh_token_forces_reauth_and_is_never_silently_retried() {
        use std::sync::atomic::Ordering;

        let (worker_url, counter, server_handle) = spawn_revoking_token_server().await;

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt-dead".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::worker(worker_url);

        // First tick: the dead token is sent once and rejected.
        let first = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("first attempt graceful");
        assert_eq!(first, RefreshOutcome::ReauthRequired);
        assert!(
            tokens.current().await.is_none(),
            "store cleared → no token left to retry"
        );
        assert!(matches!(
            *tx.borrow(),
            AuthState::ReauthRequired {
                reason: ReauthReason::TokenExpired
            }
        ));
        assert_eq!(
            counter.load(Ordering::SeqCst),
            1,
            "dead token sent exactly once"
        );

        // Subsequent ticks: no token in the store, so refresh short-circuits
        // to ReauthRequired without any /token round-trip.
        for _ in 0..3 {
            let again = refresh_if_due(&tokens, &lock, &tx, &config)
                .await
                .expect("no-token path is infallible");
            assert_eq!(again, RefreshOutcome::ReauthRequired);
        }
        assert_eq!(
            counter.load(Ordering::SeqCst),
            1,
            "the dead token is never replayed against the Worker"
        );

        server_handle.abort();
    }

    // --- Supabase Auth (GoTrue) backend — the `--auto-signin` refresh path ------
    //
    // These drive `refresh_if_due` with the `SupabaseAuth` backend against the same
    // hand-rolled fake HTTP server the Worker tests use (it answers any path, and
    // `supabase::refresh_session` POSTs to `/auth/v1/token`). A GoTrue token
    // response is `{access_token, refresh_token, expires_in}` — the same shape the
    // Worker returns — so the fixtures only differ in the backend the config picks.

    /// Happy-path GoTrue `/auth/v1/token` server: returns a rotated access/refresh
    /// pair (`gotrue-jwt` / `gotrue-rt`).
    async fn spawn_fake_gotrue_server() -> (
        String,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_token_server(
            "200 OK",
            b"{\"access_token\":\"gotrue-jwt\",\
              \"refresh_token\":\"gotrue-rt\",\"expires_in\":3600}",
        )
        .await
    }

    /// An about-to-expire `--auto-signin` (password-grant) session refreshes through
    /// the Supabase backend: the round-trip fires, the rotated refresh token
    /// replaces the old one, and the access token updates in the store. This is the
    /// core of the fix — before it, the auto-signin session was never refreshed.
    #[tokio::test]
    async fn supabase_backend_refreshes_and_rotates_the_token() {
        let (base_url, counter, server_handle) = spawn_fake_gotrue_server().await;

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt-old".into(),
                refresh_token: Some("rt-old".into()),
                // Inside the proactive threshold ⇒ the refresh round-trip fires.
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::supabase(base_url, "anon-key");

        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("supabase refresh round-trip");
        assert_eq!(outcome, RefreshOutcome::Refreshed);
        assert_eq!(
            counter.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "exactly one GoTrue refresh round-trip"
        );

        let current = tokens.current().await.expect("store populated");
        assert_eq!(current.access_token, "gotrue-jwt", "access token updated");
        assert_eq!(
            current.refresh_token.as_deref(),
            Some("gotrue-rt"),
            "rotated refresh token replaces the old one"
        );
        assert_eq!(*tx.borrow(), AuthState::Authenticated);

        server_handle.abort();
    }

    /// A dead/expired refresh token (GoTrue answers 4xx) escalates to
    /// `ReauthRequired` and clears the store — the auto-signin analogue of a
    /// server-side revoke. This is the "works once then wedges" case surfaced
    /// clearly instead of a silent 401 loop.
    #[tokio::test]
    async fn supabase_backend_dead_refresh_token_forces_reauth() {
        let (base_url, _counter, server_handle) =
            spawn_token_server("400 Bad Request", b"{\"error\":\"invalid_grant\"}").await;

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt-dead".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::supabase(base_url, "anon-key");

        let outcome = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect("dead-token path is graceful");
        assert_eq!(outcome, RefreshOutcome::ReauthRequired);
        assert!(
            tokens.current().await.is_none(),
            "store cleared on a rejected refresh token"
        );
        assert!(matches!(
            *tx.borrow(),
            AuthState::ReauthRequired {
                reason: ReauthReason::TokenExpired
            }
        ));

        server_handle.abort();
    }

    /// A transient GoTrue failure (5xx) is NOT terminal: the current token is kept
    /// (not cleared) and the attempt returns `Err` so the caller retries — a network
    /// blip must not wedge the session into re-auth.
    #[tokio::test]
    async fn supabase_backend_transient_5xx_keeps_token() {
        let (base_url, _counter, server_handle) =
            spawn_token_server("500 Internal Server Error", b"{}").await;

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::supabase(base_url, "anon-key");

        let err = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect_err("a 5xx is a transient Err, not a clean outcome");
        assert!(format!("{err}").contains("transient"));
        assert!(
            tokens.current().await.is_some(),
            "transient failure keeps the current token for a retry"
        );
        assert!(matches!(*tx.borrow(), AuthState::AuthUnavailable { .. }));

        server_handle.abort();
    }

    // ---- throttle / transient handling (a 429 must never sign anyone out) ----

    fn due_token() -> TokenEntry {
        TokenEntry {
            access_token: "jwt".into(),
            refresh_token: Some("rt".into()),
            expires_at: Utc::now() + Duration::seconds(60),
        }
    }

    /// Run one refresh against `status_line`/`headers`/`body` and return
    /// (result, store, state receiver, gate lock, request counter, server handle).
    async fn refresh_against(
        status_line: &'static str,
        headers: &'static str,
        body: &'static [u8],
    ) -> (
        Result<RefreshOutcome>,
        TokenStore,
        Vec<AuthState>,
        Arc<Mutex<RefreshGate>>,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        String,
        tokio::task::JoinHandle<()>,
    ) {
        let (worker_url, counter, server_handle) =
            spawn_token_server_with_headers(status_line, headers, body).await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, mut rx) = channels();
        // Record every state the machine passes through.
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_w = seen.clone();
        let watcher = tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                seen_w.lock().unwrap().push(rx.borrow().clone());
            }
        });
        let config = RefreshConfig::worker(worker_url.clone());
        let result = refresh_if_due(&tokens, &lock, &tx, &config).await;
        drop(tx);
        let _ = watcher.await;
        let states = seen.lock().unwrap().clone();
        (
            result,
            tokens,
            states,
            lock,
            counter,
            worker_url,
            server_handle,
        )
    }

    fn never_reauth(states: &[AuthState]) {
        assert!(
            !states
                .iter()
                .any(|s| matches!(s, AuthState::ReauthRequired { .. })),
            "a transient failure must never emit ReauthRequired: {states:?}"
        );
    }

    /// 429 with `Retry-After: 60`: the token and session survive, the state is
    /// AuthUnavailable (not ReauthRequired), the retry is scheduled ~60s out, an
    /// immediate second attempt does not hit the network, and once the stated
    /// delay has passed the refresh goes out again (and succeeds).
    #[tokio::test]
    async fn throttled_429_with_retry_after_keeps_session_and_retries_after_delay() {
        use std::sync::atomic::Ordering;
        let (result, tokens, states, lock, counter, worker_url, server_handle) = refresh_against(
            "429 Too Many Requests",
            "Retry-After: 60\r\n",
            b"{\"error\":\"rate_limited\"}",
        )
        .await;

        let err = result.expect_err("a throttle is a transient Err, not a clean outcome");
        assert!(format!("{err}").contains("transient"));
        assert_eq!(
            tokens.current().await.expect("token kept").access_token,
            "jwt"
        );
        never_reauth(&states);
        let Some(AuthState::AuthUnavailable { retry_at, .. }) = states.last().cloned() else {
            panic!("expected AuthUnavailable, got {states:?}");
        };
        let wait = (retry_at - Utc::now()).num_seconds();
        assert!(
            (55..=60).contains(&wait),
            "retry scheduled per Retry-After (60s), got {wait}s"
        );
        assert_eq!(lock.lock().await.retry_at(), Some(retry_at));
        assert_eq!(counter.load(Ordering::SeqCst), 1);

        // Within the window: debounced, no second request.
        let (tx2, _rx2) = watch::channel(AuthState::Authenticated);
        let config = RefreshConfig::worker(worker_url);
        let err = refresh_if_due(&tokens, &lock, &tx2, &config)
            .await
            .expect_err("debounced inside the Retry-After window");
        assert!(format!("{err}").contains("debounced"));
        assert_eq!(
            counter.load(Ordering::SeqCst),
            1,
            "no request while waiting"
        );

        // After the stated delay: the refresh is attempted again.
        lock.lock().await.next_retry_at = Some(Utc::now() - Duration::seconds(1));
        let _ = refresh_if_due(&tokens, &lock, &tx2, &config).await;
        assert_eq!(counter.load(Ordering::SeqCst), 2, "retried after the delay");
        assert!(tokens.current().await.is_some());

        server_handle.abort();
    }

    /// 429 without `Retry-After` (or with an unusable one): keep the session and
    /// fall back to the default 30s backoff.
    #[tokio::test]
    async fn throttled_429_without_retry_after_falls_back_to_default_backoff() {
        for headers in [
            "",
            "Retry-After: soon\r\n",
            "Retry-After: Wed, 21 Oct 2026 07:28:00 GMT\r\n",
        ] {
            let (result, tokens, states, _lock, _counter, _url, server_handle) =
                refresh_against("429 Too Many Requests", headers, b"{}").await;
            result.expect_err("transient");
            assert!(tokens.current().await.is_some(), "token kept ({headers:?})");
            never_reauth(&states);
            let Some(AuthState::AuthUnavailable { retry_at, .. }) = states.last().cloned() else {
                panic!("expected AuthUnavailable, got {states:?}");
            };
            let wait = (retry_at - Utc::now()).num_seconds();
            assert!((25..=30).contains(&wait), "default backoff, got {wait}s");
            server_handle.abort();
        }
    }

    /// A hostile or misconfigured `Retry-After` is capped (and 0 is floored).
    #[tokio::test]
    async fn retry_after_is_capped_and_floored() {
        let (_r, _t, states, _l, _c, _u, h) =
            refresh_against("429 Too Many Requests", "Retry-After: 999999\r\n", b"{}").await;
        let Some(AuthState::AuthUnavailable { retry_at, .. }) = states.last().cloned() else {
            panic!("expected AuthUnavailable");
        };
        let wait = (retry_at - Utc::now()).num_seconds();
        assert!((295..=300).contains(&wait), "capped at 5 min, got {wait}s");
        h.abort();

        assert_eq!(parse_retry_after("0"), Some(Duration::seconds(1)));
        assert_eq!(parse_retry_after(" 60 "), Some(Duration::seconds(60)));
        assert_eq!(parse_retry_after("-5"), Some(Duration::seconds(1)));
        assert_eq!(parse_retry_after("abc"), None);
    }

    /// 5xx and 408 are transient too: token kept, no re-auth state.
    #[tokio::test]
    async fn worker_5xx_and_408_keep_the_session() {
        for status_line in [
            "500 Internal Server Error",
            "502 Bad Gateway",
            "503 Service Unavailable",
            "408 Request Timeout",
        ] {
            let (result, tokens, states, lock, counter, _u, h) =
                refresh_against(status_line, "", b"{}").await;
            result.expect_err(status_line);
            assert!(
                tokens.current().await.is_some(),
                "{status_line}: token kept"
            );
            never_reauth(&states);
            assert!(matches!(
                states.last(),
                Some(AuthState::AuthUnavailable { .. })
            ));
            assert!(
                lock.lock().await.retry_at().is_some(),
                "{status_line}: gated"
            );
            assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 1);
            h.abort();
        }
    }

    /// A transport failure (nothing listening) is transient: token kept.
    #[tokio::test]
    async fn worker_network_failure_keeps_the_session() {
        // Bind then drop to get a port nothing listens on.
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::worker(format!("http://127.0.0.1:{port}"));
        let err = refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect_err("connection refused is a transient Err");
        assert!(format!("{err}").contains("transient"));
        assert!(tokens.current().await.is_some());
        assert!(matches!(*tx.borrow(), AuthState::AuthUnavailable { .. }));
    }

    /// A genuinely dead token (400 / 401 / 403 / 422) still clears the token and
    /// requires sign-in.
    #[tokio::test]
    async fn worker_dead_token_statuses_clear_and_require_sign_in() {
        for status_line in [
            "401 Unauthorized",
            "400 Bad Request",
            "403 Forbidden",
            "422 Unprocessable Entity",
        ] {
            let (result, tokens, states, _l, _c, _u, h) =
                refresh_against(status_line, "", b"{\"error\":\"invalid_grant\"}").await;
            assert_eq!(
                result.expect("graceful"),
                RefreshOutcome::ReauthRequired,
                "{status_line}"
            );
            assert!(tokens.current().await.is_none(), "{status_line}: cleared");
            assert!(
                states
                    .iter()
                    .any(|s| matches!(s, AuthState::ReauthRequired { .. })),
                "{status_line}: re-auth required"
            );
            h.abort();
        }
    }

    /// Statuses that say nothing about the credential (misrouted URL, proxy
    /// refusals) keep the session.
    #[tokio::test]
    async fn worker_non_credential_4xx_keep_the_session() {
        for status_line in [
            "404 Not Found",
            "405 Method Not Allowed",
            "413 Payload Too Large",
        ] {
            let (result, tokens, states, _l, _c, _u, h) =
                refresh_against(status_line, "", b"{}").await;
            result.expect_err(status_line);
            assert!(
                tokens.current().await.is_some(),
                "{status_line}: token kept"
            );
            never_reauth(&states);
            h.abort();
        }
    }

    #[test]
    fn status_table_and_categories() {
        use reqwest::StatusCode as S;
        for s in [400u16, 401, 403, 422] {
            assert_eq!(
                classify_status(S::from_u16(s).unwrap()),
                StatusVerdict::Reauth
            );
        }
        assert_eq!(
            classify_status(S::TOO_MANY_REQUESTS),
            StatusVerdict::Transient(SyncErrorCategory::RateLimit)
        );
        assert_eq!(
            classify_status(S::REQUEST_TIMEOUT),
            StatusVerdict::Transient(SyncErrorCategory::Timeout)
        );
        assert_eq!(
            classify_status(S::BAD_GATEWAY),
            StatusVerdict::Transient(SyncErrorCategory::CloudOutage)
        );
        assert_eq!(
            classify_status(S::NOT_FOUND),
            StatusVerdict::Transient(SyncErrorCategory::Network)
        );
    }

    /// The GoTrue (`--auto-signin`) backend shares the table: 429 keeps the
    /// token and honours Retry-After.
    #[tokio::test]
    async fn supabase_backend_429_keeps_token_and_honours_retry_after() {
        let (base_url, _counter, server_handle) = spawn_token_server_with_headers(
            "429 Too Many Requests",
            "Retry-After: 45\r\n",
            b"{\"msg\":\"rate limit\"}",
        )
        .await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::supabase(base_url, "anon-key");
        refresh_if_due(&tokens, &lock, &tx, &config)
            .await
            .expect_err("transient");
        assert!(tokens.current().await.is_some());
        let AuthState::AuthUnavailable { retry_at, .. } = tx.borrow().clone() else {
            panic!("expected AuthUnavailable, got {:?}", *tx.borrow());
        };
        let wait = (retry_at - Utc::now()).num_seconds();
        assert!((40..=45).contains(&wait), "got {wait}s");
        server_handle.abort();
    }
}
