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
//! Caller passes the `state_tx`; the service's channel keeps the latest
//! transition. No RPC streams it: `WatchSyncStatus` carries the session's
//! own `SyncStatusEvent`s.

use anyhow::{anyhow, Result};
use chrono::{Duration, Utc};
use serde::Deserialize;
use std::sync::Arc;
use tokio::sync::{watch, Mutex};
use tracing::{debug, info, warn};

use crate::auth::state::{AuthState, ReauthReason};
use crate::auth::token::{TokenEntry, TokenStore};
use nodespace_sync::auth::refresh::REFRESH_MARGIN;
use nodespace_sync::error::SyncErrorCategory;

/// Called with the rotated refresh token BEFORE it is published to the in-memory
/// store, so a daemon that dies between the two resumes from the new token (the
/// old one is spent). It reports its own failure: a keychain that cannot be
/// written (a daemon without the login keychain) must not stop the session.
pub type PersistRefreshToken = Arc<dyn Fn(&str) + Send + Sync>;

/// Removes the persisted refresh token. Used only to undo a write that landed
/// after the session it belonged to was ended (see [`reconcile_persisted`]).
pub type ForgetRefreshToken = Arc<dyn Fn() + Send + Sync>;

/// Longest a refresh waits for the keychain write before publishing anyway.
const PERSIST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// How a refresh grant is redeemed: directly at Supabase Auth
/// (`POST {supabase_url}/auth/v1/token?grant_type=refresh_token`, `apikey` = the
/// anon key the daemon already holds). The refresh leg has no Worker-only logic,
/// so the Worker is not on this path and an outage there cannot end a session.
///
/// Defaults: proactive threshold at [`REFRESH_MARGIN`] (3 minutes) before
/// expiry, request timeout 15s.
#[derive(Clone)]
pub struct RefreshConfig {
    pub supabase_url: String,
    pub anon_key: String,
    pub proactive_threshold: Duration,
    pub request_timeout: std::time::Duration,
    /// Saves the rotated refresh token ahead of the in-memory store, when set.
    pub persist: Option<PersistRefreshToken>,
    /// Deletes the persisted token when a write turned out to belong to an ended
    /// session; see [`reconcile_persisted`].
    pub forget: Option<ForgetRefreshToken>,
    /// How long the refresh waits for `persist` (which runs on a blocking thread)
    /// before it publishes the new token regardless. A keychain that hangs then
    /// delays refreshers by this much instead of stalling them for good.
    pub persist_timeout: std::time::Duration,
}

// Hand-written so the anon key and the persist closure never reach a log line.
impl std::fmt::Debug for RefreshConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshConfig")
            .field("supabase_url", &self.supabase_url)
            .field("proactive_threshold", &self.proactive_threshold)
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl RefreshConfig {
    pub fn new(supabase_url: impl Into<String>, anon_key: impl Into<String>) -> Self {
        Self {
            supabase_url: supabase_url.into(),
            anon_key: anon_key.into(),
            proactive_threshold: proactive_threshold(),
            request_timeout: std::time::Duration::from_secs(15),
            persist: None,
            forget: None,
            persist_timeout: PERSIST_TIMEOUT,
        }
    }

    /// Delete the persisted token through `forget` when a write is found to
    /// belong to a session that has since ended.
    pub fn with_forget(mut self, forget: ForgetRefreshToken) -> Self {
        self.forget = Some(forget);
        self
    }

    /// Persist each rotated refresh token through `persist` before publishing it.
    pub fn with_persist(mut self, persist: PersistRefreshToken) -> Self {
        self.persist = Some(persist);
        self
    }
}

/// The proactive threshold as a chrono duration: the library's single
/// [`REFRESH_MARGIN`], so the daemon and the library loop can never disagree.
pub fn proactive_threshold() -> Duration {
    Duration::seconds(REFRESH_MARGIN.as_secs() as i64)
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
    /// re-auth (refresh token missing, Supabase Auth rejected the grant, etc.).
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
    /// Transient failures in a row since the last success or rejection; picks
    /// the step of the backoff ladder ([`transient_backoff`]).
    consecutive_failures: u32,
}

impl RefreshGate {
    /// When the next refresh attempt is allowed, if a transient failure
    /// (throttle, outage, transport error) is being waited out. The in-session
    /// refresh loop sleeps until this instant so a `Retry-After` is honoured.
    pub fn retry_at(&self) -> Option<chrono::DateTime<Utc>> {
        self.next_retry_at
    }
}

/// First wait after a transient refresh failure that names no delay; doubles
/// per consecutive failure up to [`MAX_TRANSIENT_BACKOFF`].
const MIN_TRANSIENT_BACKOFF: Duration = Duration::seconds(2);
/// Longest unprompted wait between refresh attempts.
const MAX_TRANSIENT_BACKOFF: Duration = Duration::seconds(60);

/// The wait after the `failures`-th consecutive transient failure (1-based):
/// 2s, 4s, 8s, 16s, 32s, then 60s.
fn transient_backoff(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(16);
    (MIN_TRANSIENT_BACKOFF * 2_i32.pow(doublings)).min(MAX_TRANSIENT_BACKOFF)
}
/// Smallest wait honoured from a `Retry-After` (a `0` must not become a spin).
const MIN_RETRY_AFTER: Duration = Duration::seconds(1);
/// Largest wait honoured from a `Retry-After`. The Worker's window is 60s; a
/// larger value is a misconfigured or hostile intermediary, and the access
/// token (about an hour) outlives a few minutes of waiting, so cap it.
const MAX_RETRY_AFTER: Duration = Duration::minutes(5);

/// Longest `expires_in` accepted from the identity provider (one year). A larger value
/// is a broken or hostile response, and chrono panics building a lifetime from one.
pub(crate) const MAX_EXPIRES_IN_SECS: i64 = 365 * 24 * 3600;

/// The lifetime, in seconds, to record for a freshly signed-in token: the reported
/// `expires_in` (one hour when absent), at least a minute and at most
/// [`MAX_EXPIRES_IN_SECS`].
pub(crate) fn sign_in_lifetime_secs(expires_in: Option<i64>) -> i64 {
    expires_in.unwrap_or(3600).clamp(60, MAX_EXPIRES_IN_SECS)
}

/// Parse a `Retry-After` header value. Only the delta-seconds form is
/// understood (what the Worker sends); an HTTP-date or garbage yields `None`
/// so the caller falls back to its default backoff. Clamped to
/// `[MIN_RETRY_AFTER, MAX_RETRY_AFTER]`.
fn parse_retry_after(raw: &str) -> Option<Duration> {
    let secs: i64 = raw.trim().parse().ok()?;
    // Clamp the integer before building the Duration: chrono panics on seconds
    // beyond its representable range, so a huge value must never reach it.
    let clamped = secs.clamp(MIN_RETRY_AFTER.num_seconds(), MAX_RETRY_AFTER.num_seconds());
    Some(Duration::seconds(clamped))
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

/// Refresh now, whether or not the wall clock says the token is due: the cloud
/// refused it as expired, so the clock was wrong (skew) or the token was spent.
/// Same lock, debounce and rotation handling as [`refresh_if_due`].
pub async fn refresh_now(
    tokens: &TokenStore,
    refresh_lock: &Arc<Mutex<RefreshGate>>,
    state_tx: &watch::Sender<AuthState>,
    config: &RefreshConfig,
) -> Result<RefreshOutcome> {
    let Some(entry) = tokens.current().await else {
        debug!("refresh_now: no token — treating as ReauthRequired");
        let _ = state_tx.send(AuthState::ReauthRequired {
            reason: ReauthReason::NeverAuthenticated,
        });
        return Ok(RefreshOutcome::ReauthRequired);
    };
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
    // flapping endpoint burns one round-trip per `TriggerSync` (subject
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
    //
    // Whatever survives the check, the grant redeemed below is the STORE's own
    // refresh token, never the stale snapshot this caller started with: a token
    // another caller already rotated is spent, and the compare-and-set that
    // publishes the result keys on the token that was redeemed.
    let initial = match tokens.current().await {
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
        Some(current) => current,
    };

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

    let outcome = exchange_refresh_token(config, refresh_token).await;

    match outcome {
        Ok(mut new_entry) => {
            // A 200 that omits the refresh token must not strand the session on
            // the next refresh: keep the one just redeemed.
            if new_entry.refresh_token.is_none() {
                new_entry.refresh_token = Some(refresh_token.clone());
            }
            info!(
                expires_at = %new_entry.expires_at,
                "refresh: succeeded"
            );
            // The round-trip above ran without the token lock held. A sign-out
            // (store emptied) or a fresh sign-in (another refresh token) may have
            // landed meanwhile; either must stand, so the redeemed token must still
            // be the one in the store before anything is written or published.
            if !tokens.holds_refresh_token(refresh_token).await {
                return Ok(superseded(tokens, state_tx).await);
            }
            // The old refresh token is spent the moment Supabase rotated it, so
            // the new one reaches durable storage before anything else can hold
            // it: a daemon that dies after this line resumes from the new token.
            // The write runs on a blocking thread and is waited for only up to
            // `persist_timeout`, so a hung keychain cannot stall every refresher
            // behind this lock. It stays under the lock on purpose: releasing
            // first would let the next refresher redeem the spent token.
            if let Some(rt) = new_entry.refresh_token.as_deref() {
                persist_bounded(config, tokens, rt).await;
            }
            // Publish only if the redeemed token is still current (atomically): a
            // sign-out or sign-in during the write wins, and the write is undone.
            if !tokens.set_if_refresh_token(refresh_token, new_entry).await {
                spawn_reconcile(config, tokens);
                return Ok(superseded(tokens, state_tx).await);
            }
            let _ = state_tx.send(AuthState::Authenticated);
            // Successful round-trip — clear any prior transient gate.
            guard.next_retry_at = None;
            guard.consecutive_failures = 0;
            Ok(RefreshOutcome::Refreshed)
        }
        Err(RefreshError::Reauth(reason)) => {
            warn!(reason = %reason, "refresh: Supabase Auth rejected the grant — ReauthRequired");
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
            guard.consecutive_failures = 0;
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
            // attempts via the gate so a flapping or throttling endpoint doesn't
            // get a round-trip per call. A `Retry-After` sets the wait; otherwise
            // the 2s..60s ladder applies.
            guard.consecutive_failures = guard.consecutive_failures.saturating_add(1);
            let retry_at = Utc::now()
                + retry_after.unwrap_or_else(|| transient_backoff(guard.consecutive_failures));
            guard.next_retry_at = Some(retry_at);
            let _ = state_tx.send(AuthState::AuthUnavailable {
                reason: format!("token refresh transient failure ({category:?}): {error}"),
                retry_at,
            });
            Err(anyhow!("refresh transient failure: {error}"))
        }
    }
}

/// The refresh redeemed a token that is no longer the store's: a sign-out or a
/// fresh sign-in ended or replaced that session while the grant was in flight.
/// The rotated token is dropped (it belongs to a session the person left), the
/// store is left as found, and the state reflects what is there now.
async fn superseded(tokens: &TokenStore, state_tx: &watch::Sender<AuthState>) -> RefreshOutcome {
    if tokens.current().await.is_some() {
        warn!("refresh: a newer sign-in replaced this session during the round-trip — dropping the rotated token");
        let _ = state_tx.send(AuthState::Authenticated);
        RefreshOutcome::Refreshed
    } else {
        warn!("refresh: the session was signed out during the round-trip — dropping the rotated token");
        let _ = state_tx.send(AuthState::ReauthRequired {
            reason: ReauthReason::NeverAuthenticated,
        });
        // Not a dead token: the person signed out, so callers must not announce an
        // expired session or drop anything.
        RefreshOutcome::Skipped
    }
}

/// Run `config.persist` for `refresh_token` on a blocking thread and wait for it
/// at most `config.persist_timeout`. On timeout the write is left running and a
/// detached task reconciles the keychain with the store once it finishes.
async fn persist_bounded(config: &RefreshConfig, tokens: &TokenStore, refresh_token: &str) {
    let Some(persist) = config.persist.clone() else {
        return;
    };
    let owned = refresh_token.to_owned();
    let mut write = tokio::task::spawn_blocking(move || persist(&owned));
    if tokio::time::timeout(config.persist_timeout, &mut write)
        .await
        .is_err()
    {
        warn!(
            timeout_secs = config.persist_timeout.as_secs_f32(),
            "refresh: the keychain write did not finish in time — publishing the new token anyway"
        );
        let (config, tokens) = (config.clone(), tokens.clone());
        tokio::spawn(async move {
            let _ = write.await;
            reconcile_persisted(&config, &tokens).await;
        });
    }
}

fn spawn_reconcile(config: &RefreshConfig, tokens: &TokenStore) {
    let (config, tokens) = (config.clone(), tokens.clone());
    tokio::spawn(async move { reconcile_persisted(&config, &tokens).await });
}

/// Make the persisted token match the store: the store's refresh token if it has
/// one, no item if it is empty. Undoes a keychain write that raced a sign-out
/// (which must leave nothing behind) or a fresh sign-in (whose own token must be
/// the one stored). Runs detached so it never holds the refresh lock.
async fn reconcile_persisted(config: &RefreshConfig, tokens: &TokenStore) {
    // Act on what the store holds, then look again: a sign-out, sign-in or
    // rotation that landed during the (possibly slow) keychain call changes what
    // the item should be, so repeat until the store is stable around the call.
    for _ in 0..5 {
        let want = tokens.current().await.and_then(|e| e.refresh_token);
        match want.clone() {
            Some(rt) => {
                if let Some(persist) = config.persist.clone() {
                    let _ = tokio::task::spawn_blocking(move || persist(&rt)).await;
                }
            }
            None => {
                if let Some(forget) = config.forget.clone() {
                    let _ = tokio::task::spawn_blocking(move || forget()).await;
                }
            }
        }
        if tokens.current().await.and_then(|e| e.refresh_token) == want {
            return;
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
    /// A `401` that does not name the grant: the request itself was refused (a
    /// wrong or rotated anon key, a mis-pointed gateway). The session and its
    /// keychain item are kept; the failure is reported as a misconfiguration and
    /// retried with backoff.
    Misconfigured,
}

/// The refresh-error taxonomy for a non-success status. Only statuses that
/// say "this credential is bad" end the session; anything that says "slow
/// down" or "try later", and anything that is not about the credential, keeps
/// it.
///
/// - `400`: invalid or revoked grant (GoTrue answers `400 invalid_grant`). Reauth.
/// - `401`: ambiguous. GoTrue answers it for a dead grant, but the API gateway in
///   front of it answers `401` for a wrong or rotated anon key, which says nothing
///   about the person's session. Reauth only when the body names the grant
///   ([`body_names_dead_grant`]); otherwise [`StatusVerdict::Misconfigured`].
/// - `403`: the account is refused (banned or removed). Reauth.
/// - `422`: GoTrue's "this request cannot be processed" for a bad token. Reauth.
/// - `429`: throttled (Supabase Auth limits refreshes per address, so people
///   behind one address hit it with a valid token). Transient (`RateLimit`).
/// - `408`: request timeout. Transient (`Timeout`).
/// - `5xx`: outage. Transient (`CloudOutage`).
/// - every other status (404/405 from a mis-pointed URL, 3xx, 413, ...): says
///   nothing about the token, so keeping the session and retrying with backoff
///   is the safe side; signing someone out over a deployment or proxy fault is
///   not recoverable by them. Transient (`Network`).
fn classify_status(status: reqwest::StatusCode, body: &str) -> StatusVerdict {
    match status.as_u16() {
        401 if body_names_dead_grant(body) => StatusVerdict::Reauth,
        401 => StatusVerdict::Misconfigured,
        400 | 403 | 422 => StatusVerdict::Reauth,
        429 => StatusVerdict::Transient(SyncErrorCategory::RateLimit),
        408 => StatusVerdict::Transient(SyncErrorCategory::Timeout),
        500..=599 => StatusVerdict::Transient(SyncErrorCategory::CloudOutage),
        _ => StatusVerdict::Transient(SyncErrorCategory::Network),
    }
}

/// `true` when a Supabase Auth error body says the refresh grant (or the session
/// behind it) is dead: `invalid_grant`, `refresh_token_not_found`,
/// `refresh_token_already_used`, `session_not_found`, `session_expired`, or
/// GoTrue's "Invalid Refresh Token: ..." message. Read from the JSON error
/// fields only (`error`, `error_code`, `code`, `error_description`, `msg`,
/// `message`); the gateway's "Invalid API key" and a non-JSON body never match.
fn body_names_dead_grant(body: &str) -> bool {
    let Ok(serde_json::Value::Object(fields)) = serde_json::from_str::<serde_json::Value>(body)
    else {
        return false;
    };
    ["error", "error_code", "code"]
        .iter()
        .filter_map(|k| fields.get(*k)?.as_str())
        .any(|code| {
            let code = code.to_ascii_lowercase();
            code == "invalid_grant"
                || code.starts_with("refresh_token_")
                || code == "session_not_found"
                || code == "session_expired"
        })
        || ["error_description", "msg", "message"]
            .iter()
            .filter_map(|k| fields.get(*k)?.as_str())
            .any(|text| text.to_ascii_lowercase().contains("invalid refresh token"))
}

/// Turn a non-success status (plus optional raw `Retry-After` and body) into a
/// [`RefreshError`] per [`classify_status`].
fn error_for_status(
    status: reqwest::StatusCode,
    retry_after: Option<&str>,
    body: &str,
) -> RefreshError {
    match classify_status(status, body) {
        StatusVerdict::Reauth => RefreshError::Reauth(format!("{status}: {body}")),
        StatusVerdict::Misconfigured => RefreshError::Transient {
            error: anyhow!(
                "token endpoint returned {status} without naming the refresh grant ({}); \
                 the session is kept. Check the Supabase anon key and URL this daemon was \
                 configured with",
                body.chars().take(200).collect::<String>()
            ),
            category: SyncErrorCategory::Auth,
            retry_after: retry_after.and_then(parse_retry_after),
        },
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

/// Redeem the rotating refresh token at Supabase Auth for a fresh [`TokenEntry`].
/// Everything around it — threshold, serialization, escalation, rotation,
/// persistence — is in [`do_refresh`].
async fn exchange_refresh_token(
    config: &RefreshConfig,
    refresh_token: &str,
) -> std::result::Result<TokenEntry, RefreshError> {
    let url = format!(
        "{}/auth/v1/token?grant_type=refresh_token",
        config.supabase_url.trim_end_matches('/')
    );
    let client = reqwest::Client::builder()
        .timeout(config.request_timeout)
        .build()
        .map_err(|e| RefreshError::transport(anyhow!(e)))?;
    let resp = client
        .post(&url)
        .header("apikey", &config.anon_key)
        .json(&serde_json::json!({ "refresh_token": refresh_token }))
        .send()
        .await
        .map_err(|e| {
            RefreshError::transport(anyhow!(e).context("POST /auth/v1/token (refresh)"))
        })?;

    let status = resp.status();
    if !status.is_success() {
        // Only a status that names the credential ends the session; a throttle
        // or an outage does not. See `classify_status`.
        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let body = resp.text().await.unwrap_or_default();
        return Err(error_for_status(status, retry_after.as_deref(), &body));
    }

    let parsed: RefreshResponse = resp.json().await.map_err(|e| {
        RefreshError::transport(anyhow!(e).context("decode /auth/v1/token response"))
    })?;

    // Reject expires_in shorter than the proactive threshold. With
    // a tiny lifetime (say 30s) and a 180s threshold, every
    // subsequent `refresh_if_due` would see the new token already
    // "due" and trigger another round-trip → refresh storm. Surface
    // this as a Reauth so the user signs in fresh; the upstream
    // misconfiguration (a project returning sub-threshold lifetimes) gets
    // visible in logs rather than burning auth requests.
    token_entry_from_response(parsed, config.proactive_threshold)
}

fn token_entry_from_response(
    parsed: RefreshResponse,
    proactive_threshold: Duration,
) -> std::result::Result<TokenEntry, RefreshError> {
    let threshold_secs = proactive_threshold.num_seconds().max(0);
    // Conservative default if the response omits expires_in entirely —
    // assume 1 hour. The threshold check below catches the
    // misconfigured-IdP case where this default itself is too short.
    let raw_expires_in = parsed.expires_in.unwrap_or(3600);
    if raw_expires_in <= threshold_secs {
        return Err(RefreshError::Reauth(format!(
            "expires_in {raw_expires_in}s is at or below proactive_threshold {threshold_secs}s — \
             would refresh-storm; treating as ReauthRequired"
        )));
    }
    if raw_expires_in > MAX_EXPIRES_IN_SECS {
        return Err(RefreshError::Reauth(format!(
            "expires_in {raw_expires_in}s is beyond {MAX_EXPIRES_IN_SECS}s — treating as ReauthRequired"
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

        let config = RefreshConfig::new("http://example.invalid", "anon-key");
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
        let config = RefreshConfig::new("http://example.invalid", "anon-key");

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

        let config = RefreshConfig::new("http://example.invalid", "anon-key");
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
        let config = RefreshConfig::new("http://example.invalid", "anon-key");
        assert_eq!(config.proactive_threshold, Duration::minutes(3));
        assert_eq!(config.proactive_threshold, proactive_threshold());
        assert_eq!(config.request_timeout, std::time::Duration::from_secs(15));
    }

    #[tokio::test]
    async fn debounce_short_circuits_after_transient() {
        // Seed the gate with a future retry_at — simulates a prior
        // transient failure. The next refresh attempt should bail
        // out without touching the network.
        let lock = Arc::new(Mutex::new(RefreshGate {
            next_retry_at: Some(Utc::now() + Duration::seconds(30)),
            consecutive_failures: 1,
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
        let config = RefreshConfig::new("http://example.invalid", "anon-key");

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
    fn lifetime_floor_is_exactly_the_refresh_margin() {
        let t = proactive_threshold();
        let margin = REFRESH_MARGIN.as_secs() as i64;
        let resp = |n| RefreshResponse {
            access_token: "j".into(),
            refresh_token: Some("r".into()),
            expires_in: Some(n),
        };
        // At the margin: refused. One second above: accepted. The e2e rig's 240 s
        // tokens are accepted.
        assert!(matches!(
            token_entry_from_response(resp(margin), t),
            Err(RefreshError::Reauth(_))
        ));
        assert!(token_entry_from_response(resp(margin + 1), t).is_ok());
        assert!(token_entry_from_response(resp(240), t).is_ok());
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
        spawn_capturing_server(status_line, extra_headers, body, None).await
    }

    /// The raw text (request head and body) of every request a capturing server saw.
    type Captured = std::sync::Arc<std::sync::Mutex<Vec<String>>>;

    /// As [`spawn_token_server_with_headers`], also recording each request's raw
    /// text into `captured` when given.
    async fn spawn_capturing_server(
        status_line: &'static str,
        extra_headers: &'static str,
        body: &'static [u8],
        captured: Option<Captured>,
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
                let captured = captured.clone();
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

                    if let Some(c) = &captured {
                        c.lock()
                            .unwrap()
                            .push(String::from_utf8_lossy(&buf).into_owned());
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
        let (base_url, counter, server_handle) = spawn_fake_token_server().await;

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
        let config = RefreshConfig::new(base_url, "anon-key");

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
        let (base_url, counter, server_handle) = spawn_fake_token_server().await;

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
        let config = RefreshConfig::new(base_url, "anon-key");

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
        let (base_url, counter, server_handle) = spawn_fake_token_server().await;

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
        let config = RefreshConfig::new(base_url, "anon-key");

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
        let (base_url, _counter, server_handle) = spawn_fake_token_server().await;

        // A prior boot persisted `rt-old`; the live store carries it too,
        // inside the proactive window so the refresh round-trip fires.
        let keychain = InMemoryStore::default();
        session::save(&keychain, "u1", "rt-old").expect("seed prior session");

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt-old".into(),
                refresh_token: Some("rt-old".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::new(base_url.clone(), "anon-key");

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
        session::save(&keychain, "u1", &latest).expect("persist rotated session");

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
        let (base_url, _counter, server_handle) = spawn_revoking_token_server().await;

        // A resumed session: a persisted (now-dead) token + the live store
        // seeded from it, due for refresh.
        let keychain = InMemoryStore::default();
        session::save(&keychain, "u1", "rt-dead").expect("seed persisted session");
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
        let config = RefreshConfig::new(base_url, "anon-key");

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

        let (base_url, counter, server_handle) = spawn_revoking_token_server().await;

        let tokens = TokenStore::new();
        tokens
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt-dead".into()),
                expires_at: Utc::now() + Duration::seconds(60),
            })
            .await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::new(base_url, "anon-key");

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
        let (base_url, counter, server_handle) =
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
        let config = RefreshConfig::new(base_url.clone(), "anon-key");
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
            base_url,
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
        let (result, tokens, states, lock, counter, base_url, server_handle) = refresh_against(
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
        let config = RefreshConfig::new(base_url, "anon-key");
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
    /// fall back to the first step of the 2s backoff ladder.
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
            assert!(
                (0..=2).contains(&wait),
                "first backoff step is 2s, got {wait}s"
            );
            server_handle.abort();
        }
    }

    #[test]
    fn backoff_ladder_is_two_seconds_doubling_to_sixty() {
        let secs: Vec<i64> = (1..=8)
            .map(|n| transient_backoff(n).num_seconds())
            .collect();
        assert_eq!(secs, [2, 4, 8, 16, 32, 60, 60, 60]);
        // Never overflows however long the outage lasts.
        assert_eq!(transient_backoff(u32::MAX), Duration::seconds(60));
    }

    /// Consecutive transient failures walk the ladder (2s, 4s, 8s) and one success
    /// resets it to the start.
    #[tokio::test]
    async fn consecutive_failures_back_off_and_a_success_resets_the_ladder() {
        let (url, _counter, server) = spawn_token_server("503 Service Unavailable", b"{}").await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::new(url, "anon-key");

        for expected in [2i64, 4, 8] {
            lock.lock().await.next_retry_at = None; // the wait was served
            refresh_if_due(&tokens, &lock, &tx, &config)
                .await
                .expect_err("transient");
            let wait = (lock.lock().await.retry_at().unwrap() - Utc::now()).num_seconds();
            assert!(
                (expected - 1..=expected).contains(&wait),
                "expected ~{expected}s, got {wait}s"
            );
        }
        server.abort();

        let (ok_url, _c, ok_server) = spawn_fake_token_server().await;
        let config = RefreshConfig::new(ok_url, "anon-key");
        lock.lock().await.next_retry_at = None;
        refresh_if_due(&tokens, &lock, &tx, &config).await.unwrap();
        assert_eq!(lock.lock().await.consecutive_failures, 0);
        ok_server.abort();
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

    #[test]
    fn an_out_of_range_retry_after_is_capped_not_a_panic() {
        for raw in ["9223372036854776", "9223372036854775807"] {
            assert_eq!(parse_retry_after(raw), Some(MAX_RETRY_AFTER), "{raw}");
        }
        assert_eq!(
            parse_retry_after("-9223372036854775808"),
            Some(MIN_RETRY_AFTER)
        );
    }

    #[test]
    fn the_sign_in_lifetime_is_bounded_so_chrono_cannot_panic() {
        assert_eq!(sign_in_lifetime_secs(None), 3600);
        assert_eq!(sign_in_lifetime_secs(Some(5)), 60);
        for secs in [i64::MAX, 9_223_372_036_854_776] {
            let lifetime = sign_in_lifetime_secs(Some(secs));
            assert_eq!(lifetime, MAX_EXPIRES_IN_SECS);
            // Building the expiry from it must not panic.
            let _ = Utc::now() + Duration::seconds(lifetime);
        }
    }

    #[test]
    fn an_out_of_range_expires_in_is_refused_not_a_panic() {
        for secs in [i64::MAX, 9_223_372_036_854_776, MAX_EXPIRES_IN_SECS + 1] {
            let parsed = RefreshResponse {
                access_token: "a".into(),
                refresh_token: Some("r".into()),
                expires_in: Some(secs),
            };
            let got = token_entry_from_response(parsed, Duration::minutes(3));
            assert!(matches!(got, Err(RefreshError::Reauth(_))), "{secs}");
        }
        let parsed = RefreshResponse {
            access_token: "a".into(),
            refresh_token: Some("r".into()),
            expires_in: Some(MAX_EXPIRES_IN_SECS),
        };
        assert!(token_entry_from_response(parsed, Duration::minutes(3)).is_ok());
    }

    /// 5xx and 408 are transient too: token kept, no re-auth state.
    #[tokio::test]
    async fn supabase_5xx_and_408_keep_the_session() {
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
    async fn supabase_network_failure_keeps_the_session() {
        // Bind then drop to get a port nothing listens on.
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let config = RefreshConfig::new(format!("http://127.0.0.1:{port}"), "anon-key");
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
    async fn supabase_dead_token_statuses_clear_and_require_sign_in() {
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
    async fn supabase_non_credential_4xx_keep_the_session() {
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

    /// A 401 is the API gateway's answer to a wrong or rotated anon key as well
    /// as GoTrue's answer to a dead grant. Only a body that names the grant ends
    /// the session; every other 401 is a misconfiguration: the token and the
    /// session stay, the state is AuthUnavailable with a message that says what
    /// to check, and the next attempt is backed off.
    #[tokio::test]
    async fn a_401_that_does_not_name_the_grant_keeps_the_session() {
        for body in [
            &br#"{"message":"Invalid API key","hint":"Double check your Supabase `anon` or `service_role` API key."}"#[..],
            br#"{"message":"No API key found in request"}"#,
            br#"{"code":401,"error_code":"bad_jwt","msg":"invalid JWT"}"#,
            b"{}",
            b"",
            b"<html>Unauthorized</html>",
        ] {
            let body: &'static [u8] = Box::leak(body.to_vec().into_boxed_slice());
            let (result, tokens, states, lock, counter, _u, h) =
                refresh_against("401 Unauthorized", "", body).await;
            let err = result.expect_err("a misconfigured 401 is not a re-auth");
            assert!(
                format!("{err}").contains("anon key"),
                "the error must say what to check: {err}"
            );
            assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(tokens.current().await.is_some(), "token kept");
            never_reauth(&states);
            assert!(
                matches!(states.last(), Some(AuthState::AuthUnavailable { reason, .. })
                    if reason.contains("anon key")),
                "{states:?}"
            );
            assert!(lock.lock().await.retry_at().is_some(), "backed off");
            h.abort();
        }
    }

    /// The bodies Supabase Auth uses for a dead grant, on a 401, still end the
    /// session.
    #[tokio::test]
    async fn a_401_naming_the_grant_requires_sign_in() {
        for body in [
            &br#"{"error":"invalid_grant","error_description":"Invalid Refresh Token: Already Used"}"#[..],
            br#"{"code":400,"error_code":"refresh_token_not_found","msg":"Invalid Refresh Token: Refresh Token Not Found"}"#,
            br#"{"error_code":"refresh_token_already_used","msg":"Invalid Refresh Token: Already Used"}"#,
            br#"{"error_code":"session_not_found","msg":"Session from session_id claim in JWT does not exist"}"#,
            br#"{"error_code":"session_expired","msg":"Session expired"}"#,
        ] {
            let body: &'static [u8] = Box::leak(body.to_vec().into_boxed_slice());
            let (result, tokens, states, _l, _c, _u, h) =
                refresh_against("401 Unauthorized", "", body).await;
            assert_eq!(
                result.expect("graceful"),
                RefreshOutcome::ReauthRequired,
                "{}",
                String::from_utf8_lossy(body)
            );
            assert!(tokens.current().await.is_none(), "cleared");
            assert!(states
                .iter()
                .any(|s| matches!(s, AuthState::ReauthRequired { .. })));
            h.abort();
        }
    }

    #[test]
    fn status_table_and_categories() {
        use reqwest::StatusCode as S;
        for s in [400u16, 403, 422] {
            assert_eq!(
                classify_status(S::from_u16(s).unwrap(), "{}"),
                StatusVerdict::Reauth
            );
        }
        assert_eq!(
            classify_status(S::UNAUTHORIZED, r#"{"error":"invalid_grant"}"#),
            StatusVerdict::Reauth
        );
        assert_eq!(
            classify_status(S::UNAUTHORIZED, r#"{"message":"Invalid API key"}"#),
            StatusVerdict::Misconfigured
        );
        assert_eq!(
            classify_status(S::TOO_MANY_REQUESTS, ""),
            StatusVerdict::Transient(SyncErrorCategory::RateLimit)
        );
        assert_eq!(
            classify_status(S::REQUEST_TIMEOUT, ""),
            StatusVerdict::Transient(SyncErrorCategory::Timeout)
        );
        assert_eq!(
            classify_status(S::BAD_GATEWAY, ""),
            StatusVerdict::Transient(SyncErrorCategory::CloudOutage)
        );
        assert_eq!(
            classify_status(S::NOT_FOUND, ""),
            StatusVerdict::Transient(SyncErrorCategory::Network)
        );
    }

    /// The request is Supabase Auth's refresh grant: the `/auth/v1/token` path with
    /// `grant_type=refresh_token` in the query, the anon key as `apikey`, and the
    /// refresh token as the JSON body. Nothing is sent to a Worker route.
    #[tokio::test]
    async fn refresh_request_is_the_supabase_auth_grant() {
        let captured: Captured = Default::default();
        let (url, _counter, server) = spawn_capturing_server(
            "200 OK",
            "",
            b"{\"access_token\":\"a\",\"refresh_token\":\"b\",\"expires_in\":3600}",
            Some(captured.clone()),
        )
        .await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        // A trailing slash on the configured URL must not double up.
        let config = RefreshConfig::new(format!("{url}/"), "the-anon-key");
        refresh_if_due(&tokens, &lock, &tx, &config).await.unwrap();

        let reqs = captured.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1);
        let req = &reqs[0];
        assert!(
            req.starts_with("POST /auth/v1/token?grant_type=refresh_token HTTP/1.1"),
            "request line: {req}"
        );
        assert!(
            req.to_ascii_lowercase()
                .contains("\r\napikey: the-anon-key\r\n"),
            "apikey header: {req}"
        );
        assert!(req.ends_with(r#"{"refresh_token":"rt"}"#), "body: {req}");
        server.abort();
    }

    fn recording_persist() -> (PersistRefreshToken, Arc<std::sync::Mutex<Vec<String>>>) {
        let saved: Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let sink = saved.clone();
        (
            Arc::new(move |rt: &str| sink.lock().unwrap().push(rt.to_string())),
            saved,
        )
    }

    /// The rotated refresh token is handed to durable storage while the in-memory
    /// store still holds the old entry: storage first, then the store.
    #[tokio::test]
    async fn rotated_token_is_persisted_before_the_store_is_updated() {
        let (url, _counter, server) = spawn_fake_token_server().await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();

        let seen_in_store: Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let (probe_tokens, probe_seen) = (tokens.clone(), seen_in_store.clone());
        let persist: PersistRefreshToken = Arc::new(move |rt: &str| {
            let now = futures::executor::block_on(probe_tokens.current())
                .map(|e| e.access_token)
                .unwrap_or_default();
            probe_seen.lock().unwrap().push(format!("{rt}|store={now}"));
        });
        let config = RefreshConfig::new(url, "anon-key").with_persist(persist);

        refresh_if_due(&tokens, &lock, &tx, &config).await.unwrap();

        assert_eq!(
            seen_in_store.lock().unwrap().as_slice(),
            ["refreshed-rt|store=jwt"],
            "persist must run while the store still holds the pre-refresh token"
        );
        assert_eq!(
            tokens.current().await.unwrap().access_token,
            "refreshed-jwt"
        );
        server.abort();
    }

    /// Nothing is written to storage unless a refresh actually succeeded: a
    /// throttle, an outage or a rejection leaves the stored token as it was.
    #[tokio::test]
    async fn failed_refreshes_never_touch_the_persisted_token() {
        for status_line in [
            "429 Too Many Requests",
            "503 Service Unavailable",
            "401 Unauthorized",
        ] {
            let (url, _counter, server) = spawn_token_server(status_line, b"{}").await;
            let tokens = TokenStore::new();
            tokens.set(due_token()).await;
            let (lock, tx, _rx) = channels();
            let (persist, saved) = recording_persist();
            let config = RefreshConfig::new(url, "anon-key").with_persist(persist);
            let _ = refresh_if_due(&tokens, &lock, &tx, &config).await;
            assert!(saved.lock().unwrap().is_empty(), "{status_line}: no write");
            server.abort();
        }
    }

    /// Success persists exactly the new token once.
    #[tokio::test]
    async fn a_successful_refresh_persists_the_new_token_once() {
        let (url, _counter, server) = spawn_fake_token_server().await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let (persist, saved) = recording_persist();
        let config = RefreshConfig::new(url, "anon-key").with_persist(persist);
        refresh_if_due(&tokens, &lock, &tx, &config).await.unwrap();
        assert_eq!(saved.lock().unwrap().as_slice(), ["refreshed-rt"]);
        server.abort();
    }

    /// A success reply without a refresh token keeps the redeemed one, so the
    /// next refresh does not find none and end the session.
    #[tokio::test]
    async fn a_reply_without_a_refresh_token_keeps_the_old_one() {
        let (url, _c, server) =
            spawn_token_server("200 OK", b"{\"access_token\":\"a2\",\"expires_in\":3600}").await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let (persist, saved) = recording_persist();
        let config = RefreshConfig::new(url, "anon-key").with_persist(persist);
        refresh_if_due(&tokens, &lock, &tx, &config).await.unwrap();
        let cur = tokens.current().await.unwrap();
        assert_eq!(cur.access_token, "a2");
        assert_eq!(cur.refresh_token.as_deref(), Some("rt"));
        assert_eq!(saved.lock().unwrap().as_slice(), ["rt"]);
        server.abort();
    }

    // ---- the unlocked window: sign-out / sign-in during the round-trip, and a
    // ---- hung keychain write ----

    /// A token server that holds each request until released: `arrived` is
    /// notified once a request has been fully read, and the reply (a 200 with
    /// `refreshed-jwt` / `refreshed-rt`) is sent after `release` is notified.
    async fn spawn_gated_token_server() -> (
        String,
        Arc<tokio::sync::Notify>,
        Arc<tokio::sync::Notify>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let (arrived, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let (a, r) = (arrived.clone(), release.clone());
        let handle = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut buf = Vec::new();
            let mut chunk = [0u8; 1024];
            // The request is a header block plus a short JSON body; read until the
            // body's closing brace has arrived.
            while !buf.ends_with(b"}") {
                match sock.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
            }
            a.notify_one();
            r.notified().await;
            let body = b"{\"access_token\":\"refreshed-jwt\",\"refresh_token\":\"refreshed-rt\",\"expires_in\":3600}";
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = sock.write_all(head.as_bytes()).await;
            let _ = sock.write_all(body).await;
            let _ = sock.shutdown().await;
        });
        (url, arrived, release, handle)
    }

    /// A sign-out that lands while the grant is in flight stands: the rotated
    /// token is neither published (no resurrected session) nor written to the
    /// keychain (nothing behind after logout).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sign_out_during_the_round_trip_is_not_overwritten_or_persisted() {
        let (url, arrived, release, server) = spawn_gated_token_server().await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, rx) = channels();
        let (persist, saved) = recording_persist();
        let config = RefreshConfig::new(url, "anon-key").with_persist(persist);

        let t = tokens.clone();
        let refresh = tokio::spawn(async move { refresh_if_due(&t, &lock, &tx, &config).await });
        arrived.notified().await;
        tokens.clear().await; // sign-out
        release.notify_one();

        assert_eq!(refresh.await.unwrap().unwrap(), RefreshOutcome::Skipped);
        assert!(tokens.current().await.is_none(), "no resurrected session");
        assert!(saved.lock().unwrap().is_empty(), "keychain not rewritten");
        assert!(matches!(*rx.borrow(), AuthState::ReauthRequired { .. }));
        server.abort();
    }

    /// A fresh sign-in that lands while the grant is in flight stands: the old
    /// lineage's rotated token neither replaces it nor reaches the keychain.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sign_in_during_the_round_trip_is_not_overwritten_or_persisted() {
        let (url, arrived, release, server) = spawn_gated_token_server().await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, rx) = channels();
        let (persist, saved) = recording_persist();
        let config = RefreshConfig::new(url, "anon-key").with_persist(persist);

        let t = tokens.clone();
        let refresh = tokio::spawn(async move { refresh_if_due(&t, &lock, &tx, &config).await });
        arrived.notified().await;
        tokens
            .set(TokenEntry {
                access_token: "new-jwt".into(),
                refresh_token: Some("new-rt".into()),
                expires_at: Utc::now() + Duration::minutes(30),
            })
            .await;
        release.notify_one();

        refresh.await.unwrap().unwrap();
        let cur = tokens.current().await.unwrap();
        assert_eq!(cur.access_token, "new-jwt");
        assert_eq!(cur.refresh_token.as_deref(), Some("new-rt"));
        assert!(
            saved.lock().unwrap().is_empty(),
            "old lineage not persisted"
        );
        assert_eq!(*rx.borrow(), AuthState::Authenticated);
        server.abort();
    }

    /// A sign-out that lands DURING the keychain write (after the pre-check, before
    /// the publish) must still leave no item: the write is undone once it lands.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sign_out_during_the_keychain_write_leaves_no_item() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let (url, arrived, release, server) = spawn_gated_token_server().await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();

        let keychain = Arc::new(InMemoryStore::default());
        let started = Arc::new(AtomicBool::new(false));
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let go_rx = std::sync::Mutex::new(go_rx);
        let (kc, st) = (keychain.clone(), started.clone());
        let persist: PersistRefreshToken = Arc::new(move |rt: &str| {
            st.store(true, Ordering::SeqCst);
            let _ = go_rx.lock().unwrap().recv(); // the keychain call, in flight
            session::save(&*kc, "u1", rt).unwrap();
        });
        let kc = keychain.clone();
        let forget: ForgetRefreshToken = Arc::new(move || session::clear(&*kc, "u1").unwrap());
        let config = RefreshConfig::new(url, "anon-key")
            .with_persist(persist)
            .with_forget(forget);

        let t = tokens.clone();
        let refresh = tokio::spawn(async move { refresh_if_due(&t, &lock, &tx, &config).await });
        arrived.notified().await;
        release.notify_one();
        while !started.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // Sign-out now: store emptied, keychain wiped (nothing there yet).
        tokens.clear().await;
        session::clear(&*keychain, "u1").unwrap();
        go_tx.send(()).unwrap(); // the rotated token lands in the keychain

        assert_eq!(refresh.await.unwrap().unwrap(), RefreshOutcome::Skipped);
        for _ in 0..200 {
            if session::load(&*keychain, "u1").is_none() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            session::load(&*keychain, "u1").is_none(),
            "the late write must be undone"
        );
        assert!(tokens.current().await.is_none());
        server.abort();
    }

    /// A keychain write that never returns delays the refresh by at most the
    /// timeout: the new token is published, and the refresh lock is free for the
    /// next refresher.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_keychain_write_does_not_stall_the_refresh_lock() {
        let (url, _counter, server) = spawn_fake_token_server().await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let go_rx = std::sync::Mutex::new(go_rx);
        let persist: PersistRefreshToken = Arc::new(move |_rt: &str| {
            let _ = go_rx.lock().unwrap().recv(); // hangs until released
        });
        let mut config = RefreshConfig::new(url, "anon-key").with_persist(persist);
        config.persist_timeout = std::time::Duration::from_millis(100);

        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            refresh_if_due(&tokens, &lock, &tx, &config),
        )
        .await
        .expect("a hung keychain must not hang the refresh")
        .unwrap();
        assert_eq!(outcome, RefreshOutcome::Refreshed);
        assert_eq!(
            tokens.current().await.unwrap().refresh_token.as_deref(),
            Some("refreshed-rt")
        );
        assert!(
            lock.try_lock().is_ok(),
            "the refresh lock is released while the write is still hung"
        );
        let _ = go_tx.send(());
        server.abort();
    }

    /// The abandoned (timed-out) keychain write may land after the person has
    /// signed out; once it lands it is undone, so logout never leaves a token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timed_out_keychain_write_landing_after_sign_out_is_undone() {
        let (url, _counter, server) = spawn_fake_token_server().await;
        let tokens = TokenStore::new();
        tokens.set(due_token()).await;
        let (lock, tx, _rx) = channels();
        let keychain = Arc::new(InMemoryStore::default());
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let go_rx = std::sync::Mutex::new(go_rx);
        let kc = keychain.clone();
        let persist: PersistRefreshToken = Arc::new(move |rt: &str| {
            let _ = go_rx.lock().unwrap().recv();
            session::save(&*kc, "u1", rt).unwrap();
        });
        let kc = keychain.clone();
        let forget: ForgetRefreshToken = Arc::new(move || session::clear(&*kc, "u1").unwrap());
        let mut config = RefreshConfig::new(url, "anon-key")
            .with_persist(persist)
            .with_forget(forget);
        config.persist_timeout = std::time::Duration::from_millis(100);

        refresh_if_due(&tokens, &lock, &tx, &config).await.unwrap();
        // Sign-out while the write is still hung, then the write lands.
        tokens.clear().await;
        session::clear(&*keychain, "u1").unwrap();
        go_tx.send(()).unwrap();
        for _ in 0..200 {
            if session::load(&*keychain, "u1").is_none() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Give a (wrongly) missing undo time to show itself.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(session::load(&*keychain, "u1").is_none());
        server.abort();
    }
}
