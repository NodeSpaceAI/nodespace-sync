//! Auth state machine.
//!
//! The orchestrator, the refresh and the sign-in/sign-out handlers emit
//! transitions on a `tokio::sync::watch` channel owned by the gRPC
//! service, which keeps the latest one. Nothing streams it to the
//! desktop: `WatchSyncStatus` reports the session's own
//! `SyncStatusEvent`s. The states:
//!
//! ```text
//! Authenticated              — JWT valid, no action needed
//! Refreshing                 — refresh round-trip in progress
//! ReauthRequired { reason }  — desktop must prompt user (re-run PKCE)
//! AuthUnavailable { reason } — backend down; retry later
//! ```
//!
//! Why a separate state-type instead of overloading
//! [`crate::pb::sync_status_event::State`]: the proto enum is a flat
//! list shared with the sync-status story; the auth substate carries
//! richer context (the specific reauth reason; the retry-at instant
//! for unavailability) than that flat enum holds.

use chrono::{DateTime, Utc};

/// Why the desktop needs to re-prompt. Surfaced so the UI can
/// pick the right copy ("session expired, please sign in again"
/// vs. "your account access has been revoked").
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReauthReason {
    /// Daemon booted; user has never signed in. Distinct from
    /// `TokenExpired` so first-launch UI copy can say "please sign
    /// in" instead of "your session expired."
    NeverAuthenticated,
    /// Refresh token absent or rejected; access token was valid at
    /// some point but is no longer. Surfaces "your session expired,
    /// please sign in again" in the UI. Additional variants
    /// (`SessionRevoked` for Stripe downgrade / admin action) get
    /// added when the Worker grows the surface to distinguish them
    /// in the `/token` rejection response.
    TokenExpired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthState {
    /// JWT present and not expired. Steady state.
    Authenticated,
    /// Refresh attempt in flight. Brief — the orchestrator transitions
    /// out within one network round-trip. Observers should not
    /// surface UI for this state; it exists so a concurrent caller
    /// noticing `Refreshing` can wait rather than start a second
    /// refresh.
    Refreshing,
    /// Refresh failed (or refresh-token missing). The desktop must
    /// prompt and run `InitiateOAuth` to re-auth.
    ReauthRequired { reason: ReauthReason },
    /// Worker / network unreachable. Distinct from `ReauthRequired`
    /// because the right caller action is "retry later" not "ask
    /// the user." `retry_at` is when the next attempt is reasonable
    /// (used by the reconnect loop's backoff).
    AuthUnavailable {
        reason: String,
        retry_at: DateTime<Utc>,
    },
}
