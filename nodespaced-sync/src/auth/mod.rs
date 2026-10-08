//! Auth module — PKCE flow + token lifecycle.
//!
//! ## Layering
//!
//! - [`pkce`] — one-shot OAuth PKCE flow. Produces a [`token::TokenEntry`]
//!   when the user signs in. Same primitives as the original ship.
//! - [`token`] — in-memory holder for the current JWT, its expiry, and
//!   (optionally) a refresh token. Single source of truth for the
//!   reauth path; the Supabase push/pull paths read the acting JWT from
//!   here, not the other way round.
//! - [`state`] — [`state::AuthState`] machine — `Authenticated /
//!   Refreshing / ReauthRequired / AuthUnavailable`. Drives a
//!   `tokio::sync::watch` channel the orchestrator and gRPC status
//!   stream both observe.
//! - [`refresh`] — refresh primitive. [`refresh::refresh_if_due`]
//!   checks the token against a threshold (default 3 minutes) and
//!   runs the refresh round-trip only when needed. Serialized
//!   through a single `Mutex` so concurrent attempts collapse to
//!   one network round-trip. (An on-demand `refresh_now` variant
//!   that always attempts will be added when the orchestrator's
//!   reconnect loop needs the "retry after seeing auth error"
//!   shape.)
//!
//! - [`keychain`] — OS keychain-backed secret storage for the rotating
//!   refresh token (S2). [`session`] persists/loads the token here
//!   instead of a `0600` file, so no credential ever touches disk or the
//!   DB. Dependency-injected ([`keychain::SecretStore`]) so tests use an
//!   in-memory store and never touch the real keychain.
//!
//! ## What's deferred
//!
//! - **Proactive scheduler task** ("wake T-3min before expiry").
//!   The primitive is here; the loop that calls it isn't, because
//!   that loop *is* the reconnect loop. Same code path —
//!   reconnect tick → `refresh_if_due` → continue / Hold. Wiring
//!   lands with the reconnect loop.
//! - **Worker-side refresh-token issuance.** The current Worker
//!   `/token` happy-path doesn't return a `refresh_token` (verified
//!   in `pkce::TokenResponse` — only `access_token` is decoded). The
//!   refresh primitive POSTs `grant_type=refresh_token` regardless;
//!   if the Worker rejects (404 / 400), we surface `ReauthRequired`
//!   so the desktop prompts for re-login. Real refresh becomes
//!   functional the moment the Worker grows the grant.

#[cfg(test)]
pub(crate) mod fake_worker;
pub mod keychain;
pub mod pkce;
pub mod refresh;
pub mod session;
pub mod state;
pub mod token;

pub use pkce::Pkce;
pub use refresh::{refresh_if_due, RefreshConfig, RefreshGate, RefreshOutcome};
pub use state::{AuthState, ReauthReason};
pub use token::{TokenEntry, TokenStore};
