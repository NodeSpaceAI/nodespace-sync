//! Auth integration for the sync service.
//!
//! Under Path A (ADR-025 § Amendment 2026-05-11), session tokens are
//! always minted by SurrealDB during `db.signin(Record { … })`. There are
//! two ways the sync service can obtain such a token:
//!
//! - **Production (Worker-brokered):** the desktop runs OAuth PKCE, hands
//!   the IdP code/subject to the `nodespace-cloud` Worker's `/signin`
//!   endpoint, and the Worker performs the SurrealDB signin server-side.
//!   Implemented in #11.
//!
//! - **Dev (this module's `dev` sub-module):** the sync service performs
//!   `db.signup(...)` / `db.signin(...)` directly against the same
//!   `user_access` record access. Bypasses the Worker. Behind the
//!   `dev-auth` Cargo feature so the production Pro binary cannot ship
//!   it. Used by the local two-client demo harness (#29).
//!
//! Both paths produce a `surrealdb::opt::auth::Token` and authenticate the
//! `Surreal<Any>` connection in-place; downstream code (push, pull,
//! reconnect) does not need to know which path produced the session.

#[cfg(feature = "dev-auth")]
pub mod dev;

/// Supabase Auth (GoTrue) sign-in for the ADR-036 migration. Unlike [`dev`],
/// this is a real migration path (not feature-gated) — the slice and the
/// eventual Supabase orchestrator authenticate through it.
pub mod supabase;

/// JWT-refresh loop (T9): keeps the shared access-token bus fresh past the
/// ~60-minute access-token lifetime so the pull/push identity never expires.
pub mod refresh;
