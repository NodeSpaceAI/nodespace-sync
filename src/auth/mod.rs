//! Auth integration for the sync service (Supabase Auth / GoTrue, ADR-036).
//!
//! The user JWT that drives Postgres RLS is obtained either via the production
//! Worker-brokered OAuth PKCE flow (handled daemon-side) or the password grant
//! ([`supabase::sign_in_password`]); the refresh loop ([`refresh`]) keeps it
//! fresh. (The old SurrealDB `db.signin` dev path was removed with the SurrealDB
//! surface in T19.)

/// Supabase Auth (GoTrue) sign-in for the ADR-036 migration: the password grant
/// the slice and the orchestrator authenticate through.
pub mod supabase;

/// JWT-refresh loop (T9): keeps the shared access-token bus fresh past the
/// ~60-minute access-token lifetime so the pull/push identity never expires.
pub mod refresh;
