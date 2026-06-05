//! Pull path — cloud → local (Supabase backend, epic
//! NodeSpaceAI/nodespace-sync#88, ADR-036).
//!
//! - [`realtime`] — the Supabase Realtime (Phoenix channels) transport: holds the
//!   per-table subscriptions, keeps the socket alive, reconnects + re-joins, and
//!   forwards decoded `postgres_changes` rows to an `mpsc` channel.
//! - [`supabase`] — the apply leg: decode each row into a Core-shaped
//!   [`supabase::RemoteApply`], filter cloud echoes via [`crate::echo::EchoGuard`],
//!   and dispatch survivors to an orchestrator-supplied apply closure that writes
//!   them to the local DB.
//!
//! The orchestrator ([`crate::supabase_sync::SupabaseSyncService`]) wires the two
//! together. This module depends on **no** nodespace-core service — only the
//! `Node` model and `EchoGuard` — keeping the surface small and unit-testable.

pub mod membership;
pub mod realtime;
pub mod replay;
pub mod supabase;
