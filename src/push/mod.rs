//! Push path — local → cloud (Supabase backend, epic
//! NodeSpaceAI/nodespace-sync#88, ADR-036).
//!
//! - [`postgrest`] — the PostgREST writer: OCC node writes, atomic
//!   node+`member_of` insert, relationship edges, and the silent-RLS-rejection
//!   classification into [`postgrest::WriteOutcome`]. Authenticated per-call as
//!   the acting user so Postgres RLS gates every write server-side.
//! - [`supabase`] — the consumer: subscribes to nodespace-core's
//!   `EventEnvelope` broadcast, runs the two-layer echo gate, resolves each node
//!   event to a cloud-row payload via an orchestrator-supplied closure, and
//!   dispatches to the writer.
//!
//! Postgres RLS replaces the client-side Stamped-ACL pass, so there is no
//! `access_tags` stamping here. This module depends on **no** nodespace-core
//! service.

pub mod postgrest;
pub mod supabase;

pub use postgrest::{PostgrestConfig, PostgrestWriter, WriteOutcome};
pub use supabase::{PushNode, SupabasePushConsumer};
