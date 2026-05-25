//! Core → Pro migration: bulk-stamp every local node and embedding
//! with the new owner's personal `access_tags` so subsequent push
//! through the cloud writer carries the right ACL.
//!
//! Triggered by the gRPC `InitiateMigration` RPC in
//! `nodespaced-pro/src/cloud_sync.rs` — that handler instantiates a
//! [`plan::MigrationPlan`] and forwards its progress events onto the
//! tonic stream.
//!
//! ## Phases
//!
//! ```text
//! 1. SCAN     — count nodes + embeddings, emit baseline
//! 2. STAMP    — UPDATE node / embedding rows, set access_tags
//! 3. VERIFY   — confirm counts match, every row has non-empty tags
//! 4. DONE     — upload step is the post-migration reconciliation
//!               sweep from #14; surfaced as UPLOADING phase but
//!               actually driven outside this module.
//! ```
//!
//! ## Idempotency
//!
//! `stamp::stamp_nodes` / `stamp_embeddings` use a tag-append
//! semantic: the update is a no-op for any row already carrying the
//! target tag. Re-running a migration is safe.
//!
//! ## Out of scope for this slice
//!
//! - **Backup + rollback.** SurrealKV snapshot semantics are
//!   non-trivial and the safe-restore code-path doesn't exist yet.
//!   Callers must take an external snapshot of `~/.nodespace/db`
//!   before invoking. Tracked separately.
//! - **Embedding sync handoff.** UPLOADING phase boundary is emitted
//!   but the actual push uses the reconciliation sweep from #14;
//!   wiring is orchestrator-side.

pub mod plan;
pub mod stamp;
pub mod verify;

pub use plan::{MigrationConfig, MigrationEvent, MigrationPhase, MigrationPlan};
pub use stamp::{stamp_embeddings, stamp_nodes, StampReport};
pub use verify::{verify_stamping, VerifyReport};
