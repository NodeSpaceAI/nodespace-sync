//! Core → Pro migration (T16, epic NodeSpaceAI/nodespace-sync#88).
//!
//! On upgrade from community (local-only SurrealDB) to Pro, the user's existing
//! local nodes are **bulk-pushed** to Supabase so cloud sync starts from their
//! real data. Under ADR-036, Postgres RLS + `member_of` edges replace the old
//! Stamped-ACL `access_tags` model entirely, so the migration is no longer a
//! local "stamp" pass — it pushes every local node into the owner's collection
//! via the atomic `insert_node_with_member_of` RPC, pushes the `has_child` tree,
//! then verifies the cloud count covers the local count.
//!
//! Triggered by the gRPC `InitiateMigration` RPC in
//! `nodespaced-pro/src/cloud_sync.rs`, which instantiates a [`plan::MigrationPlan`]
//! and forwards its progress events onto the tonic stream.
//!
//! ## Phases
//!
//! ```text
//! 1. SCANNING  — count local nodes
//! 2. STAMPING  — (repurposed) push nodes + has_child edges to cloud
//! 3. VERIFYING — cloud node count must cover the local count
//! 4. DONE      — cloud now carries the user's data
//! ```
//!
//! ## Idempotency
//!
//! Node ids and edge ids are deterministic, so a re-run skips already-present rows
//! (a `23505` duplicate is treated as a skip). Re-running is safe.
//!
//! ## No backup / rollback
//!
//! The push is read-only on the local store, and (pre-release) local SurrealDB
//! data is disposable — so there is no snapshot/restore step. A failed migration
//! is simply re-run (or the local store reset).

pub mod plan;
pub mod push;
pub mod verify;

pub use plan::{MigrationConfig, MigrationEvent, MigrationPhase, MigrationPlan, MigrationReport};
pub use push::{node_row, push_children_edges, push_node};
pub use verify::{verify_counts, VerifyReport};
