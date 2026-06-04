//! Push path — local → cloud.
//!
//! Subscribes to `nodespace-core`'s `DomainEvent` broadcast channel,
//! filters echoes (both Layer 1 origin-tag and Layer 2 version cache),
//! and forwards genuine local writes to SurrealDB Cloud via the
//! [`CloudWriter`] primitive.
//!
//! ## Module shape
//!
//! - [`stamped_node::StampedNode`] — `nodespace-core::Node` enriched with
//!   the `access_tags` that the stamping pass (#28) computes from the
//!   authed session's `held_tags`. The push path does **not** derive
//!   tags itself — it accepts them pre-stamped.
//! - [`cloud_writer::CloudWriter`] — strongly-typed CREATE/UPDATE/DELETE
//!   primitives against the cloud `node` table. Classifies the outcome
//!   of each write into a [`cloud_writer::WriteOutcome`] using
//!   row-count semantics from #31's silent-RLS-rejection finding (an
//!   RLS-blocked write returns `OK` with `result: []`, not an error).
//! - [`event_consumer::EventConsumer`] — long-running task that listens
//!   on the broadcast channel, runs the echo gate, fetches each event's
//!   full stamped node via an injected fetcher closure, and dispatches
//!   to the writer.
//!
//! The orchestrator (#15) is what owns the wiring: it constructs the
//! [`event_consumer::EventConsumer`] with a fetcher closure that calls
//! `NodeService::get_node` + the access-tag stamper from #28. This
//! module deliberately does **not** depend on nodespace-core services.

pub mod cloud_writer;
pub mod embedding_writer;
pub mod event_consumer;
pub mod postgrest;
pub mod stamped_node;
pub mod stamping;
pub mod supabase;

pub use cloud_writer::{CloudWriter, WriteOutcome};
pub use embedding_writer::{should_skip_stale, EmbeddingWriter, StampedEmbedding};
pub use event_consumer::EventConsumer;
pub use postgrest::{PostgrestConfig, PostgrestWriter};
pub use stamped_node::StampedNode;
pub use stamping::{AccessTagStamper, StampingError, SyncStampConfig};
pub use supabase::{PushNode, SupabasePushConsumer};
