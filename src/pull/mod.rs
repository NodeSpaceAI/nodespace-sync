//! Pull path — cloud → local.
//!
//! Subscribes to SurrealDB Cloud via `LIVE SELECT`, filters echoes
//! (events that came from our own [`crate::push`] writes), and
//! forwards genuine remote changes to the local DB via an
//! orchestrator-supplied apply closure.
//!
//! ## Module shape
//!
//! - [`remote_node::RemoteNode`] — the cloud-side `node` row shape
//!   (carries `access_tags`). Has a [`remote_node::RemoteNode::to_core_node`]
//!   conversion that drops `access_tags`, producing the Core-shaped
//!   [`nodespace_core::Node`] the local DB expects.
//! - [`live_select::subscribe`] — wraps `db.select(...).live()` and
//!   yields a stream of typed [`surrealdb::Notification`] values keyed
//!   by SurrealDB's CREATE / UPDATE / DELETE action.
//! - [`event_processor::EventProcessor`] — long-running task that
//!   pulls events off the stream, applies the L2 cloud-echo gate via
//!   [`crate::echo::EchoGuard::should_skip_live_select`], and
//!   dispatches surviving events to an injected apply closure.
//!
//! The orchestrator (#15) supplies the apply closure. It does the
//! local write via `NodeService` with
//! `source_client_id = "sync-service"` (the constant defined in
//! [`crate::push::event_consumer::SYNC_SERVICE_CLIENT_ID`]) so the
//! push-side L1 echo gate skips the broadcast event the local write
//! triggers. The closure also calls
//! [`crate::echo::EchoGuard::record_local_write`] as L2 backup.
//!
//! As with the push module, this module deliberately depends on
//! **no** nodespace-core service — only `Node` (the model) and
//! `EchoGuard` (the shared gate). Keeps the surface small and the
//! unit tests trivial.

pub mod event_processor;
pub mod live_select;
pub mod realtime;
pub mod remote_embedding;
pub mod supabase;
pub mod remote_node;
pub mod remote_relationship;
pub mod replay;

pub use event_processor::{ApplyRemote, EventProcessor, RemoteChange};
pub use live_select::{subscribe, subscribe_embeddings, subscribe_relationships};
pub use remote_embedding::RemoteEmbedding;
pub use remote_node::RemoteNode;
pub use remote_relationship::RemoteRelationship;
pub use replay::{replay_since_cursor, ReplayReport};
