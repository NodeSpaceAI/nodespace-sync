//! NodeSpace Sync Service
//!
//! Private crate implementing the cloud sync protocol for NodeSpace Sync.
//! Bridges local embedded SurrealDB with SurrealDB Cloud via domain events
//! and LIVE SELECT subscriptions.
//!
//! # Architecture
//!
//! This crate depends on `nodespace-core` and consumes its public APIs:
//! - `DomainEvent` / domain event broadcast channel — to subscribe to local changes
//! - `NodeService` — to write pulled changes to local DB
//! - `CancellationToken` (via tokio-util) — for graceful shutdown
//!
//! See ADR-028 (Open-Core Repo Separation) and ADR-031 (Daemon-Client Architecture).

pub mod auth;
pub mod built_in_policy;
pub mod chat_policy;
pub mod chat_sync;
pub mod conflict;
pub mod conflict_handling;
pub mod conflict_journal;
pub mod declarations;
pub mod device_local;
pub mod device_registry;
pub mod echo;
pub mod erased_person;
pub mod error;
pub mod local_only;
pub mod membership_answer;
pub mod membership_intents;
pub mod membership_read_cache;
pub mod membership_replay;
pub mod membership_worker;
pub mod merge;
pub mod migration;
pub mod node_kinds;
mod postgrest_filter;
pub mod private_file;
pub mod pull;
pub mod push;
pub mod state;
pub mod supabase_sync;
pub mod sync_service;
pub mod typed_edges;
pub mod typed_wire;

pub use postgrest_filter::MAX_ROWS_FLOOR;
pub use supabase_sync::{SupabaseSyncConfig, SupabaseSyncService};
pub use sync_service::SyncStatus;
