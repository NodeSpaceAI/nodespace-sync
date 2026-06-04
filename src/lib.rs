//! NodeSpace Sync Service
//!
//! Private crate implementing the cloud sync protocol for NodeSpace Pro.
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
pub mod bootstrap;
pub mod conflict;
pub mod connection;
pub mod echo;
pub mod error;
pub mod migration;
pub mod pull;
pub mod push;
pub mod reconnect;
pub mod state;
pub mod supabase_sync;
pub mod sync_service;

pub use supabase_sync::{SupabaseSyncConfig, SupabaseSyncService};
pub use sync_service::{CloudSyncConfig, CloudSyncService, SyncStatus};
