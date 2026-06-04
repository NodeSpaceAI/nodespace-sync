//! [`SyncStatus`] — the high-level state the sync orchestrator surfaces to UI
//! consumers via a `tokio::sync::watch` channel.
//!
//! The orchestrator itself is [`crate::supabase_sync::SupabaseSyncService`]
//! (epic NodeSpaceAI/nodespace-sync#88, ADR-036). This module is just the shared
//! status enum — the SurrealDB `CloudSyncService` it used to host was removed
//! with the rest of the SurrealDB sync transport in T6.

/// High-level sync state surfaced to UI consumers via the status `watch` channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncStatus {
    /// No active session. Initial state and post-shutdown state.
    Disconnected,
    /// Setup in progress — the orchestrator has started but the transports have
    /// not all come up yet.
    Connecting,
    /// Pull (Realtime + apply) and push have been spawned. **Not a strong
    /// "healthy" signal**: it means setup finished, not that a row has flowed. A
    /// receiver wanting fire-and-forget readiness should wait for the first
    /// applied change instead of treating `Connected` as a liveness proof.
    Connected,
    /// A task exited before cancellation (transport ended, channel closed,
    /// panic). The supervising layer (T9) is expected to drive recovery.
    Degraded { reason: String },
    /// Token expired / signin failed. Reserved for the auth broker (T13).
    AuthRequired,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `SyncStatus` is `PartialEq` so consumers can wait for an exact state
    /// without pattern-matching gymnastics.
    #[test]
    fn sync_status_equality() {
        assert_eq!(SyncStatus::Connected, SyncStatus::Connected);
        assert_ne!(SyncStatus::Connected, SyncStatus::Disconnected);
        assert_eq!(
            SyncStatus::Degraded { reason: "x".into() },
            SyncStatus::Degraded { reason: "x".into() }
        );
        assert_ne!(
            SyncStatus::Degraded { reason: "x".into() },
            SyncStatus::Degraded { reason: "y".into() }
        );
    }
}
