//! Sync state persistence — cursors, version maps, pending confirmations.
//!
//! Tracks which nodes have been synced, the last cloud change-stream cursor
//! position, and any nodes pending write confirmation after a partial failure.
//! State survives app restarts and drives the reconciliation sweep on reconnect.
//!
//! Persistence is a JSON file written atomically: the new content is written to
//! a `.tmp` sibling first, then renamed over the real file in a single syscall.
//! On any POSIX filesystem this rename is atomic, so a crash mid-write never
//! leaves a corrupt state file — the old file is still intact.
//!
//! See `cloud-sync.md § Sync State Persistence` and `§ Reconciliation Sweep`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::Context;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::{NodeSyncState, SyncError};

/// The full sync state written to and read from disk.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SyncStateData {
    /// Monotonic cursor position in the cloud change stream.
    ///
    /// `None` until the first full sync completes. The reconnect Phase 3 pull
    /// uses this value to fetch only changes since the last sync.
    pub last_sync_cursor: Option<u64>,

    /// Per-node sync tracking: `node_id → NodeSyncState`.
    ///
    /// Drives the reconciliation sweep: nodes whose local version exceeds
    /// `last_synced_cloud_version` need to be pushed.
    pub nodes: HashMap<String, NodeSyncState>,

    /// Timestamp of the last successful full sync cycle.
    pub last_full_sync: Option<DateTime<Utc>>,
}

/// Manages sync state persistence to and from a JSON file on disk.
///
/// Loaded once at startup; all mutations happen in-memory and are flushed to
/// disk via `save()` after each operation that changes durable state.
pub struct SyncStateManager {
    file_path: PathBuf,
    state: SyncStateData,
}

impl SyncStateManager {
    /// Load sync state from `file_path`.
    ///
    /// If the file does not exist, returns a manager with empty state (first
    /// run). Returns an error only if the file exists but cannot be parsed.
    pub fn load(file_path: PathBuf) -> Result<Self, anyhow::Error> {
        let state = if file_path.exists() {
            let raw = std::fs::read_to_string(&file_path)
                .with_context(|| format!("failed to read sync state from {file_path:?}"))?;
            serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse sync state from {file_path:?}"))?
        } else {
            SyncStateData::default()
        };

        Ok(Self { file_path, state })
    }

    /// Persist the current in-memory state to disk atomically.
    ///
    /// Writes to `<file>.tmp` first, then renames over the real file.
    /// A crash between the two steps leaves the old file intact.
    pub fn save(&self) -> Result<(), anyhow::Error> {
        let json =
            serde_json::to_string_pretty(&self.state).context("failed to serialise sync state")?;
        atomic_write(&self.file_path, json.as_bytes())
            .with_context(|| format!("failed to write sync state to {:?}", self.file_path))
    }

    // ── Cursor ────────────────────────────────────────────────────────────────

    /// Return the last recorded cloud change-stream cursor, if any.
    pub fn last_sync_cursor(&self) -> Option<u64> {
        self.state.last_sync_cursor
    }

    /// Advance the cursor after pulling remote changes.
    pub fn set_sync_cursor(&mut self, cursor: u64) {
        self.state.last_sync_cursor = Some(cursor);
    }

    // ── Per-node state ────────────────────────────────────────────────────────

    /// Return the sync state for `node_id`, if tracked.
    pub fn get_node_state(&self, node_id: &str) -> Option<&NodeSyncState> {
        self.state.nodes.get(node_id)
    }

    /// Record a successful push: advance the synced version and clear transient
    /// fields (`pending_confirmation`, `last_error`).
    pub fn mark_synced(&mut self, node_id: &str, cloud_version: u64) {
        let entry = self
            .state
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState {
                node_id: node_id.to_owned(),
                last_synced_cloud_version: 0,
                pending_confirmation: None,
                idempotency_key: None,
                last_error: None,
            });
        entry.last_synced_cloud_version = cloud_version;
        entry.pending_confirmation = None;
        entry.last_error = None;
    }

    /// Mark a node as pending write confirmation.
    ///
    /// Called after sending a write to cloud before the acknowledgement arrives.
    /// The reconciliation sweep uses this to retry partial writes on reconnect.
    pub fn mark_pending_confirmation(&mut self, node_id: &str, expected_version: u64) {
        let entry = self
            .state
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState {
                node_id: node_id.to_owned(),
                last_synced_cloud_version: 0,
                pending_confirmation: None,
                idempotency_key: None,
                last_error: None,
            });
        entry.pending_confirmation = Some(expected_version);
    }

    /// Clear the pending-confirmation flag (write confirmed or abandoned).
    pub fn clear_pending_confirmation(&mut self, node_id: &str) {
        if let Some(entry) = self.state.nodes.get_mut(node_id) {
            entry.pending_confirmation = None;
        }
    }

    /// Store the last error encountered for a node (for debugging and UI).
    pub fn record_node_error(&mut self, node_id: &str, error: SyncError) {
        let entry = self
            .state
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState {
                node_id: node_id.to_owned(),
                last_synced_cloud_version: 0,
                pending_confirmation: None,
                idempotency_key: None,
                last_error: None,
            });
        entry.last_error = Some(error);
    }

    /// Clear the stored error after a successful retry.
    pub fn clear_node_error(&mut self, node_id: &str) {
        if let Some(entry) = self.state.nodes.get_mut(node_id) {
            entry.last_error = None;
        }
    }

    /// Set an idempotency key for a non-idempotent operation on a node.
    pub fn set_idempotency_key(&mut self, node_id: &str, key: String) {
        let entry = self
            .state
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState {
                node_id: node_id.to_owned(),
                last_synced_cloud_version: 0,
                pending_confirmation: None,
                idempotency_key: None,
                last_error: None,
            });
        entry.idempotency_key = Some(key);
    }

    /// Remove a node's sync state entirely (node was deleted).
    pub fn remove_node(&mut self, node_id: &str) {
        self.state.nodes.remove(node_id);
    }

    /// Record that a full sync cycle completed successfully.
    pub fn mark_full_sync_complete(&mut self) {
        self.state.last_full_sync = Some(Utc::now());
    }

    // ── Batch queries ─────────────────────────────────────────────────────────

    /// Return all nodes with an unconfirmed pending write.
    ///
    /// Used by reconnect Phase 3 to retry partial writes.
    pub fn pending_confirmations(&self) -> Vec<(&str, u64)> {
        self.state
            .nodes
            .values()
            .filter_map(|n| n.pending_confirmation.map(|v| (n.node_id.as_str(), v)))
            .collect()
    }

    /// Return IDs of nodes whose local version exceeds the last synced version.
    ///
    /// `local_versions` is a snapshot of `node_id → local_version` from the
    /// local DB. Nodes absent from the sync state are treated as never-synced
    /// (local version 0 effectively > synced version 0 is false, but new nodes
    /// have local_version >= 1, so they are included correctly).
    pub fn find_unsynced_nodes(&self, local_versions: &HashMap<String, u64>) -> Vec<String> {
        local_versions
            .iter()
            .filter(|(id, &local_v)| {
                let synced_v = self
                    .state
                    .nodes
                    .get(*id)
                    .map(|n| n.last_synced_cloud_version)
                    .unwrap_or(0);
                local_v > synced_v
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Return a read-only reference to the full state data.
    pub fn data(&self) -> &SyncStateData {
        &self.state
    }
}

/// Write `data` to `path` atomically via a temporary sibling file.
///
/// On success the `.tmp` file is renamed over `path` in one syscall.
/// On failure the `.tmp` file is left behind (harmless — next write overwrites
/// it). The caller's context wraps any error with the target path.
fn atomic_write(path: &Path, data: &[u8]) -> Result<(), anyhow::Error> {
    let temp_path = path.with_extension("tmp");
    std::fs::write(&temp_path, data)
        .with_context(|| format!("failed to write temp file {temp_path:?}"))?;
    std::fs::rename(&temp_path, path)
        .with_context(|| format!("failed to rename {temp_path:?} to {path:?}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SyncError;
    use tempfile::tempdir;

    fn make_error() -> SyncError {
        SyncError::network("TEST_ERR", "test error")
    }

    // ── load ──────────────────────────────────────────────────────────────────

    #[test]
    fn load_creates_empty_state_when_file_missing() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        let mgr = SyncStateManager::load(path).unwrap();
        assert!(mgr.last_sync_cursor().is_none());
        assert!(mgr.data().nodes.is_empty());
        assert!(mgr.data().last_full_sync.is_none());
    }

    #[test]
    fn load_reads_existing_state_from_disk() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        // Write a known state, then reload it
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.set_sync_cursor(42);
        mgr.mark_synced("node-1", 7);
        mgr.save().unwrap();

        let mgr2 = SyncStateManager::load(path).unwrap();
        assert_eq!(mgr2.last_sync_cursor(), Some(42));
        assert_eq!(
            mgr2.get_node_state("node-1")
                .unwrap()
                .last_synced_cloud_version,
            7
        );
    }

    #[test]
    fn load_returns_error_for_corrupt_json() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        std::fs::write(&path, b"not valid json at all {{{{").unwrap();

        let result = SyncStateManager::load(path);
        assert!(result.is_err());
    }

    // ── save / load round-trip ────────────────────────────────────────────────

    #[test]
    fn save_load_round_trip_preserves_full_state() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.set_sync_cursor(100);
        mgr.mark_synced("node-a", 3);
        mgr.mark_pending_confirmation("node-b", 5);
        mgr.mark_full_sync_complete();
        mgr.save().unwrap();

        let mgr2 = SyncStateManager::load(path).unwrap();
        assert_eq!(mgr2.last_sync_cursor(), Some(100));
        assert_eq!(
            mgr2.get_node_state("node-a")
                .unwrap()
                .last_synced_cloud_version,
            3
        );
        assert_eq!(
            mgr2.get_node_state("node-b").unwrap().pending_confirmation,
            Some(5)
        );
        assert!(mgr2.data().last_full_sync.is_some());
    }

    // ── cursor ────────────────────────────────────────────────────────────────

    #[test]
    fn cursor_starts_as_none_and_updates() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        assert!(mgr.last_sync_cursor().is_none());
        mgr.set_sync_cursor(99);
        assert_eq!(mgr.last_sync_cursor(), Some(99));
        mgr.set_sync_cursor(200);
        assert_eq!(mgr.last_sync_cursor(), Some(200));
    }

    // ── mark_synced ───────────────────────────────────────────────────────────

    #[test]
    fn mark_synced_updates_version_and_clears_transient_fields() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_pending_confirmation("node-1", 4);
        mgr.record_node_error("node-1", make_error());
        mgr.mark_synced("node-1", 4);

        let state = mgr.get_node_state("node-1").unwrap();
        assert_eq!(state.last_synced_cloud_version, 4);
        assert!(state.pending_confirmation.is_none());
        assert!(state.last_error.is_none());
    }

    // ── pending confirmation ──────────────────────────────────────────────────

    #[test]
    fn pending_confirmation_tracked_and_listed() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_pending_confirmation("node-1", 7);
        mgr.mark_pending_confirmation("node-2", 3);

        let pending = mgr.pending_confirmations();
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().any(|&(id, v)| id == "node-1" && v == 7));
        assert!(pending.iter().any(|&(id, v)| id == "node-2" && v == 3));
    }

    #[test]
    fn clear_pending_confirmation_removes_flag() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_pending_confirmation("node-1", 7);
        mgr.clear_pending_confirmation("node-1");

        assert!(mgr.pending_confirmations().is_empty());
        assert!(mgr
            .get_node_state("node-1")
            .unwrap()
            .pending_confirmation
            .is_none());
    }

    // ── error tracking ────────────────────────────────────────────────────────

    #[test]
    fn error_recorded_and_cleared() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.record_node_error("node-1", make_error());
        assert!(mgr.get_node_state("node-1").unwrap().last_error.is_some());

        mgr.clear_node_error("node-1");
        assert!(mgr.get_node_state("node-1").unwrap().last_error.is_none());
    }

    // ── find_unsynced_nodes ───────────────────────────────────────────────────

    #[test]
    fn find_unsynced_nodes_returns_nodes_where_local_exceeds_synced() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_synced("node-1", 5);
        mgr.mark_synced("node-2", 3);

        let local: HashMap<String, u64> = [
            ("node-1".to_owned(), 6), // local ahead → unsynced
            ("node-2".to_owned(), 3), // equal → synced
        ]
        .into();

        let unsynced = mgr.find_unsynced_nodes(&local);
        assert_eq!(unsynced, vec!["node-1"]);
    }

    #[test]
    fn find_unsynced_nodes_empty_when_all_synced() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_synced("node-1", 5);

        let local: HashMap<String, u64> = [("node-1".to_owned(), 5)].into();
        assert!(mgr.find_unsynced_nodes(&local).is_empty());
    }

    #[test]
    fn find_unsynced_nodes_includes_new_local_nodes_not_in_state() {
        let dir = tempdir().unwrap();
        let mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        // node-new has never been synced — treated as synced_v=0
        let local: HashMap<String, u64> = [("node-new".to_owned(), 1)].into();
        let unsynced = mgr.find_unsynced_nodes(&local);
        assert_eq!(unsynced, vec!["node-new"]);
    }

    // ── remove_node ───────────────────────────────────────────────────────────

    #[test]
    fn remove_node_deletes_state_entry() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_synced("node-1", 2);
        assert!(mgr.get_node_state("node-1").is_some());

        mgr.remove_node("node-1");
        assert!(mgr.get_node_state("node-1").is_none());
    }

    // ── idempotency key ───────────────────────────────────────────────────────

    #[test]
    fn idempotency_key_stored_and_retrievable() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.set_idempotency_key("node-1", "key-abc-123".to_owned());
        assert_eq!(
            mgr.get_node_state("node-1")
                .unwrap()
                .idempotency_key
                .as_deref(),
            Some("key-abc-123")
        );
    }

    // ── atomic write ─────────────────────────────────────────────────────────

    #[test]
    fn atomic_write_leaves_no_temp_file_on_success() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        let temp_path = path.with_extension("tmp");

        atomic_write(&path, b"{\"test\": true}").unwrap();

        assert!(path.exists(), "target file should exist");
        assert!(!temp_path.exists(), "temp file should be cleaned up");
    }
}
