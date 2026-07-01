//! Sync state persistence — cursors, version maps, pending confirmations.
//!
//! Tracks which nodes have been synced, the last cloud change-stream cursor
//! position, and any nodes pending write confirmation after a partial failure.
//! State survives app restarts and drives the reconciliation sweep on reconnect.
//!
//! ## Durability guarantee
//!
//! Writes use `tempfile::NamedTempFile::persist` (write → `sync_all` → atomic
//! rename) which is safe against both process crashes and hard power failures on
//! any POSIX filesystem. The parent directory is also fsynced after the rename
//! to ensure the directory entry is durable. A crash at any point leaves either
//! the old file intact or the fully-written new file in place — never a partial
//! or zero-length state file.
//!
//! See `cloud-sync.md § Sync State Persistence` and `§ Reconciliation Sweep`.

use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use anyhow::Context;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::error::{NodeSyncState, SyncError};

/// The full sync state written to and read from disk.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SyncStateData {
    /// Cursor position in the cloud change stream.
    ///
    /// `None` until the first full sync completes. The reconnect Phase 3 pull
    /// uses this value to fetch only changes since the last sync. The cursor
    /// only advances — `set_sync_cursor` enforces this invariant.
    pub last_sync_cursor: Option<u64>,

    /// Cursor for the `relationships` reconciliation sweep (T10, #96).
    ///
    /// Separate from `last_sync_cursor` because the node and relationship streams
    /// have independent `sync_seq` sequences — the node cursor advancing past a
    /// relationship's seq must not skip that edge. The reconnect sweep re-pulls
    /// `relationships` rows with `sync_seq > last_rel_cursor` and advances it only to
    /// the highest *contiguously applied* seq — it holds at the first edge that
    /// buffers (endpoint not landed) or fails, so a deferred edge is re-pulled rather
    /// than skipped. `None` ⇒ from the beginning (a fresh/wiped daemon re-pulls all
    /// edges). Paired with `db_epoch` below, which resets both cursors if the DB is
    /// reset without the state. Replaces the interim "sweep all edges from 0 every
    /// reconnect" from #123.
    #[serde(default)]
    pub last_rel_cursor: Option<u64>,

    /// Per-node sync tracking: `node_id → NodeSyncState`.
    ///
    /// Drives the reconciliation sweep: nodes whose local version exceeds
    /// `last_synced_cloud_version` need to be pushed.
    pub nodes: HashMap<String, NodeSyncState>,

    /// Timestamp of the last successful full sync cycle.
    pub last_full_sync: Option<DateTime<Utc>>,

    /// Collections the user was a member of as of the last reconnect (T9).
    ///
    /// Reconnect diffs this against the live `my_collection_ids()` set to find
    /// collections gained (replay their pre-cursor rows) or lost (drop their
    /// local rows) during an outage — the gap neither realtime nor cursor replay
    /// can close. `Default` is empty ⇒ a first sync gains everything.
    #[serde(default)]
    pub known_collections: Vec<String>,

    /// Identity of the local DB this state tracks (the DB file's creation stamp).
    /// If the DB is reset/replaced without also clearing this state file, the
    /// cursors above would skip re-pulling rows the fresh DB never received (the
    /// #123 orphaned-edge shape). `reset_cursors_if_db_changed` clears both cursors
    /// when this changes, making the "wipe DB + state together" invariant
    /// load-bearing rather than a convention the harness happens to follow.
    #[serde(default)]
    pub db_epoch: Option<String>,

    /// Cursor for the embedding-push sweep (#97). Unlike nodes/relationships,
    /// embeddings have no `sync_seq`, so the sweep advances over `modified_at`
    /// (rfc3339 UTC string). The daemon pushes embeddings with `modified_at >=`
    /// this and advances it to the max pushed. `None` ⇒ from the beginning.
    /// Reset alongside the other cursors when the local DB is replaced.
    #[serde(default)]
    pub last_embedding_cursor: Option<String>,

    /// This device's bound PersonNode id (#125). Recorded **locally** when the
    /// daemon binds the local PersonNode to its Supabase identity, so the actor
    /// is identifiable across restarts without writing the (private) `supabase_uid`
    /// into the PersonNode's replicated `properties` — a person node in an open
    /// collection is readable by any tenant user (cloud#23), so the uid must not
    /// ride along there. The authoritative person↔uid mapping lives server-side in
    /// `auth_identities`; this is just the local "which person is me" pointer.
    #[serde(default)]
    pub bound_person_id: Option<String>,
}

/// Manages sync state persistence to and from a JSON file on disk.
///
/// Loaded once at startup; all mutations happen in-memory and are flushed to
/// disk via `save()` after each operation that changes durable state.
///
/// **Not thread-safe.** Intended to be owned by a single Tokio task. If
/// multi-task access is needed, wrap in a `Mutex<SyncStateManager>`.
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
    /// Uses `NamedTempFile::persist` (write → fsync → rename → fsync parent)
    /// for durability against both process and hard-crash scenarios.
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

    /// Advance the cursor after successfully pulling remote changes.
    ///
    /// Enforces monotonicity: a `cursor` value ≤ the current value is silently
    /// ignored. This prevents stale or reordered acks from regressing the
    /// cursor and causing already-applied changes to be re-pulled.
    pub fn set_sync_cursor(&mut self, cursor: u64) {
        let current = self.state.last_sync_cursor.unwrap_or(0);
        if cursor > current {
            self.state.last_sync_cursor = Some(cursor);
        }
    }

    /// Return the last recorded `relationships` sweep cursor, if any (T10, #96).
    pub fn last_rel_cursor(&self) -> Option<u64> {
        self.state.last_rel_cursor
    }

    /// Advance the relationship-sweep cursor. Monotonic, like `set_sync_cursor`.
    pub fn set_rel_cursor(&mut self, cursor: u64) {
        let current = self.state.last_rel_cursor.unwrap_or(0);
        if cursor > current {
            self.state.last_rel_cursor = Some(cursor);
        }
    }

    /// Return the embedding-push sweep cursor (rfc3339 UTC `modified_at`), if any (#97).
    pub fn last_embedding_cursor(&self) -> Option<&str> {
        self.state.last_embedding_cursor.as_deref()
    }

    /// Advance the embedding-push cursor. Monotonic: only moves forward. Compares
    /// lexicographically, which equals chronological order for the UTC rfc3339
    /// `modified_at` strings core writes (same invariant as `embeddings_modified_since`).
    pub fn set_embedding_cursor(&mut self, cursor: String) {
        let advances = self
            .state
            .last_embedding_cursor
            .as_deref()
            .is_none_or(|current| cursor.as_str() > current);
        if advances {
            self.state.last_embedding_cursor = Some(cursor);
        }
    }

    /// Clear both sync cursors when the underlying DB has changed identity (was
    /// reset or replaced), so a stale advanced cursor can't skip rows the fresh DB
    /// never received (#96/#123). `db_epoch` is a stable per-DB stamp (the DB
    /// file's creation time). Returns `true` only when it actually dropped advanced
    /// cursors (worth logging); the first run (no prior epoch) records the epoch
    /// without a meaningful reset. Caller persists via `save`.
    pub fn reset_cursors_if_db_changed(&mut self, db_epoch: &str) -> bool {
        if self.state.db_epoch.as_deref() == Some(db_epoch) {
            return false;
        }
        let dropped = self.state.last_sync_cursor.is_some() || self.state.last_rel_cursor.is_some();
        self.state.last_sync_cursor = None;
        self.state.last_rel_cursor = None;
        self.state.last_embedding_cursor = None;
        self.state.db_epoch = Some(db_epoch.to_string());
        dropped
    }

    /// This device's bound PersonNode id, if the identity bind has completed (#125).
    pub fn bound_person_id(&self) -> Option<&str> {
        self.state.bound_person_id.as_deref()
    }

    /// Record this device's bound PersonNode id after the identity bind lands.
    pub fn set_bound_person_id(&mut self, person_node_id: &str) {
        self.state.bound_person_id = Some(person_node_id.to_string());
    }

    /// Clear the bound PersonNode id, returning the device to the un-provisioned
    /// identity state (#199 S1 invariant 3 — complete sign-out). Without this a
    /// later sign-in by a *different* user would be short-circuited by
    /// `ensure_identity_bound`'s `bound_person_id().is_some()` guard and the device
    /// would stay identified as the previous user's PersonNode. Caller persists via
    /// `save`.
    pub fn clear_bound_person_id(&mut self) {
        self.state.bound_person_id = None;
    }

    /// The collection set recorded at the last reconnect (T9 membership reconcile).
    pub fn known_collections(&self) -> &[String] {
        &self.state.known_collections
    }

    /// Replace the known collection set after reconciling membership on reconnect.
    /// Stored sorted/deduped so the persisted set is canonical (the diff is
    /// order-insensitive regardless).
    pub fn set_known_collections(&mut self, mut collections: Vec<String>) {
        collections.sort();
        collections.dedup();
        self.state.known_collections = collections;
    }

    // ── Per-node state ────────────────────────────────────────────────────────

    /// Return the sync state for `node_id`, if tracked.
    pub fn get_node_state(&self, node_id: &str) -> Option<&NodeSyncState> {
        self.state.nodes.get(node_id)
    }

    /// Record a successful push: advance the synced version and clear transient
    /// fields (`pending_confirmation`, `last_error`).
    ///
    /// Enforces monotonicity: only updates if `cloud_version >=` the currently
    /// stored synced version, guarding against late-arriving or reordered acks.
    pub fn mark_synced(&mut self, node_id: &str, cloud_version: u64) {
        let entry = self
            .state
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        if cloud_version >= entry.last_synced_cloud_version {
            entry.last_synced_cloud_version = cloud_version;
            entry.pending_confirmation = None;
            entry.last_error = None;
        }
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
            .or_insert_with(|| NodeSyncState::new(node_id));
        entry.pending_confirmation = Some(expected_version);
    }

    /// Clear the pending-confirmation flag (write confirmed or abandoned).
    pub fn clear_pending_confirmation(&mut self, node_id: &str) {
        if let Some(entry) = self.state.nodes.get_mut(node_id) {
            entry.pending_confirmation = None;
        }
    }

    /// Store the last error encountered for a node (for debugging and UI).
    ///
    /// The error's `node_id` context is stamped to `node_id` regardless of how
    /// the caller constructed the error.
    pub fn record_node_error(&mut self, node_id: &str, error: SyncError) {
        let entry = self
            .state
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        entry.last_error = Some(error.with_node_id(node_id));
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
            .or_insert_with(|| NodeSyncState::new(node_id));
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
    /// `local_versions` is a `node_id → local_version` snapshot from the local
    /// DB. Nodes absent from the sync state are treated as `synced_v = 0`. Since
    /// the local DB starts node versions at 1, any new local node satisfies
    /// `local_v > 0` and is correctly flagged as unsynced.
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

/// Write `data` to `path` atomically with full fsync durability.
///
/// Steps:
/// 1. Create a `NamedTempFile` in the same directory as `path`
///    (same filesystem → rename is atomic).
/// 2. Write `data` and call `sync_all()` to flush to storage.
/// 3. `persist()` the temp file over `path` (atomic rename).
/// 4. `fsync` the parent directory so the renamed entry is durable.
///
/// Safe against both process crashes (temp file never replaces `path` unless
/// fully written) and hard power failures (fsync ensures ordering).
fn atomic_write(path: &Path, data: &[u8]) -> Result<(), anyhow::Error> {
    let parent = path
        .parent()
        .with_context(|| format!("{path:?} has no parent directory"))?;

    // Write to a temp file in the same directory (same filesystem → rename is atomic)
    let mut tmp =
        NamedTempFile::new_in(parent).context("failed to create temp file for atomic write")?;
    tmp.write_all(data)
        .context("failed to write data to temp file")?;
    tmp.as_file()
        .sync_all()
        .context("failed to fsync temp file")?;

    // Atomic rename over the target
    tmp.persist(path)
        .with_context(|| format!("failed to persist temp file to {path:?}"))?;

    // fsync the parent directory so the new directory entry is durable
    std::fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .with_context(|| format!("failed to fsync parent directory {parent:?}"))?;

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
    fn embedding_cursor_is_monotonic_and_persists() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.last_embedding_cursor(), None);

        mgr.set_embedding_cursor("2026-06-15T10:00:00+00:00".to_string());
        assert_eq!(
            mgr.last_embedding_cursor(),
            Some("2026-06-15T10:00:00+00:00")
        );

        // An older timestamp must not move the cursor backward.
        mgr.set_embedding_cursor("2026-06-15T09:00:00+00:00".to_string());
        assert_eq!(
            mgr.last_embedding_cursor(),
            Some("2026-06-15T10:00:00+00:00")
        );

        // A newer one advances it, and it survives a save/load round-trip.
        mgr.set_embedding_cursor("2026-06-15T11:00:00+00:00".to_string());
        mgr.save().unwrap();
        let mgr2 = SyncStateManager::load(path).unwrap();
        assert_eq!(
            mgr2.last_embedding_cursor(),
            Some("2026-06-15T11:00:00+00:00")
        );
    }

    #[test]
    fn reset_cursors_clears_embedding_cursor_on_db_change() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path).unwrap();
        mgr.reset_cursors_if_db_changed("epoch-1"); // record the initial DB identity
        mgr.set_embedding_cursor("2026-06-15T10:00:00+00:00".to_string());

        // Same DB identity → cursor preserved.
        mgr.reset_cursors_if_db_changed("epoch-1");
        assert_eq!(
            mgr.last_embedding_cursor(),
            Some("2026-06-15T10:00:00+00:00")
        );

        // DB replaced → cursor wiped so a stale cursor can't skip the fresh DB's rows.
        mgr.reset_cursors_if_db_changed("epoch-2");
        assert_eq!(mgr.last_embedding_cursor(), None);
    }

    #[test]
    fn load_reads_existing_state_from_disk() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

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
    fn rel_cursor_is_monotonic_independent_and_persists() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.last_rel_cursor(), None);

        mgr.set_rel_cursor(368);
        assert_eq!(mgr.last_rel_cursor(), Some(368));
        mgr.set_rel_cursor(100); // stale/reordered — ignored (monotonic)
        assert_eq!(mgr.last_rel_cursor(), Some(368));
        mgr.set_rel_cursor(500);
        assert_eq!(mgr.last_rel_cursor(), Some(500));

        // Independent of the node cursor.
        mgr.set_sync_cursor(42);
        assert_eq!(mgr.last_sync_cursor(), Some(42));
        assert_eq!(mgr.last_rel_cursor(), Some(500));

        // Round-trips to disk; an older state file (no field) loads as None.
        mgr.save().unwrap();
        assert_eq!(
            SyncStateManager::load(path).unwrap().last_rel_cursor(),
            Some(500)
        );
    }

    #[test]
    fn db_epoch_change_resets_cursors() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path).unwrap();

        // First stamp: records the epoch, no advanced cursors to drop.
        assert!(!mgr.reset_cursors_if_db_changed("epoch-A"));
        // Same epoch again: no-op.
        mgr.set_sync_cursor(42);
        mgr.set_rel_cursor(99);
        assert!(!mgr.reset_cursors_if_db_changed("epoch-A"));
        assert_eq!(mgr.last_sync_cursor(), Some(42));
        assert_eq!(mgr.last_rel_cursor(), Some(99));

        // DB changed identity (reset without clearing state) → both cursors drop.
        assert!(mgr.reset_cursors_if_db_changed("epoch-B"));
        assert_eq!(mgr.last_sync_cursor(), None);
        assert_eq!(mgr.last_rel_cursor(), None);
        // Idempotent under the new epoch.
        assert!(!mgr.reset_cursors_if_db_changed("epoch-B"));
    }

    #[test]
    fn known_collections_round_trip_sorted_and_deduped() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(
            mgr.known_collections().is_empty(),
            "empty until first reconcile"
        );
        // Out of order + a duplicate → stored canonical (sorted, deduped).
        mgr.set_known_collections(vec!["c-b".into(), "c-a".into(), "c-b".into()]);
        assert_eq!(mgr.known_collections(), ["c-a", "c-b"]);
        mgr.save().unwrap();

        let mgr2 = SyncStateManager::load(path).unwrap();
        assert_eq!(
            mgr2.known_collections(),
            ["c-a", "c-b"],
            "persisted across load"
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

    #[test]
    fn cursor_monotonicity_enforced() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.set_sync_cursor(100);
        mgr.set_sync_cursor(50); // stale — must be ignored
        assert_eq!(mgr.last_sync_cursor(), Some(100));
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

    #[test]
    fn mark_synced_monotonicity_enforced() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_synced("node-1", 10);
        mgr.mark_synced("node-1", 5); // stale ack — must be ignored
        assert_eq!(
            mgr.get_node_state("node-1")
                .unwrap()
                .last_synced_cloud_version,
            10
        );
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

    #[test]
    fn error_node_id_stamped_on_record() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        // Error built without node_id context
        mgr.record_node_error("node-1", make_error());

        let stored = mgr
            .get_node_state("node-1")
            .unwrap()
            .last_error
            .as_ref()
            .unwrap();
        assert_eq!(
            stored.context.as_ref().and_then(|c| c.node_id.as_deref()),
            Some("node-1")
        );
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

        atomic_write(&path, b"{\"test\": true}").unwrap();

        assert!(path.exists(), "target file should exist");
        // NamedTempFile::persist removes the temp file on success;
        // verify no stale .tmp sibling was left behind
        let mut read_dir = std::fs::read_dir(dir.path()).unwrap();
        assert!(
            read_dir.all(|e| e.unwrap().file_name() == "state.json"),
            "unexpected files found alongside state.json"
        );
    }
}
