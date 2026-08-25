//! Sync state persistence — cursors, version maps, pending confirmations.
//!
//! Tracks which nodes have been synced, the last cloud change-stream cursor
//! position, and any nodes pending write confirmation after a partial failure.
//! State survives app restarts and drives the reconciliation sweep on reconnect.
//!
//! ## Storage split
//!
//! State is persisted across two on-disk stores with different cost/durability
//! profiles:
//!
//! * **Metadata** (cursors, epoch, membership set, bound identity) lives in a
//!   small JSON file written with `tempfile::NamedTempFile::persist` (write →
//!   `sync_all` → atomic rename → parent-dir fsync). It is tiny and genuinely
//!   needs the atomic-rename + fsync guarantee, so a crash at any point leaves
//!   either the old file intact or the fully-written new file — never a partial
//!   or zero-length cursor.
//!
//! * **Per-node sync state** (`node_id → NodeSyncState`) lives in an embedded
//!   SQLite table alongside the metadata file. A single node's update is an
//!   `O(1)` upsert of one row instead of a full rewrite of the whole node map,
//!   so per-node cost is independent of graph size. The table runs in WAL mode
//!   with `synchronous = NORMAL`: per-node writes append to the WAL without an
//!   fsync, which is crash-safe against process crashes; on a hard power loss a
//!   just-written mark may be lost, but the reconnect sweep re-derives it from
//!   the local/cloud version comparison and re-pushes it idempotently, so this
//!   is a bounded performance cost, not a correctness risk. Cursor/epoch
//!   durability is unaffected — those never live in the table.
//!
//! See `cloud-sync.md § Sync State Persistence` and `§ Reconciliation Sweep`.
//!
//! ## Daemon-wide state
//!
//! [`SyncStateManager`] is scoped per `(user, database)` — a cursor describes one
//! database. [`PersistedTenantLedger`] sits on a different axis: it is per *user*
//! and spans every database, because the credential it tracks (the keychain item
//! holding a tenant's rotating refresh token) is keyed by the user id and outlives
//! any one database's registration. It reuses the same atomic-write machinery.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use anyhow::Context;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::error::{NodeSyncState, SyncError};

/// The durability-critical sync metadata written to and read from the JSON file.
///
/// Per-node sync state does **not** live here — it is kept in the embedded
/// SQLite table (see [`SyncStateManager`]). Only the small, atomic-write-durable
/// metadata below is serialised to disk.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SyncStateData {
    /// Cursor position in the cloud change stream.
    ///
    /// `None` until the first full sync completes. The reconnect Phase 3 pull
    /// uses this value to fetch only changes since the last sync. The cursor
    /// only advances — `set_sync_cursor` enforces this invariant.
    pub last_sync_cursor: Option<u64>,

    /// Cursor for the `relationships` reconciliation sweep (T10).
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
    /// reconnect" approach.
    #[serde(default)]
    pub last_rel_cursor: Option<u64>,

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
    /// orphaned-edge shape). `reset_cursors_if_db_changed` clears both cursors
    /// when this changes, making the "wipe DB + state together" invariant
    /// load-bearing rather than a convention the harness happens to follow.
    #[serde(default)]
    pub db_epoch: Option<String>,

    /// This device's bound PersonNode id. Recorded **locally** when the
    /// daemon binds the local PersonNode to its Supabase identity, so the actor
    /// is identifiable across restarts without writing the (private) `supabase_uid`
    /// into the PersonNode's replicated `properties` — a person node in an open
    /// collection is readable by any tenant user, so the uid must not
    /// ride along there. The authoritative person↔uid mapping lives server-side in
    /// `auth_identities`; this is just the local "which person is me" pointer.
    #[serde(default)]
    pub bound_person_id: Option<String>,

    /// Node ids whose cloud delete was attempted and did not land (offline, a 5xx,
    /// any transport fault), kept until a retry lands it.
    ///
    /// A delete is the one local change the reconciliation sweep structurally cannot
    /// rediscover: `find_unsynced_nodes` walks the LOCAL node snapshot, and a deleted
    /// node is not in it. Without this outbox a delete that fails once is gone — the
    /// cloud row and every peer keep the node, and the next foreign edit re-creates
    /// it on the very device that deleted it. Durable (it rides the atomic-write
    /// metadata file) so the retry survives a restart, which is exactly the case a
    /// delete-while-offline lands in.
    #[serde(default)]
    pub pending_deletes: Vec<String>,

    /// The Supabase uid (`sub`) that `bound_person_id` was bound for. Lets the
    /// identity-bind step detect when a *different* user signs in on a device that
    /// resumed a prior user's persisted session: if the signed-in uid differs from
    /// this, the cached binding is stale and must be re-evaluated (cleared, then the
    /// new user's PersonNode created/adopted) rather than short-circuited by the
    /// `bound_person_id.is_some()` guard. The uid is non-authoritative here (RLS
    /// enforces access server-side); this is only a local "who was I bound for" tag.
    #[serde(default)]
    pub bound_uid: Option<String>,
}

/// Manages sync state persistence: cursor/epoch metadata to an atomic-write JSON
/// file, and per-node sync state to an embedded SQLite table beside it.
///
/// Loaded once at startup. Metadata mutations are held in memory and flushed to
/// the JSON file via `save()`. Per-node mutations update an in-memory map and are
/// flushed to the SQLite table (dirty rows only) by the same `save()` call, so a
/// single-node change never rewrites the whole map.
///
/// **Not thread-safe.** Intended to be owned by a single Tokio task. If
/// multi-task access is needed, wrap in a `Mutex<SyncStateManager>`.
pub struct SyncStateManager {
    /// Path of the atomic-write JSON metadata file.
    file_path: PathBuf,
    /// Open handle to the embedded per-node sync-state table.
    conn: Connection,
    /// Cursor/epoch/identity metadata (persisted to `file_path`).
    state: SyncStateData,
    /// In-memory per-node state, loaded from the table at startup and mirrored
    /// back to it on `save()`. Reads serve from here; writes mark rows dirty.
    nodes: HashMap<String, NodeSyncState>,
    /// Node ids mutated since the last flush — upserted into the table on `save`.
    dirty: HashSet<String>,
    /// Node ids removed since the last flush — deleted from the table on `save`.
    removed: HashSet<String>,
    /// Whether a realtime pull gap is currently open — see [`Self::open_pull_gap`].
    /// While set, `advance_live_cursor` is suppressed.
    pull_gap_open: bool,
    /// Generation of the most recently opened pull gap. Bumped on every open so a
    /// catch-up that started before a newer gap cannot close it.
    ///
    /// Deliberately **in-memory only**. The freeze exists to stop the persisted
    /// cursor from over-claiming, so on restart the persisted cursor is by
    /// construction at or below the gap floor and the startup catch-up replays from
    /// there — a persisted freeze flag would add nothing but a way to get stuck.
    pull_gap_generation: u64,
}

impl SyncStateManager {
    /// Load sync state from `file_path` (and its sibling per-node table).
    ///
    /// If the metadata file does not exist, returns a manager with empty state
    /// (first run). Returns an error only if a store exists but cannot be opened
    /// or parsed.
    pub fn load(file_path: PathBuf) -> Result<Self, anyhow::Error> {
        let db_path = node_table_path(&file_path);
        let conn = open_node_table(&db_path)?;
        let nodes = read_node_table(&conn)?;

        let state = if file_path.exists() {
            let raw = std::fs::read_to_string(&file_path)
                .with_context(|| format!("failed to read sync state from {file_path:?}"))?;
            serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse sync state from {file_path:?}"))?
        } else {
            SyncStateData::default()
        };

        Ok(Self {
            file_path,
            conn,
            state,
            nodes,
            dirty: HashSet::new(),
            removed: HashSet::new(),
            pull_gap_open: false,
            pull_gap_generation: 0,
        })
    }

    /// Persist the current in-memory state to disk.
    ///
    /// Writes the metadata to the JSON file atomically (write → fsync → rename →
    /// fsync parent) for durability against both process and hard-crash
    /// scenarios, then flushes any dirty/removed per-node rows to the embedded
    /// table. Only rows changed since the last flush are touched — the whole node
    /// map is never re-serialised.
    pub fn save(&mut self) -> Result<(), anyhow::Error> {
        let json =
            serde_json::to_string_pretty(&self.state).context("failed to serialise sync state")?;
        atomic_write(&self.file_path, json.as_bytes())
            .with_context(|| format!("failed to write sync state to {:?}", self.file_path))?;
        self.flush_node_table()
            .with_context(|| format!("failed to flush node sync state for {:?}", self.file_path))
    }

    /// Flush dirty upserts and pending deletes to the per-node table in one
    /// transaction. No-op when nothing changed since the last flush.
    fn flush_node_table(&mut self) -> Result<(), anyhow::Error> {
        if self.dirty.is_empty() && self.removed.is_empty() {
            return Ok(());
        }

        let tx = self
            .conn
            .transaction()
            .context("failed to begin node-state transaction")?;

        for id in &self.removed {
            tx.execute(
                "DELETE FROM node_sync_state WHERE node_id = ?1",
                params![id],
            )
            .context("failed to delete node sync state row")?;
        }

        for id in &self.dirty {
            if let Some(node) = self.nodes.get(id) {
                let last_error = node
                    .last_error
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .context("failed to serialise node last_error")?;
                tx.execute(
                    "INSERT INTO node_sync_state \
                        (node_id, last_synced_cloud_version, pending_confirmation, \
                         idempotency_key, last_error) \
                     VALUES (?1, ?2, ?3, ?4, ?5) \
                     ON CONFLICT(node_id) DO UPDATE SET \
                        last_synced_cloud_version = excluded.last_synced_cloud_version, \
                        pending_confirmation      = excluded.pending_confirmation, \
                        idempotency_key           = excluded.idempotency_key, \
                        last_error                = excluded.last_error",
                    params![
                        node.node_id,
                        node.last_synced_cloud_version as i64,
                        node.pending_confirmation.map(|v| v as i64),
                        node.idempotency_key,
                        last_error,
                    ],
                )
                .context("failed to upsert node sync state row")?;
            }
        }

        tx.commit()
            .context("failed to commit node-state transaction")?;
        self.dirty.clear();
        self.removed.clear();
        Ok(())
    }

    /// Queue `node_id`'s row for upsert on the next flush (and cancel any pending
    /// delete of it).
    fn mark_dirty(&mut self, node_id: &str) {
        self.removed.remove(node_id);
        self.dirty.insert(node_id.to_owned());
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

    // ── Realtime pull gap ─────────────────────────────────────────────────────

    /// Open a realtime pull gap and return its generation.
    ///
    /// Supabase Realtime delivers only rows committed while a channel is
    /// subscribed, so every transport reconnect and every token-rotation
    /// leave+re-join leaves a window of cloud writes undelivered. While a gap is
    /// open the LIVE apply path must not advance the node cursor
    /// ([`Self::advance_live_cursor`] no-ops): the first change delivered *after*
    /// the gap carries a HIGHER `sync_seq` than the rows missed *inside* it, so
    /// letting it advance the watermark would push the cursor past those rows and
    /// the `sync_seq > cursor` catch-up replay could never fetch them again — they
    /// would be unreachable for good.
    ///
    /// The generation is bumped on every open, so a gap that opens while a catch-up
    /// is already running is not closed by that (now stale) catch-up: the freeze
    /// holds until a replay that started *after* the newer gap completes.
    pub fn open_pull_gap(&mut self) -> u64 {
        self.pull_gap_generation += 1;
        self.pull_gap_open = true;
        self.pull_gap_generation
    }

    /// Generation of the open pull gap, or `None` when the live cursor is free to
    /// advance. A catch-up reads this BEFORE reading the cursor, and passes it back
    /// to [`Self::close_pull_gap`] once the replayed window is durable.
    pub fn pull_gap(&self) -> Option<u64> {
        self.pull_gap_open.then_some(self.pull_gap_generation)
    }

    /// Release the freeze for the gap identified by `generation`, letting the live
    /// path advance the cursor again. Returns `false` — leaving the freeze in place
    /// — when a newer gap has opened since, because that window has not been
    /// replayed yet.
    pub fn close_pull_gap(&mut self, generation: u64) -> bool {
        if self.pull_gap_open && self.pull_gap_generation == generation {
            self.pull_gap_open = false;
            return true;
        }
        false
    }

    /// Advance the cursor from a LIVE realtime apply.
    ///
    /// Same monotonic advance as [`Self::set_sync_cursor`], except it is suppressed
    /// while a pull gap is open — a live row observed after a subscription
    /// interruption proves nothing about the rows the interruption swallowed.
    /// The catch-up replay uses `set_sync_cursor` directly: it *has* fetched the
    /// whole window, so its advance is authoritative and unaffected by the freeze.
    /// Returns whether the cursor actually moved.
    pub fn advance_live_cursor(&mut self, cursor: u64) -> bool {
        if self.pull_gap_open {
            return false;
        }
        let before = self.state.last_sync_cursor;
        self.set_sync_cursor(cursor);
        self.state.last_sync_cursor != before
    }

    /// Return the last recorded `relationships` sweep cursor, if any (T10).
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

    /// Clear both sync cursors when the underlying DB has changed identity (was
    /// reset or replaced), so a stale advanced cursor can't skip rows the fresh DB
    /// never received. `db_epoch` is a stable per-DB stamp (the DB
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
        self.state.db_epoch = Some(db_epoch.to_string());
        dropped
    }

    /// This device's bound PersonNode id, if the identity bind has completed.
    pub fn bound_person_id(&self) -> Option<&str> {
        self.state.bound_person_id.as_deref()
    }

    /// The Supabase uid the current `bound_person_id` was bound for, if any. Used to
    /// detect a different user signing in on a device that resumed a prior session.
    pub fn bound_uid(&self) -> Option<&str> {
        self.state.bound_uid.as_deref()
    }

    /// Record this device's bound PersonNode id (and the Supabase uid it was bound
    /// for) after the identity bind lands. The uid lets a later sign-in tell whether
    /// the cached binding belongs to the current user or a previous one.
    pub fn set_bound_person_id(&mut self, person_node_id: &str, uid: &str) {
        self.state.bound_person_id = Some(person_node_id.to_string());
        self.state.bound_uid = Some(uid.to_string());
    }

    /// Clear the bound PersonNode id (and its uid), returning the device to the
    /// un-provisioned identity state (S1 invariant 3 — complete sign-out, and
    /// the stale-session re-evaluation). Without this a later sign-in by a
    /// *different* user would be short-circuited by `ensure_identity_bound`'s
    /// `bound_person_id().is_some()` guard and the device would stay identified as
    /// the previous user's PersonNode. Caller persists via `save`.
    pub fn clear_bound_person_id(&mut self) {
        self.state.bound_person_id = None;
        self.state.bound_uid = None;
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

    // ── Pending cloud deletes ─────────────────────────────────────────────────

    /// Park `node_id`'s cloud delete for retry after a failed attempt.
    ///
    /// Idempotent: re-parking an id already queued is a no-op, so a delete that
    /// fails on several passes is queued once. Held in memory until [`save`] —
    /// callers park a delete and persist in one step, since the whole point of the
    /// entry is to outlive the process that failed to send it.
    ///
    /// [`save`]: Self::save
    pub fn mark_pending_delete(&mut self, node_id: &str) {
        if !self.state.pending_deletes.iter().any(|id| id == node_id) {
            self.state.pending_deletes.push(node_id.to_owned());
        }
    }

    /// Drop `node_id` from the pending-delete outbox — the cloud row is a tombstone
    /// (or was never there), so nothing more is owed for it.
    pub fn clear_pending_delete(&mut self, node_id: &str) {
        self.state.pending_deletes.retain(|id| id != node_id);
    }

    /// Node ids still owed a cloud delete, oldest first.
    pub fn pending_deletes(&self) -> &[String] {
        &self.state.pending_deletes
    }

    // ── Per-node state ────────────────────────────────────────────────────────

    /// Return the sync state for `node_id`, if tracked.
    pub fn get_node_state(&self, node_id: &str) -> Option<&NodeSyncState> {
        self.nodes.get(node_id)
    }

    /// Record a successful push: advance the synced version and clear transient
    /// fields (`pending_confirmation`, `last_error`).
    ///
    /// Enforces monotonicity: only updates if `cloud_version >=` the currently
    /// stored synced version, guarding against late-arriving or reordered acks.
    pub fn mark_synced(&mut self, node_id: &str, cloud_version: u64) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        if cloud_version >= entry.last_synced_cloud_version {
            entry.last_synced_cloud_version = cloud_version;
            entry.pending_confirmation = None;
            entry.last_error = None;
        }
        self.mark_dirty(node_id);
    }

    /// Mark a node as pending write confirmation.
    ///
    /// Called after sending a write to cloud before the acknowledgement arrives.
    /// The reconciliation sweep uses this to retry partial writes on reconnect.
    pub fn mark_pending_confirmation(&mut self, node_id: &str, expected_version: u64) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        entry.pending_confirmation = Some(expected_version);
        self.mark_dirty(node_id);
    }

    /// Clear the pending-confirmation flag (write confirmed or abandoned).
    pub fn clear_pending_confirmation(&mut self, node_id: &str) {
        if let Some(entry) = self.nodes.get_mut(node_id) {
            entry.pending_confirmation = None;
            self.mark_dirty(node_id);
        }
    }

    /// Store the last error encountered for a node (for debugging and UI).
    ///
    /// The error's `node_id` context is stamped to `node_id` regardless of how
    /// the caller constructed the error.
    pub fn record_node_error(&mut self, node_id: &str, error: SyncError) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        entry.last_error = Some(error.with_node_id(node_id));
        self.mark_dirty(node_id);
    }

    /// Clear the stored error after a successful retry.
    pub fn clear_node_error(&mut self, node_id: &str) {
        if let Some(entry) = self.nodes.get_mut(node_id) {
            entry.last_error = None;
            self.mark_dirty(node_id);
        }
    }

    /// Set an idempotency key for a non-idempotent operation on a node.
    pub fn set_idempotency_key(&mut self, node_id: &str, key: String) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        entry.idempotency_key = Some(key);
        self.mark_dirty(node_id);
    }

    /// Remove a node's sync state entirely (node was deleted).
    pub fn remove_node(&mut self, node_id: &str) {
        self.nodes.remove(node_id);
        self.dirty.remove(node_id);
        self.removed.insert(node_id.to_owned());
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
        self.nodes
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
                    .nodes
                    .get(*id)
                    .map(|n| n.last_synced_cloud_version)
                    .unwrap_or(0);
                local_v > synced_v
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Return a read-only reference to the sync metadata (cursors, epoch,
    /// membership set, bound identity). Per-node state is not part of this view —
    /// use [`get_node_state`](Self::get_node_state) for that.
    pub fn data(&self) -> &SyncStateData {
        &self.state
    }
}

/// The on-disk shape of [`PersistedTenantLedger`].
#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedTenantLedgerData {
    /// Tenant schemas this daemon has started a cloud-sync session for. A
    /// `BTreeSet` so the file is canonical (sorted, deduplicated) and two runs
    /// that recorded the same tenants produce byte-identical content.
    #[serde(default)]
    tenant_schemas: BTreeSet<String>,
}

/// Durable, daemon-wide record of the tenant schemas this user's daemon has
/// started a cloud-sync session for — i.e. the tenants whose OS-keychain item may
/// hold a rotating refresh token.
///
/// # Why the live enumeration is not enough
///
/// A session persists its refresh token under its *own* tenant's keychain service,
/// and sign-out has to destroy every one of them. Sign-out can otherwise only reach
/// a tenant while something still **names** it: the boot config's schema, the set of
/// sessions started in this process, the live session, or a registered database's
/// bound-tenant mirror. Two ordinary, error-free user actions erase the last name —
/// unbinding a database (which clears both the authoritative binding and the
/// registry mirror) and dropping a database from the registry (which removes the
/// entry while leaving the file, and its binding, on disk). After a restart the
/// in-process set is empty too, so the tenant's credential survives sign-out and
/// re-adding or re-binding that database silently resumes the signed-out account.
///
/// A database becoming un-nameable *is* the failure mode, so the fix cannot be a
/// better enumeration of what is nameable. This ledger is the one name that does not
/// disappear: written when a session starts, pruned only once that tenant's
/// credential has actually been destroyed.
///
/// # Fail-open
///
/// Every failure mode leaves the ledger *smaller*, never blocking. A missing,
/// unreadable, or corrupt file loads as an empty ledger, and a write error is
/// returned for the caller to log rather than to abort on. The ledger only ever
/// *adds* tenants to a sign-out that still runs its live enumeration, and no other
/// decision consults it — so treating a ledger fault as a reason to refuse a
/// sign-out or a session start would trade a credential-cleanup gap for a user who
/// can neither sign out nor sync.
///
/// # Concurrency
///
/// One file per user id, rewritten whole under [`atomic_write`], so a crash or a
/// concurrent reader sees either the previous content or the new one — never a
/// truncated file, which would silently under-report tenants.
///
/// It assumes one daemon per user id, and does not enforce it. That is the same
/// assumption the tenant-scoped keychain item already makes: two daemons sharing a
/// user id resolve to the same item and clobber each other's refresh token, so they
/// are not a supported configuration to begin with.
pub struct PersistedTenantLedger {
    /// Path of the atomic-write JSON file backing this ledger.
    path: PathBuf,
    /// The recorded tenant schemas, mirrored to `path` on every mutation.
    schemas: BTreeSet<String>,
}

impl PersistedTenantLedger {
    /// Load the ledger at `path`, or an empty one when it does not exist yet.
    ///
    /// Infallible by design (see the fail-open note on the type): an unreadable or
    /// corrupt file is reported through `tracing` and yields an empty ledger, which
    /// degrades sign-out to exactly the live enumeration it had before rather than
    /// failing the call. The next mutation rewrites the file, so a corrupt ledger
    /// heals itself.
    pub fn load(path: PathBuf) -> Self {
        let schemas = match std::fs::read_to_string(&path) {
            Ok(raw) => match serde_json::from_str::<PersistedTenantLedgerData>(&raw) {
                Ok(data) => data.tenant_schemas,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        path = %path.display(),
                        "persisted-tenant ledger is corrupt — continuing with an empty one; \
                         sign-out falls back to the tenants it can still name"
                    );
                    BTreeSet::new()
                }
            },
            // Absent is the ordinary first-run state, not a fault.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeSet::new(),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    path = %path.display(),
                    "persisted-tenant ledger could not be read — continuing with an empty one"
                );
                BTreeSet::new()
            }
        };
        Self { path, schemas }
    }

    /// The recorded tenant schemas.
    pub fn schemas(&self) -> &BTreeSet<String> {
        &self.schemas
    }

    /// Record that a cloud-sync session has started for `schema`, so a later
    /// sign-out can destroy its keychain item even after nothing else names it.
    ///
    /// Recorded when the session *starts* rather than when a token is first
    /// persisted: the write happens on a refresh task the caller does not observe,
    /// and over-inclusion is free — deleting an absent keychain item is a no-op,
    /// while under-inclusion is the bug this exists to prevent. An empty schema
    /// (a local-only database) is ignored, and re-recording a known tenant does not
    /// touch the disk.
    ///
    /// Returns the write error for the caller to log; a session must start whether
    /// or not this file could be written.
    pub fn record(&mut self, schema: &str) -> Result<(), anyhow::Error> {
        if schema.is_empty() || !self.schemas.insert(schema.to_owned()) {
            return Ok(());
        }
        self.save()
    }

    /// Drop `schemas` from the ledger.
    ///
    /// Call it with exactly the tenants whose persisted session was **provably**
    /// destroyed. A tenant whose delete failed still holds a live credential, so it
    /// has to stay recorded for the next sign-out to retry — that is the whole
    /// reason this takes an explicit list instead of clearing everything.
    ///
    /// Returns the write error for the caller to log. A failed prune is harmless:
    /// the stale entry only costs a redundant delete of an already-absent item on
    /// the next sign-out.
    pub fn forget(&mut self, schemas: &[String]) -> Result<(), anyhow::Error> {
        let before = self.schemas.len();
        for schema in schemas {
            self.schemas.remove(schema);
        }
        if self.schemas.len() == before {
            return Ok(());
        }
        self.save()
    }

    /// Mirror the in-memory set to disk with the same atomic-write durability the
    /// cursor metadata gets — a crash mid-write must never leave a truncated ledger,
    /// since a half-written one would silently under-report tenants.
    fn save(&self) -> Result<(), anyhow::Error> {
        let data = PersistedTenantLedgerData {
            tenant_schemas: self.schemas.clone(),
        };
        let json = serde_json::to_string_pretty(&data)
            .context("failed to serialise the persisted-tenant ledger")?;
        atomic_write(&self.path, json.as_bytes())
            .with_context(|| format!("failed to write persisted-tenant ledger to {:?}", self.path))
    }
}

/// Path of the embedded per-node table for a given metadata file path.
///
/// `.../sync_state.json` → `.../sync_state.db`. A path without an extension gets
/// `.db` appended. The table lives beside the metadata file so the two stores
/// share a directory and lifecycle.
fn node_table_path(file_path: &Path) -> PathBuf {
    file_path.with_extension("db")
}

/// Open (creating if absent) the per-node sync-state table.
fn open_node_table(db_path: &Path) -> Result<Connection, anyhow::Error> {
    let conn = Connection::open(db_path)
        .with_context(|| format!("failed to open node-state DB at {db_path:?}"))?;
    // WAL keeps per-node writes cheap (append, no full-file rewrite) and crash-safe
    // against process crashes; NORMAL avoids an fsync on every commit. A just-written
    // mark lost on hard power loss is re-derived by the reconnect sweep and re-pushed
    // idempotently, so it is a bounded perf cost, not a correctness risk.
    conn.pragma_update(None, "journal_mode", "WAL")
        .context("failed to enable WAL journal mode")?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .context("failed to set synchronous=NORMAL")?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS node_sync_state (
            node_id                   TEXT PRIMARY KEY,
            last_synced_cloud_version INTEGER NOT NULL,
            pending_confirmation      INTEGER,
            idempotency_key           TEXT,
            last_error                TEXT
        )",
    )
    .context("failed to create node_sync_state table")?;
    Ok(conn)
}

/// Read the whole per-node table into memory (called once at startup).
fn read_node_table(conn: &Connection) -> Result<HashMap<String, NodeSyncState>, anyhow::Error> {
    let mut stmt = conn
        .prepare(
            "SELECT node_id, last_synced_cloud_version, pending_confirmation, \
                    idempotency_key, last_error \
             FROM node_sync_state",
        )
        .context("failed to prepare node_sync_state read")?;

    let rows = stmt
        .query_map([], |row| {
            let node_id: String = row.get(0)?;
            let last_synced_cloud_version: i64 = row.get(1)?;
            let pending_confirmation: Option<i64> = row.get(2)?;
            let idempotency_key: Option<String> = row.get(3)?;
            let last_error_json: Option<String> = row.get(4)?;
            Ok((
                node_id,
                last_synced_cloud_version,
                pending_confirmation,
                idempotency_key,
                last_error_json,
            ))
        })
        .context("failed to query node_sync_state")?;

    let mut nodes = HashMap::new();
    for row in rows {
        let (node_id, version, pending, idempotency_key, last_error_json) =
            row.context("failed to read node_sync_state row")?;
        let last_error = last_error_json
            .map(|json| serde_json::from_str::<SyncError>(&json))
            .transpose()
            .context("failed to deserialise node last_error")?;
        nodes.insert(
            node_id.clone(),
            NodeSyncState {
                node_id,
                last_synced_cloud_version: version as u64,
                pending_confirmation: pending.map(|v| v as u64),
                idempotency_key,
                last_error,
            },
        );
    }
    Ok(nodes)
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
        assert!(mgr.get_node_state("anything").is_none());
        assert!(mgr.data().last_full_sync.is_none());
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

    #[test]
    fn node_state_error_round_trips_through_table() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.record_node_error("node-e", make_error());
        mgr.set_idempotency_key("node-e", "op-key-1".to_owned());
        mgr.save().unwrap();

        let mgr2 = SyncStateManager::load(path).unwrap();
        let node = mgr2.get_node_state("node-e").unwrap();
        assert!(node.last_error.is_some());
        assert_eq!(node.idempotency_key.as_deref(), Some("op-key-1"));
        assert_eq!(
            node.last_error
                .as_ref()
                .and_then(|e| e.context.as_ref())
                .and_then(|c| c.node_id.as_deref()),
            Some("node-e")
        );
    }

    #[test]
    fn removed_node_is_deleted_from_table_across_reload() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("node-keep", 1);
        mgr.mark_synced("node-drop", 1);
        mgr.save().unwrap();

        mgr.remove_node("node-drop");
        mgr.save().unwrap();

        let mgr2 = SyncStateManager::load(path).unwrap();
        assert!(mgr2.get_node_state("node-keep").is_some());
        assert!(
            mgr2.get_node_state("node-drop").is_none(),
            "removed node must not survive reload"
        );
    }

    // ── per-node update cost is independent of graph size ──────────────────────

    #[test]
    fn per_node_update_cost_is_independent_of_graph_size() {
        // Build a large graph and a small graph in separate stores.
        let big_dir = tempdir().unwrap();
        let big_path = big_dir.path().join("sync_state.json");
        let mut big = SyncStateManager::load(big_path.clone()).unwrap();
        for i in 0..5_000 {
            big.mark_synced(&format!("node-{i}"), 1);
        }
        big.save().unwrap();

        let small_dir = tempdir().unwrap();
        let small_path = small_dir.path().join("sync_state.json");
        let mut small = SyncStateManager::load(small_path.clone()).unwrap();
        for i in 0..5 {
            small.mark_synced(&format!("node-{i}"), 1);
        }
        small.save().unwrap();

        // The atomic-write metadata blob no longer carries the node map, so its
        // on-disk size is identical regardless of node count — a single-node
        // update can never rewrite an O(N) blob.
        let big_meta_len = std::fs::metadata(&big_path).unwrap().len();
        let small_meta_len = std::fs::metadata(&small_path).unwrap().len();
        assert_eq!(
            big_meta_len, small_meta_len,
            "metadata blob size must not grow with the node count"
        );
        assert!(
            !std::fs::read_to_string(&big_path)
                .unwrap()
                .contains("node-"),
            "node ids must not appear in the metadata blob"
        );

        // A single-node update over the 5_000-node graph queues exactly one row
        // to flush — O(1), independent of the graph already present.
        let mut mgr = SyncStateManager::load(big_path).unwrap();
        assert_eq!(mgr.dirty.len(), 0, "clean after load");
        mgr.mark_synced("node-0", 2);
        assert_eq!(
            mgr.dirty.len(),
            1,
            "one node update must touch exactly one row"
        );
        assert_eq!(mgr.removed.len(), 0);
        mgr.save().unwrap();
        assert_eq!(mgr.dirty.len(), 0, "flush clears the dirty set");
    }

    // ── cursor ────────────────────────────────────────────────────────────────

    /// REGRESSION (pull gap): while a realtime subscription gap is open, a LIVE
    /// change must not move the node cursor.
    ///
    /// This is the data-loss shape: peer edits node X (seq 100) while this device's
    /// socket is down; the socket silently re-joins without replaying, then the peer
    /// edits node Y (seq 101) which IS delivered live. If Y's apply advanced the
    /// cursor to 101, X's row at 100 drops below the watermark and no future
    /// `sync_seq > cursor` replay can ever fetch it — X is stale forever.
    #[test]
    fn a_live_change_cannot_advance_the_cursor_across_an_open_pull_gap() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        // Caught up through seq 99 while the subscription was covering everything.
        assert!(mgr.advance_live_cursor(99), "live advance while covered");
        assert_eq!(mgr.last_sync_cursor(), Some(99));

        // Socket drops (or the channels are left for a token rotation). Node X is
        // edited on cloud at seq 100 during the gap — never broadcast to us.
        let generation = mgr.open_pull_gap();
        assert_eq!(mgr.pull_gap(), Some(generation));

        // Re-joined; node Y at seq 101 arrives live and applies fine.
        assert!(
            !mgr.advance_live_cursor(101),
            "a live row must not move the watermark across an unreplayed gap"
        );
        assert_eq!(
            mgr.last_sync_cursor(),
            Some(99),
            "seq 100 must stay ABOVE the cursor so the catch-up replay still sees it"
        );

        // The catch-up replay fetched the window, so ITS advance is authoritative
        // and releases the freeze.
        mgr.set_sync_cursor(101);
        assert!(mgr.close_pull_gap(generation));
        assert_eq!(mgr.pull_gap(), None);
        assert!(
            mgr.advance_live_cursor(102),
            "live advance resumes after replay"
        );
        assert_eq!(mgr.last_sync_cursor(), Some(102));
    }

    /// A gap that opens while a catch-up is mid-flight must NOT be closed by that
    /// catch-up: it replayed up to a watermark taken before the newer gap existed,
    /// so releasing the freeze would let a live row jump the newer window.
    #[test]
    fn a_newer_pull_gap_survives_an_older_catch_ups_release() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        let first = mgr.open_pull_gap();
        // A second interruption lands while the first catch-up is still running.
        let second = mgr.open_pull_gap();
        assert_ne!(first, second, "each gap gets its own generation");

        assert!(
            !mgr.close_pull_gap(first),
            "the in-flight catch-up must not release a gap it never replayed"
        );
        assert_eq!(mgr.pull_gap(), Some(second), "the freeze holds");
        assert!(!mgr.advance_live_cursor(500));

        // The catch-up started after the second gap does release it.
        assert!(mgr.close_pull_gap(second));
        assert!(mgr.advance_live_cursor(500));
    }

    /// The freeze is in-memory only, and safely so: it exists to stop the PERSISTED
    /// cursor from over-claiming, so a reload always resumes at or below the gap
    /// floor and the startup catch-up replays forward from there.
    #[test]
    fn a_frozen_cursor_reloads_below_the_gap_floor() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.advance_live_cursor(99);
        mgr.open_pull_gap();
        mgr.advance_live_cursor(101); // suppressed
        mgr.save().unwrap();

        let reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(
            reloaded.last_sync_cursor(),
            Some(99),
            "the persisted cursor never claims the unreplayed window"
        );
        assert_eq!(
            reloaded.pull_gap(),
            None,
            "a fresh process starts unfrozen — its startup catch-up replays from 99"
        );
    }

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

    // ── pending deletes ───────────────────────────────────────────────────────

    /// The pending-delete outbox is the ONLY record that a cloud delete is owed:
    /// `find_unsynced_nodes` walks the local node snapshot, and a deleted node is
    /// not in it. So it has to be idempotent (a delete retried over several passes
    /// is queued once) and it has to survive the process that failed to send it.
    #[test]
    fn pending_deletes_are_deduped_cleared_and_persisted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.pending_deletes().is_empty());

        mgr.mark_pending_delete("node-a");
        mgr.mark_pending_delete("node-b");
        mgr.mark_pending_delete("node-a"); // re-parked after a second failure
        assert_eq!(mgr.pending_deletes(), ["node-a", "node-b"]);

        mgr.clear_pending_delete("node-a");
        assert_eq!(mgr.pending_deletes(), ["node-b"]);
        // Clearing an id that was never queued is a no-op, not a panic.
        mgr.clear_pending_delete("node-z");
        assert_eq!(mgr.pending_deletes(), ["node-b"]);

        mgr.save().unwrap();
        let reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(
            reloaded.pending_deletes(),
            ["node-b"],
            "a delete owed at shutdown is still owed on the next start"
        );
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

    // ── persisted-tenant ledger ───────────────────────────────────────────────

    /// The ledger's whole purpose is to outlive the process: a tenant recorded by
    /// one run must be readable by the next, because that is the run in which
    /// nothing else can name it any more.
    #[test]
    fn recorded_tenants_survive_a_reload() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("tenants.json");

        let mut ledger = PersistedTenantLedger::load(path.clone());
        assert!(ledger.schemas().is_empty(), "first run starts empty");
        ledger.record("tenant_b").unwrap();
        ledger.record("tenant_a").unwrap();
        // Re-recording a known tenant is a no-op, not a duplicate.
        ledger.record("tenant_a").unwrap();
        // A local-only database carries no tenant — nothing to record.
        ledger.record("").unwrap();

        let reloaded = PersistedTenantLedger::load(path);
        assert_eq!(
            reloaded
                .schemas()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["tenant_a", "tenant_b"],
            "the next daemon run sees every tenant an earlier one started a session for"
        );
    }

    /// Pruning is scoped to what was provably destroyed: a tenant whose keychain
    /// delete failed still holds a live credential and must stay recorded, or the
    /// next sign-out would have nothing left to retry against.
    #[test]
    fn forget_drops_only_the_named_tenants_and_persists() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("tenants.json");

        let mut ledger = PersistedTenantLedger::load(path.clone());
        for schema in ["tenant_a", "tenant_b", "tenant_c"] {
            ledger.record(schema).unwrap();
        }

        ledger
            .forget(&["tenant_a".to_string(), "tenant_c".to_string()])
            .unwrap();
        // Forgetting an unrecorded tenant is a no-op, not an error.
        ledger.forget(&["tenant_never_seen".to_string()]).unwrap();

        let reloaded = PersistedTenantLedger::load(path);
        assert_eq!(
            reloaded
                .schemas()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["tenant_b"],
            "the tenant that was not cleared stays recorded across the restart"
        );
    }

    /// FAIL-OPEN: a corrupt or unreadable ledger must degrade to an empty one, never
    /// to an error. Sign-out and session start both consult it, and neither may be
    /// blocked by a damaged bookkeeping file — that would trade a credential-cleanup
    /// gap for a user who can neither sign out nor sync. The next write heals it.
    #[test]
    fn a_corrupt_ledger_loads_empty_and_heals_on_the_next_write() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("tenants.json");
        std::fs::write(&path, b"}{ not json").unwrap();

        let mut ledger = PersistedTenantLedger::load(path.clone());
        assert!(
            ledger.schemas().is_empty(),
            "a corrupt ledger reads as empty rather than failing the caller"
        );

        ledger.record("tenant_a").expect("recording still works");
        assert_eq!(
            PersistedTenantLedger::load(path)
                .schemas()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["tenant_a"],
            "the corrupt file is replaced, not appended to"
        );
    }

    /// FAIL-OPEN, write half: an unwritable ledger surfaces the error to the caller
    /// (which logs and continues) instead of panicking, and the in-memory set still
    /// carries the tenant for the rest of this process's life.
    #[test]
    fn an_unwritable_ledger_reports_the_error_without_losing_the_in_memory_record() {
        let dir = tempdir().unwrap();
        // No such directory → the atomic write cannot even create its temp file.
        let path = dir.path().join("missing-dir").join("tenants.json");

        let mut ledger = PersistedTenantLedger::load(path);
        assert!(
            ledger.schemas().is_empty(),
            "an absent ledger is the ordinary first-run state"
        );
        assert!(
            ledger.record("tenant_a").is_err(),
            "the write failure is reported, not swallowed"
        );
        assert!(
            ledger.schemas().contains("tenant_a"),
            "this process still knows the tenant even though the file could not be written"
        );
    }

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
