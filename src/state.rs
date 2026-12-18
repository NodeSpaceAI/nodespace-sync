//! Sync state persistence — cursors, version maps, the pending-delete outbox.
//!
//! Tracks which nodes have been synced, the last cloud change-stream cursor
//! position, and the deletes the cloud still owes.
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
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::chat_policy::ChatSyncSetting;
use crate::error::NodeSyncState;

/// The durability-critical sync metadata written to and read from the JSON file.
///
/// Per-node sync state does **not** live here — it is kept in the embedded
/// SQLite table (see [`SyncStateManager`]). Only the small, atomic-write-durable
/// metadata below is serialised to disk.
/// A pulled row set aside because core refused one of its keys (see
/// [`SyncStateData::parked_rows`]).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ParkedRow {
    /// The cloud row exactly as it arrived (a serialized `SupabaseNode`).
    pub row: serde_json::Value,
    /// Why core refused it, for the person who has to declare the field.
    pub reason: String,
    /// The row's cloud version: an older pulled row never replaces a newer parked one, and a
    /// successful apply of an older row never releases a newer one.
    #[serde(default)]
    pub version: i64,
    /// Did the node exist on this device when the row was parked? A parked entry whose node
    /// is gone from the device at retry time was deleted here: it is dropped, not resurrected.
    #[serde(default)]
    pub existed_locally: bool,
    /// The undeclared field core refused (a plain identifier, or empty when it could not be
    /// read) and the node type it was refused on, for the status text that tells the person
    /// what to declare.
    #[serde(default)]
    pub field: String,
    #[serde(default)]
    pub node_type: String,
}

/// What a parked row's reason starts with when core refused the row itself (it breaks a rule
/// of its type, or could not be applied after repeated tries), as opposed to waiting for a
/// field to be declared. The status pill then names the refusal instead of asking for a field.
pub const REFUSED_PREFIX: &str = "refused: ";

/// What a parked row's reason starts with when the row is held, not refused: a comment or a
/// reply that waits for the link that places it (a comment's `comment_on`, a reply's `reply_to`),
/// which arrives in a later pull or, for a comment on a node this device cannot read, never.
/// Such a row is not a problem to show: it applies when its link arrives, and the status text
/// leaves it out.
pub const HELD_FOR_LINK_PREFIX: &str = "held for its link: ";

/// What a parked row's reason starts with when a comment or reply is held because the
/// workspace has recorded no author for it (a row written before the workspace recorded
/// authors, until the owner fills them in). The status text counts these on their own.
pub const HELD_FOR_AUTHOR_PREFIX: &str = "held for its author: ";

/// Whether a parked row's reason says it is held (a comment or reply waiting for its link or
/// its author) rather than refused or waiting for a field. Held rows have their own limits
/// ([`MAX_HELD_ROWS`], [`MAX_HELD_BYTES`]) and never stop a pull.
pub fn is_held_reason(reason: &str) -> bool {
    reason.starts_with(HELD_FOR_LINK_PREFIX) || reason.starts_with(HELD_FOR_AUTHOR_PREFIX)
}

/// The most held rows (see [`is_held_reason`]) kept at once, apart from [`MAX_PARKED_ROWS`].
/// A comment on a node this device cannot read is held for good, so the held rows can only
/// grow: past this, the held row oldest in the workspace (lowest `sync_seq`) is dropped to
/// make room, and the pull goes on.
pub const MAX_HELD_ROWS: usize = 5000;

/// The most bytes of held rows in all, apart from [`MAX_PARKED_BYTES`]; past it the oldest held
/// rows are dropped as for [`MAX_HELD_ROWS`].
pub const MAX_HELD_BYTES: usize = 32 * 1024 * 1024;

/// The most rows that may wait parked. More is refused (the pull halts, loudly, with the field
/// names in the log and on the status pill) rather than letting the set grow without bound behind
/// a field nobody declares. Parked rows live in their own table of the node-state database (one
/// insert or delete per row, no rewrite of the state file).
pub const MAX_PARKED_ROWS: usize = 2000;

/// The most bytes of parked rows in all (the rows as stored, JSON). A row's size is bounded by
/// nothing here (a long note, many properties), so the row count alone does not limit the store; a
/// row that would take the total past this is refused like the 2001st.
pub const MAX_PARKED_BYTES: usize = 32 * 1024 * 1024;

/// How many catch-ups an edge waiting for its node may hold the relationship cursor, and how
/// many catch-ups retry a held tombstone, held hard delete or held node refetch, before it is
/// left. Five: an edge that beats its node normally attaches within a catch-up or two (the
/// node is fetched by id at the first), and one that has not after five will not by waiting
/// longer; while it holds, every catch-up reads the whole relationship table after it again.
/// A waiting edge past the bound is kept (see [`SyncStateManager::note_edges_waited`]) and
/// applied when its node lands; a held item past it is retried at most once per
/// [`HELD_RETRY_AFTER`], and again at once when a new cloud event holds it again.
pub const MAX_CATCH_UP_RETRIES: u32 = 5;

/// How often a held item past [`MAX_CATCH_UP_RETRIES`] is still retried: a cause that lasted
/// through the bounded retries (catch-ups can come seconds apart) may pass later, and the item
/// must not wait for a daemon restart; once per this interval costs one fetch.
pub const HELD_RETRY_AFTER: Duration = Duration::from_secs(15 * 60);

/// A held item a catch-up retries (see [`MAX_CATCH_UP_RETRIES`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeldItem {
    /// A cloud tombstone the tenant's access check refused to remove here.
    Tombstone,
    /// A cloud hard delete whose local removal was held back.
    HardDelete,
    /// A cut live row to fetch whole by id.
    NodeRefetch,
}

impl HeldItem {
    /// What the item is, for the log.
    pub fn as_str(self) -> &'static str {
        match self {
            HeldItem::Tombstone => "held tombstone",
            HeldItem::HardDelete => "held hard delete",
            HeldItem::NodeRefetch => "held node refetch",
        }
    }
}

/// A pulled edge that waited through [`MAX_CATCH_UP_RETRIES`] catch-ups or fewer for a node
/// this device does not hold, kept in the `waiting_edges` table so it is put back in the
/// buffer after a restart (see [`SyncStateManager::note_edges_waited`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingEdge {
    /// The cloud edge id.
    pub edge_id: String,
    pub rel_type: String,
    pub in_node: String,
    pub out_node: String,
    /// The cloud row's `sync_seq`.
    pub seq: i64,
    /// The whole cloud row, serialized.
    pub row: String,
    /// How many catch-ups it has held the relationship cursor, at most
    /// [`MAX_CATCH_UP_RETRIES`]: at the bound it no longer holds it.
    pub waited: u32,
}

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

    /// What this device knows about the `nodes` rows below `last_sync_cursor` that may still
    /// commit late: once they have settled, a catch-up with nothing new reads no row. Goes
    /// with the cursor: cleared whenever it is.
    #[serde(default)]
    pub node_overlap: crate::pull::replay::OverlapState,

    /// The same for the `relationships` rows below `last_rel_cursor`.
    #[serde(default)]
    pub rel_overlap: crate::pull::replay::OverlapState,

    /// Collections the user was a member of as of the last reconnect (T9).
    ///
    /// Reconnect diffs this against the live `my_collection_ids()` set to find
    /// collections gained (replay their pre-cursor rows) or lost (drop their
    /// local rows) during an outage — the gap neither realtime nor cursor replay
    /// can close. `Default` is empty ⇒ a first sync gains everything.
    #[serde(default)]
    pub known_collections: Vec<String>,

    /// Collections the person never joined that the reconnect reconcile removed from
    /// this device because the cloud answered them restricted without the person.
    /// Kept so the removal can be undone: when one is opened again (or the person is
    /// added to it), its content and edges are pulled again; nothing else would
    /// re-send them, since opening a collection does not touch its content rows.
    #[serde(default)]
    pub restricted_away_collections: Vec<String>,

    /// A membership read that looked like a wholesale loss of `known_collections`,
    /// held until later reads corroborate it (then it is applied) or a normal read
    /// ends it. Durable, so a restart does not start the count again.
    #[serde(default)]
    pub suspect_collection_loss: Option<crate::pull::membership::SuspectLoss>,

    /// Identity of the local DB this state tracks (the DB file's creation stamp).
    /// If the DB is reset/replaced without also clearing this state file, the
    /// cursors above would skip re-pulling rows the fresh DB never received (the
    /// orphaned-edge shape). `reset_cursors_if_db_changed` clears both cursors
    /// when this changes, making the "wipe DB + state together" invariant
    /// load-bearing rather than a convention the harness happens to follow.
    #[serde(default)]
    pub db_epoch: Option<String>,

    /// The stamp this state last wrote into the database it tracks (a random token kept
    /// on the database's settings node and renewed whenever a session starts). A database
    /// restored from a backup, rebuilt, or overwritten in place carries another stamp
    /// (or none), whatever its file looks like: that is how the state learns the
    /// database is not the one it recorded. See [`SyncStateManager::begin_db_stamp`].
    #[serde(default)]
    pub db_stamp: Option<String>,

    /// The stamp about to be written into the database, recorded BEFORE the write so a
    /// crash between the two leaves a database that carries either stamp recognised.
    #[serde(default)]
    pub db_stamp_next: Option<String>,

    /// The write generation this state last wrote into the database it tracks (a counter
    /// on the database's settings node, bumped at every session start and then at a
    /// regular interval while writes happen). The stamp is renewed only at a session
    /// start, so a copy of the database taken while the daemon ran (a Time Machine copy)
    /// carries the stamp the state still holds; its generation is older than the one the
    /// state recorded, and that is how the state learns it is not the same database. The
    /// database is always written first, so a database that is the one the state tracks
    /// never carries a lower generation. See [`SyncStateManager::check_db_generation`].
    #[serde(default)]
    pub db_generation: Option<u64>,

    /// This device's bound PersonNode id. Recorded **locally** when the
    /// daemon binds the local PersonNode to its Supabase identity, so the actor
    /// is identifiable across restarts without writing the (private) `supabase_uid`
    /// into the PersonNode's replicated `properties` — a person node in an open
    /// collection is readable by any tenant user, so the uid must not
    /// ride along there. The authoritative person↔uid mapping lives server-side in
    /// `auth_identities`; this is just the local "which person is me" pointer.
    #[serde(default)]
    pub bound_person_id: Option<String>,

    /// Names this device on the links it writes (`properties.origin` of a `has_child`
    /// edge), so the device can tell a link it wrote from one another device wrote when
    /// the cloud sends it back. A link has no record version to compare, which is how a
    /// note's content and a delete are recognised. Made once, on first use, and kept.
    #[serde(default)]
    pub device_id: Option<String>,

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

    /// Collection memberships taken away on this device and not yet deleted in the cloud,
    /// as `(collection, member)`, kept until the cloud delete lands (or is refused).
    ///
    /// Same reason as `pending_deletes`: an edge delete leaves no trace the sweep can
    /// rediscover. It also guards the other direction: while a removal is owed, a pull
    /// of that very edge (a reconnect replay that starts again from the beginning) must
    /// not put the membership back before the delete has been sent. Durable, so it
    /// survives the restart an offline removal is likely to meet.
    #[serde(default)]
    pub pending_member_removals: Vec<(String, String)>,

    /// Node ids the cloud hard-deleted whose local removal was held back (the
    /// subtree could not be journaled, or changed meanwhile) and must be tried again.
    ///
    /// A hard DELETE carries no `sync_seq`, so no cursor replay ever brings it back and
    /// the cloud row is gone, so nothing else tells this device the node should go.
    /// This is the only record of it. Durable, so the retry survives a restart.
    #[serde(default)]
    pub held_hard_deletes: Vec<String>,

    /// Node ids whose live row arrived cut (over the record size limit) and could not
    /// be covered by holding the live cursor, because it was already at or past the
    /// row's `sync_seq`. The next catch-up fetches these by id. Durable.
    #[serde(default)]
    pub held_node_refetches: Vec<String>,

    /// Node ids whose cloud tombstone could not be applied here because the tenant's
    /// access check refused the delete of a node in the subtree (the person cannot read
    /// it). The removal stays held, nothing is deleted that the tenant would not let this
    /// device check, and the catch-up moves past the row instead of halting on it. Every
    /// catch-up cycle fetches these by id and tries the removal again, with no cap.
    /// Durable, so the retry survives a restart.
    #[serde(default)]
    pub held_tombstones: Vec<String>,

    /// Ids seen to be an AI chat or something under one (ADR-085 §3), kept so a chat
    /// deleted locally, or an edge or descendant of one, is still recognised after a
    /// restart: the node can no longer be looked up, and its deletes must not be sent
    /// while chat sync is off. Ids only. Cleared when the workspace is left.
    #[serde(default)]
    pub known_chat_ids: Vec<String>,

    /// Ids the cloud files under a chat although the chat's edge never lands here (the
    /// orphan case), kept for the same reason and cleared the same way.
    #[serde(default)]
    pub chat_child_ids: Vec<String>,

    /// Ids of chats (and rows under them) created in THIS database: the only ones a
    /// device first-uploads (ADR-085 §5). Ids only. Cleared when the workspace is left.
    #[serde(default)]
    pub created_here_chat_ids: Vec<String>,

    /// The member's private collection in the bound workspace (ADR-085 §2): where their
    /// chats are filed on first upload. Cleared when the workspace is left.
    #[serde(default)]
    pub private_collection_id: Option<String>,

    /// Ids of chats the pull applied from the cloud. Unlike the two sets above this
    /// survives an unbind: the local copies stay, and they must never be taken for chats
    /// this database created.
    #[serde(default)]
    pub received_chat_ids: Vec<String>,

    /// The display name of the workspace this database is bound to, as discovery
    /// reported it at bind. Kept so the first-sync confirmation can name the
    /// workspace after a daemon restart without a network call.
    #[serde(default)]
    pub workspace_name: Option<String>,

    /// The signed-in person's role in the bound workspace, as the last status check that
    /// proved the workspace active read it, with the person it was read for. Only a hint
    /// for which comments the app offers to change (`nodespaced-sync`'s comment rule): the
    /// cloud decides every change. Cleared with the signed-in person.
    #[serde(default)]
    pub workspace_role: Option<WorkspaceRole>,

    /// The id of the local person node seeded with this database when a MEMBER
    /// bound it (the member binds the workspace person node `add_person` created,
    /// never this one). It is never pushed: neither the sweep nor the live push
    /// path sends it. `None` for the workspace owner, whose first local person is
    /// the node that `bind_identity` creates in the workspace.
    #[serde(default)]
    pub local_seed_person_id: Option<String>,

    /// Set once the member's local seeded person has been adopted into the
    /// workspace person node the member is bound to (same email = same person):
    /// the seed is archived and merged into the bound person, so there is nothing
    /// left to reconcile. Cleared together with the seed (`clear_local_seed`).
    #[serde(default)]
    pub local_seed_adopted: bool,

    /// Seeded roots a member's bind recorded as already synced, whose workspace copy has
    /// not arrived yet (ADR-106): the member's own copy stays held back from edges and
    /// pushes until a pull lands the workspace's row, so nothing is sent that points at a
    /// root the cloud may not hold. Cleared per root when the pull lands it.
    #[serde(default)]
    pub unconfirmed_roots: Vec<String>,

    /// Pulled rows this device could not apply because core refuses a key their type does
    /// not declare here (a peer's custom field: core's schemas are device-only, so the
    /// declaration does not sync). The row is kept whole, the node is held back from every
    /// push (it is also in `unconfirmed_roots`), and the cursor goes past it; each session
    /// start and each schema change tries it again.
    /// Read from a state file an earlier build wrote (it kept the rows here); never written: the
    /// rows are in the `parked_rows` table, and `load` moves any found here into it.
    #[serde(default, skip_serializing)]
    pub parked_rows: std::collections::BTreeMap<String, ParkedRow>,

    /// When this database first bound a person to its workspace. Nodes created at or
    /// after this instant and never pushed are the "locally created never-synced nodes
    /// of that workspace" a removal wipes (ADR-096 §7); everything older is the
    /// person's own pre-bind content and is never selected by that rule. Set once (a
    /// later sign-in keeps the original instant) and cleared only by an unbind.
    /// `None` (a database bound before this field existed) selects no such nodes.
    #[serde(default)]
    pub bound_at: Option<DateTime<Utc>>,

    /// The workspace status the daemon last applied, kept across restarts so a
    /// suspension keeps the session stopped while offline and a removal finishes its
    /// wipe after a crash. `None` ⇒ active.
    #[serde(default)]
    pub workspace_terminal: Option<WorkspaceTerminal>,

    /// When the removal was first applied. The wipe's "created while bound" rule
    /// stops here, so a retry after a partial wipe never deletes notes the person
    /// made after the removal.
    #[serde(default)]
    pub removal_at: Option<DateTime<Utc>>,

    /// The person node this database bound, kept across a sign-out (which clears
    /// `bound_person_id`) so the wipe never deletes the person's own node. Cleared
    /// only by an unbind.
    #[serde(default)]
    pub local_person_id: Option<String>,

    /// The account (Supabase uid) this database is bound for. It belongs to the
    /// binding, not to the session: a sign-out keeps it and only an unbind clears it.
    /// A removal is acted on for this account only, and the bind step reads it to
    /// tell the same account signing in again (consent kept, a removal it was
    /// re-admitted from lifted) from another account.
    #[serde(default)]
    pub local_uid: Option<String>,

    /// The last "Sync AI chats" value read from the cloud (ADR-085 §4), kept to show
    /// the setting before the next read. It is a CACHE FOR DISPLAY ONLY: the cloud row is
    /// the source of truth, and at start the gate is unread (blocking) whatever this
    /// holds; only a successful cloud read lets a chat cross the wire. A stored value
    /// that is not a boolean reads as `None`.
    #[serde(default, deserialize_with = "lenient_bool")]
    pub sync_ai_chats: Option<bool>,
}

/// Read an optional boolean, mapping any other JSON value to `None`.
fn lenient_bool<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(value.as_bool())
}

/// A workspace status that stops sync for this database (ADR-096 §7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceTerminal {
    /// The workspace is suspended: no push, no pull, nothing deleted. Cleared when the
    /// polled row is `active` again.
    Suspended,
    /// The person was removed and the wipe of the workspace's data has started but has
    /// not finished. A restart finishes it before anything else.
    RemovedPendingWipe,
    /// Removed, and the wipe is complete. Sticky: only an unbind, or a bind the cloud
    /// accepts as active for the same account (a re-admission), clears it, so nothing
    /// silently resumes on a removed identity.
    Removed,
}

/// More lost ids than this, and more than half of the record, is read as a database that
/// is not the one recorded rather than as deletes (see [`SyncStateManager::lost_deletes`]).
pub const MASS_LOSS_FLOOR: usize = 100;

/// How long an id must have been missing from the store before it is owed as a lost delete.
pub const LOST_DELETE_CONFIRM_AFTER: Duration = Duration::from_secs(30);

/// What [`SyncStateManager::lost_deletes`] concluded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostDeletes {
    /// Ids that have been missing for the confirm delay: owed, sorted.
    pub confirmed: Vec<String>,
    /// Ids missing for the first time or not for long enough: a later pass decides.
    pub waiting: usize,
}

/// Why [`SyncStateManager::lost_deletes`] answered nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LostDeletesRefused {
    /// This session has not tied the state to the database yet.
    DatabaseNotTied,
    /// The push consumer has events it has not finished handling.
    EventsPending,
    /// The answer would be most of the record.
    MostOfTheRecord {
        /// Ids recorded as held that the store lacks.
        lost: usize,
        /// Ids in the record.
        recorded: usize,
    },
}

/// How long the cloud has refused the device's sign-in as expired, and what happens next.
#[derive(Debug, Clone, Copy)]
pub struct SignInExpiry {
    since: Instant,
    next: SignInNext,
}

/// What is true of an expired sign-in right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignInNext {
    /// The expiry is recorded and no refresh has been attempted yet.
    Waiting,
    /// A refresh is running.
    Refreshing,
    /// The last refresh failed for a reason that says nothing about the sign-in; it is
    /// tried again.
    RetryLater,
    /// The refresh token is gone: only the person signing in again ends it.
    SignInAgain,
}

/// A catch-up request the cloud failed to answer (a throttle, an outage, a timeout, an unreadable answer).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloudRefusal {
    /// The wait it asked for in a `Retry-After`.
    pub retry_after: Option<std::time::Duration>,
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
    /// The ids of the notes this device has seen the cloud hold live: recorded when a push
    /// is confirmed or a pulled row lands, dropped when the note is deleted (the cloud has
    /// settled the delete), when the pull removes it here, and wholesale when the database
    /// is not the one the state describes. A recorded id that is gone from the local store
    /// and owed nothing is a delete this device lost (see [`Self::lost_deletes`]).
    /// Mirrored to the `synced_ids` table like the per-node marks.
    synced_ids: HashSet<String>,
    /// Ids recorded since the last flush — inserted into the table on `save`.
    synced_ids_dirty: HashSet<String>,
    /// Ids dropped since the last flush — deleted from the table on `save`.
    synced_ids_removed: HashSet<String>,
    /// The whole record was dropped and the table still holds it: `save` empties the
    /// table BEFORE it writes the metadata file, so a crash between the two never leaves
    /// a stamp that matches a restored database next to the old database's record.
    synced_ids_clear_pending: bool,
    /// Ids a heal pass found recorded and missing from the store, and when it first did:
    /// in memory only. An id is owed only once a later pass, a while on, still finds it
    /// missing with nothing queued (see [`Self::lost_deletes`]).
    lost_suspects: HashMap<String, Instant>,
    /// How long an id must have been missing before it is owed.
    lost_confirm_after: Duration,
    /// This session tied the state to the database it runs against: the database's stamp
    /// was read and the fresh one written ([`Self::commit_db_stamp`]). The record is not
    /// read without it, however old the recorded stamp is.
    stamp_verified: bool,
    /// Held removals dropped from the held list whose journal groups are not released
    /// yet (kept in memory only, until the caller released them after the cleared state
    /// was saved: see [`Self::release_dropped_held_removals`]).
    dropped_held_removals: Vec<String>,
    /// How many events the push consumer has not finished handling (queued or in the
    /// burst being handled), shared with it. A delete still in that count may be the
    /// event that explains a note's absence.
    intake_pending: Arc<AtomicUsize>,
    /// Mirror of `state.unconfirmed_roots` shared with the built-in gate, which reads it
    /// without taking the state's lock.
    unconfirmed_roots: Arc<std::sync::Mutex<HashSet<String>>>,
    /// How many typed edges removed on this device while it was offline the last reconcile found
    /// too many to delete in the workspace (see [`Self::set_held_typed_removals`]). In memory:
    /// shown in the status text until a later reconcile judges within the cap.
    held_typed_removals: usize,
    /// How many catch-ups retried each held item without settling, and when the last did (see
    /// [`MAX_CATCH_UP_RETRIES`], [`HELD_RETRY_AFTER`]). In memory: a restart gives each
    /// another round.
    held_retries: HashMap<(HeldItem, String), (u32, Instant)>,
    /// Deterministic cloud has_child edge id → local `(parent, child)`
    /// endpoints, loaded from the `has_child_edge_endpoints` table at startup
    /// and mirrored back to it on `save()`. Durable so a `RelDeleteById`
    /// (Realtime's PK-only relationship DELETE payload) can resolve an edge
    /// this PROCESS never itself upserted — e.g. one pulled in a prior session
    /// before a daemon restart. See [`Self::record_edge_endpoints`].
    edge_endpoints: HashMap<String, (String, String)>,
    /// Node id → the ids of the recorded edges that have it at either end: the index
    /// `recorded_mention_edges_of` reads, so finding the edges of one node does not scan every
    /// recorded edge. Kept in step with `edge_endpoints` by `index_edge` / `unindex_edge` only.
    edges_by_node: HashMap<String, HashSet<String>>,
    /// Edge ids mutated since the last flush — upserted into the table on `save`.
    edges_dirty: HashSet<String>,
    /// Edge ids removed since the last flush — deleted from the table on `save`.
    edges_removed: HashSet<String>,
    /// Ids that have a row in the `pushed_edits` table (see [`PushedEdit`]). The text
    /// itself is read from the table only when needed; this set lets the pull path
    /// skip the table for the (vast majority of) notes without a record.
    pushed_ids: HashSet<String>,
    /// The `pushed_edits` table is to be emptied on the next [`Self::save`] (the
    /// workspace data was reset).
    pushed_clear_pending: bool,
    /// The membership reconcile's accessibility probe failed on its last run (a failure
    /// streak is open). In-memory only; see [`Self::note_collection_probe`].
    collection_probe_failing: bool,
    /// Collections opened again whose pull could not be finished (a subtree deeper than
    /// the walk goes), with the time before which they are not walked again. In memory
    /// only: a restart tries once more.
    reopen_deferred: HashMap<String, std::time::Instant>,
    /// Serialises "write a node's content, then record its sync point" between the
    /// pull apply and a forced replace-with-cloud: see [`Self::apply_gate`].
    /// In-memory only.
    apply_gate: Arc<tokio::sync::Mutex<()>>,
    /// The parked rows (see [`SyncStateData::parked_rows`]), mirrored in the `parked_rows` table.
    parked: std::collections::BTreeMap<String, ParkedRow>,
    /// Stored size of each parked row, and their total (kept exact: nothing is recomputed from
    /// the rows, and every update is saturating).
    parked_sizes: std::collections::BTreeMap<String, usize>,
    parked_bytes: usize,
    /// Table rows whose delete failed after the entry was released: retried before every later
    /// parked-row write, so a released row does not come back at the next load while the store
    /// works again.
    pending_row_deletes: HashSet<String>,
    /// The whole table still has to be emptied (a reset or an unbind could not do it).
    pending_clear: bool,
    /// How many times a parked row was written to its table (tests read it).
    parked_writes: u64,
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
    /// Whether the realtime subscription currently covers every replicated table.
    ///
    /// Starts `false` — a process that has not joined a channel yet has no coverage
    /// at all. This is what makes a catch-up's gap release sound: a replay is only
    /// ever caught up to the snapshot its `sync_seq` probe took, and the rows
    /// committed after that probe are covered by the LIVE stream *only* if the
    /// subscription was already joined when the cycle started. A cycle that ran
    /// before the first join (or during an outage) has no such partner, so it may
    /// not release a gap — see [`Self::capture_freezes`].
    subscription_covering: bool,
    /// Lowest node `sync_seq` whose LIVE apply failed since the last catch-up that
    /// cleared it, or `None` when every delivered row applied.
    ///
    /// A failed apply leaves the cursor where it was, but the NEXT live row applies
    /// fine and carries a higher `sync_seq` — so without this floor that row's
    /// advance jumps the watermark straight past the failure and no
    /// `sync_seq > cursor` replay can ever fetch it again. In-memory only, for the
    /// same reason the gap freeze is: it exists to stop the *persisted* cursor from
    /// over-claiming, so a reload always resumes at or below the floor.
    failed_live_apply_floor: Option<u64>,
    /// A catch-up request the cloud refused or that failed, and the wait it asked for
    /// (`Retry-After`) if any, until a catch-up task reads it. In-memory only.
    cloud_refusal: Option<CloudRefusal>,
    /// The cloud answered a request with "JWT expired" since the sign-in refresh last
    /// looked. In-memory only; read by the in-session refresh.
    jwt_expired_reported: bool,
    /// The workspace refused a pull because it lacks cloud migration 49 (the author columns):
    /// said on the status pill until a pull goes through.
    author_columns_missing: bool,
    /// The sign-in has been refused as expired since this instant, and whether the device
    /// can renew it itself. Cleared when a refresh succeeds. In-memory only.
    sign_in_expiry: Option<SignInExpiry>,
    /// Generation of the failed-apply floor, bumped on EVERY recorded failure — not
    /// only one that lowers the floor. A catch-up that started before a failure was
    /// recorded may have taken its replay snapshot before that row was even
    /// committed, so it must not clear it.
    failed_live_apply_generation: u64,
    /// The shared cell behind the "Sync AI chats" choice (`SyncStateData::sync_ai_chats`).
    /// Every [`ChatGate`](crate::chat_policy::ChatGate) of this database is built from a
    /// clone of it, so a change made through [`Self::set_sync_ai_chats`] reaches the
    /// push and pull paths at once. Starts unread (blocking); `load` reads it.
    chat_setting: ChatSyncSetting,
    /// Mirror of `state.bound_person_id` shared with the daemon's author of local writes,
    /// which core asks inside a write transaction and which therefore reads it without
    /// taking the state's lock.
    bound_person: Arc<std::sync::RwLock<Option<String>>>,
    /// Mirror of [`SyncStateManager::local_person_id`] (the binding's person, which a
    /// sign-out keeps), shared the same way for the daemon's answer to "who is the current
    /// person".
    local_person: Arc<std::sync::RwLock<Option<String>>>,
    /// Mirror of `state.workspace_role`, read the same way by the daemon's comment rule.
    workspace_role: Arc<std::sync::RwLock<Option<WorkspaceRole>>>,
}

/// A person's role in the bound workspace (`owner`, `tenant-admin` or `member`, an open
/// set), as `my_tenant_memberships()` reported it for that person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceRole {
    /// The person node the role was read for.
    pub person_id: String,
    pub role: String,
}

impl WorkspaceRole {
    /// Is this the workspace owner's role?
    pub fn is_owner(&self) -> bool {
        self.role == "owner"
    }
}

/// The latest text this device pushed to the cloud for a note it had already synced,
/// kept on this device only (never pushed, never part of a sync payload) so that a
/// delete by another device that never saw the edit cannot take the text with it
/// silently. At most one per note: a later push replaces it.
///
/// See `nodespaced-sync`'s `apply` module for when it is surfaced as a Saved copy
/// and `SyncStateManager::record_pushed_edit` for when it is written and dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushedEdit {
    pub node_id: String,
    /// The note's text as pushed.
    pub content: String,
    /// [`crate::merge::content_fingerprint`] of the whole pushed row (type, text,
    /// properties, lifecycle): what "the cloud still holds exactly this" is judged by.
    pub fingerprint: String,
    /// The cloud's own version of the row after the push (or of a later landing of the
    /// same text).
    pub cloud_version: u64,
    pub pushed_at: DateTime<Utc>,
    /// The text was already saved to the conflict journal by a delete that is still
    /// being applied; it is not saved a second time.
    pub saved: bool,
}

/// The cursor freezes one catch-up cycle is entitled to release, captured at the
/// cycle's start and handed back to [`SyncStateManager::release_freezes`] once the
/// cycle's replayed window is durable.
///
/// Several independent things hold the live cursor down: a realtime subscription
/// gap, the pre-join startup window (opened as a gap before the socket exists), and
/// a live apply that failed. Each carries its own generation, and a release only
/// ever clears the exact freeze state the cycle observed at its start — which is
/// what stops one trigger's release from silently clearing another's hold.
#[derive(Clone, Copy, Debug)]
pub struct FreezeSnapshot {
    /// Generation of the pull gap this cycle may close. `None` when no gap is open,
    /// and also when the subscription was **not** covering at capture time: this
    /// cycle's replay stops at its snapshot boundary and nothing covers the rows
    /// after it, so it cannot prove the window is closed.
    gap: Option<u64>,
    /// Generation of the failed-apply floor this cycle may clear, or `None` when no
    /// live apply has failed since the last release.
    failed_apply: Option<u64>,
}

/// What [`SyncStateManager::release_freezes`] actually released. A `false` means a
/// newer freeze of that kind opened mid-cycle and deliberately still holds — logged
/// rather than acted on, because holding is always the safe direction.
#[derive(Clone, Copy, Debug)]
pub struct FreezeRelease {
    /// The realtime pull gap was closed.
    pub gap_released: bool,
    /// The failed-apply floor was cleared.
    pub floor_cleared: bool,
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
        let edge_endpoints = read_edge_table(&conn)?;
        let pushed_ids = read_pushed_ids(&conn)?;
        let synced_ids = read_synced_ids(&conn)?;

        let state = if file_path.exists() {
            let raw = std::fs::read_to_string(&file_path)
                .with_context(|| format!("failed to read sync state from {file_path:?}"))?;
            serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse sync state from {file_path:?}"))?
        } else {
            SyncStateData::default()
        };

        let own_collection = state
            .bound_person_id
            .as_deref()
            .map(crate::chat_sync::private_collection_id);
        let chat_ids = crate::chat_policy::ChatIdSnapshot {
            known: state.known_chat_ids.clone(),
            cloud_children: state.chat_child_ids.clone(),
            created_here: state.created_here_chat_ids.clone(),
            received: state.received_chat_ids.clone(),
            private_collection: state.private_collection_id.clone(),
        };
        let unconfirmed: HashSet<String> = state.unconfirmed_roots.iter().cloned().collect();
        let bound_person = Arc::new(std::sync::RwLock::new(state.bound_person_id.clone()));
        let local_person = Arc::new(std::sync::RwLock::new(
            state
                .local_person_id
                .clone()
                .or_else(|| state.bound_person_id.clone()),
        ));
        let workspace_role = Arc::new(std::sync::RwLock::new(state.workspace_role.clone()));
        let mut mgr = Self {
            file_path,
            conn,
            state,
            nodes,
            dirty: HashSet::new(),
            removed: HashSet::new(),
            synced_ids,
            synced_ids_dirty: HashSet::new(),
            synced_ids_removed: HashSet::new(),
            synced_ids_clear_pending: false,
            lost_suspects: HashMap::new(),
            lost_confirm_after: LOST_DELETE_CONFIRM_AFTER,
            stamp_verified: false,
            dropped_held_removals: Vec::new(),
            intake_pending: Arc::new(AtomicUsize::new(0)),
            unconfirmed_roots: Arc::new(std::sync::Mutex::new(unconfirmed)),
            held_typed_removals: 0,
            held_retries: HashMap::new(),
            edges_by_node: index_edges_by_node(&edge_endpoints),
            edge_endpoints,
            edges_dirty: HashSet::new(),
            edges_removed: HashSet::new(),
            pushed_ids,
            pushed_clear_pending: false,
            collection_probe_failing: false,
            reopen_deferred: HashMap::new(),
            apply_gate: Arc::new(tokio::sync::Mutex::new(())),
            parked: std::collections::BTreeMap::new(),
            parked_sizes: std::collections::BTreeMap::new(),
            parked_bytes: 0,
            pending_row_deletes: HashSet::new(),
            pending_clear: false,
            parked_writes: 0,
            pull_gap_open: false,
            pull_gap_generation: 0,
            subscription_covering: false,
            failed_live_apply_floor: None,
            cloud_refusal: None,
            jwt_expired_reported: false,
            author_columns_missing: false,
            sign_in_expiry: None,
            failed_live_apply_generation: 0,
            chat_setting: {
                // Unread until the cloud row is read (fail-closed): the cached value in
                // the state file never lets a chat out on its own.
                let setting = ChatSyncSetting::unknown();
                setting.load_ids(chat_ids);
                setting.set_own_collection(own_collection.as_deref());
                setting
            },
            bound_person,
            local_person,
            workspace_role,
        };
        mgr.load_parked()?;
        Ok(mgr)
    }

    /// Persist the current in-memory state to disk.
    ///
    /// Writes the metadata to the JSON file atomically (write → fsync → rename →
    /// fsync parent) for durability against both process and hard-crash
    /// scenarios, then flushes any dirty/removed per-node rows to the embedded
    /// table. Only rows changed since the last flush are touched — the whole node
    /// map is never re-serialised.
    pub fn save(&mut self) -> Result<(), anyhow::Error> {
        // Fold in the chat ids the gates noted since the last save.
        let known_version = match self.chat_setting.known_snapshot_if_changed() {
            Some((version, ids)) => {
                self.state.known_chat_ids = ids.known;
                self.state.chat_child_ids = ids.cloud_children;
                self.state.created_here_chat_ids = ids.created_here;
                self.state.received_chat_ids = ids.received;
                self.state.private_collection_id = ids.private_collection;
                Some(version)
            }
            None => None,
        };
        // A record that was just dropped (the database is not the one it described) is
        // emptied before the metadata that adopts the new database's stamp is written.
        if self.synced_ids_clear_pending {
            self.flush_node_table().with_context(|| {
                format!("failed to flush node sync state for {:?}", self.file_path)
            })?;
        }
        let json =
            serde_json::to_string_pretty(&self.state).context("failed to serialise sync state")?;
        atomic_write(&self.file_path, json.as_bytes())
            .with_context(|| format!("failed to write sync state to {:?}", self.file_path))?;
        if let Some(version) = known_version {
            self.chat_setting.mark_known_saved(version);
        }
        if self.pushed_clear_pending {
            self.conn
                .execute("DELETE FROM pushed_edits", [])
                .context("failed to clear the pushed edits")?;
            self.pushed_clear_pending = false;
        }
        self.flush_node_table()
            .with_context(|| format!("failed to flush node sync state for {:?}", self.file_path))?;
        self.flush_edge_table().with_context(|| {
            format!(
                "failed to flush has_child edge endpoints for {:?}",
                self.file_path
            )
        })
    }

    /// Flush dirty upserts and pending deletes to the per-node table in one
    /// transaction. No-op when nothing changed since the last flush.
    fn flush_node_table(&mut self) -> Result<(), anyhow::Error> {
        if self.dirty.is_empty()
            && self.removed.is_empty()
            && self.synced_ids_dirty.is_empty()
            && self.synced_ids_removed.is_empty()
            && !self.synced_ids_clear_pending
        {
            return Ok(());
        }

        let tx = self
            .conn
            .transaction()
            .context("failed to begin node-state transaction")?;

        if self.synced_ids_clear_pending {
            tx.execute("DELETE FROM synced_ids", [])
                .context("failed to clear the synced ids")?;
        }
        for id in &self.synced_ids_removed {
            tx.execute("DELETE FROM synced_ids WHERE node_id = ?1", params![id])
                .context("failed to delete a synced id")?;
        }
        for id in &self.synced_ids_dirty {
            tx.execute(
                "INSERT OR IGNORE INTO synced_ids (node_id) VALUES (?1)",
                params![id],
            )
            .context("failed to record a synced id")?;
        }

        for id in &self.removed {
            tx.execute(
                "DELETE FROM node_sync_state WHERE node_id = ?1",
                params![id],
            )
            .context("failed to delete node sync state row")?;
        }

        for id in &self.dirty {
            if let Some(node) = self.nodes.get(id) {
                tx.execute(
                    "INSERT INTO node_sync_state \
                        (node_id, last_synced_cloud_version, confirmed_local_version, \
                         incoming_from_cloud, converged_local_version, \
                         synced_content, synced_cloud_version, pending_move, \
                         local_parent, local_parent_since, incoming_content, \
                         first_contact_hold) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12) \
                     ON CONFLICT(node_id) DO UPDATE SET \
                        last_synced_cloud_version = excluded.last_synced_cloud_version, \
                        confirmed_local_version   = excluded.confirmed_local_version, \
                        incoming_from_cloud       = excluded.incoming_from_cloud, \
                        converged_local_version   = excluded.converged_local_version, \
                        synced_content            = excluded.synced_content, \
                        synced_cloud_version      = excluded.synced_cloud_version, \
                        pending_move              = excluded.pending_move, \
                        local_parent              = excluded.local_parent, \
                        local_parent_since        = excluded.local_parent_since, \
                        incoming_content          = excluded.incoming_content, \
                        first_contact_hold        = excluded.first_contact_hold",
                    params![
                        node.node_id,
                        node.last_synced_cloud_version as i64,
                        node.confirmed_local_version as i64,
                        node.incoming_from_cloud as i64,
                        node.converged_local_version as i64,
                        node.synced_content,
                        node.synced_cloud_version as i64,
                        node.pending_move as i64,
                        node.local_parent,
                        node.local_parent_since.map(|at| at.to_rfc3339()),
                        node.incoming_content,
                        node.first_contact_hold as i64,
                    ],
                )
                .context("failed to upsert node sync state row")?;
            }
        }

        tx.commit()
            .context("failed to commit node-state transaction")?;
        self.dirty.clear();
        self.removed.clear();
        self.synced_ids_dirty.clear();
        self.synced_ids_removed.clear();
        self.synced_ids_clear_pending = false;
        Ok(())
    }

    /// Queue `node_id`'s row for upsert on the next flush (and cancel any pending
    /// delete of it).
    fn mark_dirty(&mut self, node_id: &str) {
        self.removed.remove(node_id);
        self.dirty.insert(node_id.to_owned());
    }

    // ── has_child edge endpoints ────────────────────────────────────────────

    /// Flush dirty upserts and removals to the `has_child_edge_endpoints`
    /// table in one transaction. No-op when nothing changed since the last
    /// flush.
    fn flush_edge_table(&mut self) -> Result<(), anyhow::Error> {
        if self.edges_dirty.is_empty() && self.edges_removed.is_empty() {
            return Ok(());
        }

        let tx = self
            .conn
            .transaction()
            .context("failed to begin edge-endpoints transaction")?;

        for id in &self.edges_removed {
            tx.execute(
                "DELETE FROM has_child_edge_endpoints WHERE edge_id = ?1",
                params![id],
            )
            .context("failed to delete has_child edge endpoints row")?;
        }

        for id in &self.edges_dirty {
            if let Some((parent_id, child_id)) = self.edge_endpoints.get(id) {
                tx.execute(
                    "INSERT INTO has_child_edge_endpoints (edge_id, parent_id, child_id) \
                     VALUES (?1, ?2, ?3) \
                     ON CONFLICT(edge_id) DO UPDATE SET \
                        parent_id = excluded.parent_id, \
                        child_id  = excluded.child_id",
                    params![id, parent_id, child_id],
                )
                .context("failed to upsert has_child edge endpoints row")?;
            }
        }

        tx.commit()
            .context("failed to commit edge-endpoints transaction")?;
        self.edges_dirty.clear();
        self.edges_removed.clear();
        Ok(())
    }

    /// Record (or refresh) the local `(parent, child)` endpoints a
    /// deterministic cloud has_child edge id resolves to. Called whenever a
    /// has_child edge is applied locally from the cloud — the live per-row
    /// path, the reconnect replay, and the cold-sweep bulk path alike — so a
    /// LATER `RelDeleteById` for the same id resolves correctly even in a
    /// fresh process that never itself saw the upsert. Durable: persisted on
    /// the next [`Self::save`], surviving a daemon restart.
    pub fn record_edge_endpoints(&mut self, edge_id: &str, parent_id: &str, child_id: &str) {
        self.unindex_edge(edge_id);
        self.edge_endpoints.insert(
            edge_id.to_owned(),
            (parent_id.to_owned(), child_id.to_owned()),
        );
        self.index_edge(edge_id);
        self.edges_removed.remove(edge_id);
        self.edges_dirty.insert(edge_id.to_owned());
    }

    /// Resolve a deterministic cloud has_child edge id to the `(parent,
    /// child)` endpoints recorded for it, if any — this session's or a prior
    /// one's.
    pub fn edge_endpoints(&self, edge_id: &str) -> Option<(&str, &str)> {
        self.edge_endpoints
            .get(edge_id)
            .map(|(parent, child)| (parent.as_str(), child.as_str()))
    }

    /// Full snapshot of every recorded edge-id → endpoints mapping, for
    /// seeding an in-memory cache (see `EdgeCache::persistent` in
    /// `nodespaced-sync`).
    pub fn edge_endpoints_snapshot(&self) -> HashMap<String, (String, String)> {
        self.edge_endpoints.clone()
    }

    /// The `(source, target)` of every recorded `mentions` edge that has `node_id` at
    /// either end. A recorded edge of another type (parent, membership) is not one.
    pub fn recorded_mention_edges_of(&self, node_id: &str) -> Vec<(String, String)> {
        let Some(ids) = self.edges_by_node.get(node_id) else {
            return Vec::new();
        };
        let mut edges: Vec<(String, String)> = ids
            .iter()
            .filter_map(|id| self.edge_endpoints.get(id).map(|ends| (id, ends)))
            .filter(|(id, (a, b))| **id == crate::push::supabase::edge_id(a, b, "mentions"))
            .map(|(_, (a, b))| (a.clone(), b.clone()))
            .collect();
        edges.sort();
        edges
    }

    /// The nodes this device recorded `node_id` as hanging on: the targets of its
    /// `comment_on` / `reply_to` links (the nodes a comment is on, the comment a reply
    /// answers). The records outlive the local delete of the comment (deleting a node
    /// removes its edges with no edge event), so they still answer once it is gone.
    pub fn recorded_thread_parents_of(&self, node_id: &str) -> Vec<String> {
        let Ok(mut stmt) = self.conn.prepare_cached(
            "SELECT out_node FROM typed_edges WHERE in_node = ?1 AND rel_type IN (?2, ?3) \
             ORDER BY out_node",
        ) else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map(
            params![
                node_id,
                nodespace_core::models::COMMENT_ON,
                nodespace_core::models::REPLY_TO
            ],
            |r| r.get::<_, String>(0),
        ) else {
            return Vec::new();
        };
        rows.filter_map(Result::ok).collect()
    }

    /// Every parent this device recorded for `node_id`: the parent of its recorded
    /// `has_child` edge and its [`Self::recorded_thread_parents_of`].
    pub fn recorded_parents_of(&self, node_id: &str) -> Vec<String> {
        let mut parents: Vec<String> = self
            .edges_by_node
            .get(node_id)
            .into_iter()
            .flatten()
            .filter_map(|id| {
                let (parent, child) = self.edge_endpoints.get(id)?;
                (child == node_id
                    && *id == crate::push::supabase::edge_id(parent, child, "has_child"))
                .then(|| parent.clone())
            })
            .collect();
        parents.sort();
        parents.extend(self.recorded_thread_parents_of(node_id));
        parents
    }

    /// `ids` with every id after each of its recorded parents ([`Self::recorded_parents_of`])
    /// that is also in `ids`, and otherwise in the order given. A delete sent in this order
    /// reaches the workspace parent first: the workspace takes a comment's delete from
    /// someone who may not edit it only once its note is deleted, and a reply's once its
    /// comment is. A cycle in the records is broken where it is met.
    pub fn parent_first(&self, ids: &[String]) -> Vec<String> {
        let wanted: HashSet<&str> = ids.iter().map(String::as_str).collect();
        let mut placed: HashSet<String> = HashSet::with_capacity(ids.len());
        let mut ordered: Vec<String> = Vec::with_capacity(ids.len());
        for start in ids {
            if placed.contains(start) {
                continue;
            }
            // Depth-first, without recursion: a node is placed once every parent of it in
            // `ids` is. `entered` marks a node on the current path, so a cycle ends there.
            let mut entered: HashSet<String> = HashSet::new();
            let mut stack: Vec<(String, bool)> = vec![(start.clone(), false)];
            while let Some((id, parents_done)) = stack.pop() {
                if placed.contains(&id) {
                    continue;
                }
                if parents_done {
                    placed.insert(id.clone());
                    ordered.push(id);
                    continue;
                }
                if !entered.insert(id.clone()) {
                    continue;
                }
                stack.push((id.clone(), true));
                for parent in self.recorded_parents_of(&id).into_iter().rev() {
                    if wanted.contains(parent.as_str())
                        && !placed.contains(&parent)
                        && !entered.contains(&parent)
                    {
                        stack.push((parent, false));
                    }
                }
            }
        }
        ordered
    }

    /// Add the recorded edge `edge_id` to the by-node index (both ends).
    fn index_edge(&mut self, edge_id: &str) {
        if let Some((a, b)) = self.edge_endpoints.get(edge_id) {
            for node in [a, b] {
                self.edges_by_node
                    .entry(node.clone())
                    .or_default()
                    .insert(edge_id.to_owned());
            }
        }
    }

    /// Remove the recorded edge `edge_id` from the by-node index, before its endpoints change or go.
    fn unindex_edge(&mut self, edge_id: &str) {
        if let Some((a, b)) = self.edge_endpoints.get(edge_id) {
            for node in [a, b] {
                if let Some(ids) = self.edges_by_node.get_mut(node) {
                    ids.remove(edge_id);
                    if ids.is_empty() {
                        self.edges_by_node.remove(node);
                    }
                }
            }
        }
    }

    /// Forget a has_child edge's endpoint mapping once it has actually been
    /// detached locally, so the durable table stays bounded to edges that
    /// currently exist rather than growing for the tenant's lifetime.
    pub fn forget_edge_endpoints(&mut self, edge_id: &str) {
        self.unindex_edge(edge_id);
        if self.edge_endpoints.remove(edge_id).is_some() {
            self.edges_dirty.remove(edge_id);
            self.edges_removed.insert(edge_id.to_owned());
        }
    }

    // ── Typed edges (every kind other than has_child, member_of and mentions) ──────

    /// Write-through record of one typed edge (see [`TypedEdge`]). Replaces any earlier
    /// record of the same id.
    pub fn set_typed_edge(&mut self, edge: &TypedEdge) {
        if let Err(e) = self.conn.execute(
            "INSERT INTO typed_edges (edge_id, in_node, out_node, rel_type, state, reason, properties, seq) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
             ON CONFLICT(edge_id) DO UPDATE SET in_node = excluded.in_node, \
               out_node = excluded.out_node, rel_type = excluded.rel_type, \
               state = excluded.state, reason = excluded.reason, \
               properties = excluded.properties, seq = excluded.seq",
            params![
                crate::push::supabase::edge_id(&edge.in_node, &edge.out_node, &edge.rel_type),
                edge.in_node,
                edge.out_node,
                edge.rel_type,
                edge.state.as_str(),
                edge.reason,
                edge.properties.to_string(),
                edge.seq
            ],
        ) {
            tracing::error!(error = %e, "a typed edge record could not be written; it is offered again at the next sweep");
        }
        // A dismissal covers one refusal: once the edge is delivered, owed or removed, or
        // refused for another reason or with other content, a later refusal is listed again.
        if let Err(e) = self.conn.execute(
            "DELETE FROM dismissed_refused_edges WHERE edge_id = ?1 \
             AND NOT (?2 = 'refused' AND reason = ?3 AND properties = ?4)",
            params![
                edge.id(),
                edge.state.as_str(),
                edge.reason,
                edge.properties.to_string()
            ],
        ) {
            tracing::error!(error = %e, "a dismissed refusal could not be forgotten");
        }
    }

    /// Forget the record of the typed edge `edge_id`.
    pub fn forget_typed_edge(&mut self, edge_id: &str) {
        if let Err(e) = self.conn.execute(
            "DELETE FROM typed_edges WHERE edge_id = ?1",
            params![edge_id],
        ) {
            tracing::error!(error = %e, "a typed edge record could not be deleted");
        }
        self.forget_dismissal(edge_id);
    }

    fn forget_dismissal(&mut self, edge_id: &str) {
        if let Err(e) = self.conn.execute(
            "DELETE FROM dismissed_refused_edges WHERE edge_id = ?1",
            params![edge_id],
        ) {
            tracing::error!(error = %e, "a dismissed refusal could not be forgotten");
        }
    }

    /// The refused typed edges the person has not dismissed: the ones the sync settings list
    /// and the status text count, in a stable order. A dismissal holds while the edge's
    /// refusal reason and properties are the ones dismissed, so an edge written again with
    /// other content, or refused for another reason, is listed again.
    pub fn listed_refused_edges(&self) -> Vec<TypedEdge> {
        let Ok(mut stmt) = self.conn.prepare(
            "SELECT in_node, out_node, rel_type, state, reason, properties, seq FROM typed_edges t \
             WHERE state = ?1 AND NOT EXISTS (SELECT 1 FROM dismissed_refused_edges d \
               WHERE d.edge_id = t.edge_id AND d.reason = t.reason AND d.properties = t.properties) \
             ORDER BY in_node, out_node, rel_type",
        ) else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map(
            params![TypedEdgeState::Refused.as_str()],
            typed_edge_from_row,
        ) else {
            return Vec::new();
        };
        rows.filter_map(Result::ok).flatten().collect()
    }

    /// The person dismissed the refused edge `edge_id` in the sync settings: it is no longer
    /// listed or offered again while its refusal stays the same. Changes no node and no
    /// relationship, and nothing is sent: the dismissal is kept on this device only. Returns
    /// whether a listed refusal was dismissed (false when the edge is not refused, or was
    /// already dismissed).
    pub fn dismiss_refused_edge(&mut self, edge_id: &str) -> bool {
        self.dismiss_where("t.edge_id = ?2", edge_id) > 0
    }

    /// "Dismiss all": every listed refused edge is dismissed at once. Returns how many.
    pub fn dismiss_all_refused_edges(&mut self) -> usize {
        self.dismiss_where("?2 = ?2", "")
    }

    fn dismiss_where(&mut self, filter: &str, edge_id: &str) -> usize {
        let sql = format!(
            "INSERT INTO dismissed_refused_edges (edge_id, reason, properties) \
             SELECT t.edge_id, t.reason, t.properties FROM typed_edges t \
             WHERE t.state = ?1 AND {filter} AND NOT EXISTS (SELECT 1 FROM dismissed_refused_edges d \
               WHERE d.edge_id = t.edge_id AND d.reason = t.reason AND d.properties = t.properties) \
             ON CONFLICT(edge_id) DO UPDATE SET reason = excluded.reason, properties = excluded.properties"
        );
        match self
            .conn
            .execute(&sql, params![TypedEdgeState::Refused.as_str(), edge_id])
        {
            Ok(n) => n,
            Err(e) => {
                tracing::error!(error = %e, "a refused relationship could not be dismissed");
                0
            }
        }
    }

    /// The record of the typed edge `edge_id`, if any.
    pub fn typed_edge(&self, edge_id: &str) -> Option<TypedEdge> {
        self.conn
            .query_row(
                "SELECT in_node, out_node, rel_type, state, reason, properties, seq FROM typed_edges WHERE edge_id = ?1",
                params![edge_id],
                typed_edge_from_row,
            )
            .ok()
            .flatten()
    }

    /// Every recorded typed edge in `state`, in a stable order.
    pub fn typed_edges_in(&self, state: TypedEdgeState) -> Vec<TypedEdge> {
        let Ok(mut stmt) = self.conn.prepare(
            "SELECT in_node, out_node, rel_type, state, reason, properties, seq FROM typed_edges \
             WHERE state = ?1 ORDER BY in_node, out_node, rel_type",
        ) else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map(params![state.as_str()], typed_edge_from_row) else {
            return Vec::new();
        };
        rows.filter_map(Result::ok).flatten().collect()
    }

    /// Every recorded typed edge's id, whatever its state.
    pub fn typed_edge_ids(&self) -> HashSet<String> {
        let Ok(mut stmt) = self.conn.prepare("SELECT edge_id FROM typed_edges") else {
            return HashSet::new();
        };
        let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) else {
            return HashSet::new();
        };
        rows.filter_map(Result::ok).collect()
    }

    /// Offer the edges the workspace's access check refused once more (a session start):
    /// access may have been granted since. Each goes back to `owed`; one refused again is
    /// recorded and shown again, so nothing retries in a loop. One the person dismissed is
    /// not offered again.
    pub fn reopen_access_refusals(&mut self) -> usize {
        let reopened: Vec<TypedEdge> = self
            .listed_refused_edges()
            .into_iter()
            .filter(|e| e.reason == ACCESS_REFUSAL)
            .collect();
        for edge in &reopened {
            self.set_typed_edge(&TypedEdge::new(
                &edge.in_node,
                &edge.out_node,
                &edge.rel_type,
                TypedEdgeState::Owed,
            ));
        }
        reopened.len()
    }

    /// Forget every typed edge record (the workspace's data left this database).
    pub fn clear_typed_edges(&mut self) {
        if let Err(e) = self
            .conn
            .execute_batch("DELETE FROM typed_edges; DELETE FROM dismissed_refused_edges;")
        {
            tracing::error!(error = %e, "the typed edge records could not be cleared");
        }
    }

    /// The text for the status pill while typed edges are refused: how many relationships
    /// the workspace did not take (or this device could not apply), and why. `None` when
    /// none is. A refusal the person dismissed is not counted.
    pub fn refused_edges_summary(&self) -> Option<String> {
        let refused = self.listed_refused_edges();
        if refused.is_empty() {
            return None;
        }
        let mut reasons: Vec<String> = refused
            .iter()
            .map(|e| format!("{} ({})", e.rel_type, e.reason))
            .collect();
        reasons.sort();
        reasons.dedup();
        let more = reasons.len().saturating_sub(5);
        reasons.truncate(5);
        let mut list = reasons.join(", ");
        if more > 0 {
            list.push_str(&format!(" and {more} more"));
        }
        Some(format!(
            "{} relationship(s) between items were not synced: {list}. They stay on the device that made them.",
            refused.len()
        ))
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
    ///
    /// Opening a gap also drops [`Self::subscription_covering`] — a gap IS the
    /// statement that the live stream is not covering this window, whether it was
    /// lost mid-session or never established (a fresh connection attempt opens one
    /// before the socket exists, so the pre-join window is held too).
    pub fn open_pull_gap(&mut self) -> u64 {
        self.pull_gap_generation += 1;
        self.pull_gap_open = true;
        self.subscription_covering = false;
        self.pull_gap_generation
    }

    /// Generation of the open pull gap, or `None` when the live cursor is free to
    /// advance. A catch-up reads this (via [`Self::capture_freezes`]) BEFORE reading
    /// the cursor, and passes it back to [`Self::release_freezes`] once the replayed
    /// window is durable.
    pub fn pull_gap(&self) -> Option<u64> {
        self.pull_gap_open.then_some(self.pull_gap_generation)
    }

    /// Record that the realtime subscription covers every replicated table again.
    ///
    /// Deliberately does NOT close an open gap: coverage restored says nothing about
    /// the window that was missed while it was absent — only a replay closes that.
    /// What it does establish is that from here on the live stream carries
    /// everything, which is the half a catch-up's snapshot replay cannot supply and
    /// the reason [`Self::capture_freezes`] refuses to hand a gap to a cycle that
    /// started without it.
    pub fn mark_subscription_covering(&mut self) {
        self.subscription_covering = true;
    }

    /// Release the freeze for the gap identified by `generation`. Returns `false` —
    /// leaving the freeze in place — when a newer gap has opened since, because that
    /// window has not been replayed yet.
    fn close_pull_gap(&mut self, generation: u64) -> bool {
        if self.pull_gap_open && self.pull_gap_generation == generation {
            self.pull_gap_open = false;
            return true;
        }
        false
    }

    // ── Failed live apply ─────────────────────────────────────────────────────

    /// Record that the LIVE apply of the row at `seq` failed, and hold the live
    /// cursor strictly below it until a catch-up has replayed it.
    ///
    /// A failed apply on its own leaves the cursor untouched, which looks safe — but
    /// the next live row applies fine and carries a HIGHER `sync_seq`, and its
    /// advance jumps the watermark past the failure. From then on the failed row sits
    /// below the cursor and no `sync_seq > cursor` replay can ever fetch it again.
    /// Tracking the LOWEST failure is sufficient: a replay from below it re-fetches
    /// every later failure in the same pass.
    ///
    /// Returns the new floor generation, or `None` when `seq` is at or below the
    /// cursor and no floor was armed.
    ///
    /// The generation is bumped on every call that arms, even when the floor does not
    /// move, so a catch-up already in flight — whose replay snapshot may predate this
    /// row's commit — cannot clear it.
    ///
    /// **A row at or below the cursor is refused.** `sync_seq` is assigned when a
    /// cloud row is written, not when its transaction commits, so a lower seq can be
    /// broadcast after a higher one — and a concurrent catch-up replay advances the
    /// cursor independently of this path. A floor at or below the cursor would be
    /// worse than useless in both cases: the replay window is `sync_seq > cursor`, so
    /// it would never contain that row, while the clamp would pin the live cursor
    /// below where it already sits and freeze it for the rest of the session — a
    /// wedge, plus a catch-up that clears the floor and reports success over a row it
    /// never fetched. Refusing keeps the invariant the floor rests on: an armed floor
    /// is always strictly above the cursor, so the next replay's window contains it.
    pub fn record_failed_live_apply(&mut self, seq: u64) -> Option<u64> {
        if self
            .state
            .last_sync_cursor
            .is_some_and(|cursor| seq <= cursor)
        {
            return None;
        }
        self.failed_live_apply_generation += 1;
        self.failed_live_apply_floor = Some(match self.failed_live_apply_floor {
            Some(floor) => floor.min(seq),
            None => seq,
        });
        Some(self.failed_live_apply_generation)
    }

    /// The lowest live `sync_seq` that failed to apply since the last catch-up
    /// cleared the floor, if any. The live cursor is clamped strictly below it.
    pub fn failed_live_apply_floor(&self) -> Option<u64> {
        self.failed_live_apply_floor
    }

    // ── Freeze capture / release ──────────────────────────────────────────────

    /// The cursor freezes this catch-up cycle is entitled to release, read at the
    /// cycle's start — BEFORE its replay reads the cursor or probes the cloud
    /// snapshot boundary. Anything that opens or re-arms a freeze after this point
    /// bumps its generation and is therefore NOT released by this cycle.
    pub fn capture_freezes(&self) -> FreezeSnapshot {
        FreezeSnapshot {
            // Only a cycle that starts with the subscription already covering can
            // close a gap: its replay reaches its snapshot probe, and the live stream
            // has to carry everything past it. A cycle that runs before the first
            // join — or during an outage — leaves rows between its probe and the next
            // join covered by nothing, so it must hold.
            gap: self.pull_gap().filter(|_| self.subscription_covering),
            failed_apply: self
                .failed_live_apply_floor
                .map(|_| self.failed_live_apply_generation),
        }
    }

    /// Release the freezes `snapshot` captured, now that this cycle's replayed window
    /// is durable, letting the live path advance the cursor again.
    ///
    /// Each freeze is released against its OWN generation, so the triggers compose
    /// rather than override: a subscription gap that opened mid-cycle still holds
    /// even though the failed-apply floor is cleared, and vice versa. A caller whose
    /// replay did not run to completion must not call this at all — a partial replay
    /// has not covered the window either freeze is protecting.
    pub fn release_freezes(&mut self, snapshot: FreezeSnapshot) -> FreezeRelease {
        let gap_released = snapshot.gap.is_some_and(|g| self.close_pull_gap(g));
        let floor_cleared = snapshot.failed_apply.is_some_and(|g| {
            let current = self.failed_live_apply_generation;
            if current == g {
                self.failed_live_apply_floor = None;
            }
            current == g
        });
        FreezeRelease {
            gap_released,
            floor_cleared,
        }
    }

    /// Advance the cursor from a LIVE realtime apply.
    ///
    /// Same monotonic advance as [`Self::set_sync_cursor`], except it is held back by
    /// the two live-path freezes — a live row proves only what it itself carries:
    ///
    /// * **Pull gap open** ⇒ suppressed entirely. A row observed after a subscription
    ///   interruption proves nothing about the rows the interruption swallowed.
    /// * **Failed-apply floor set** ⇒ clamped strictly below it. The failed row is
    ///   only still reachable while it sits ABOVE the cursor. A floor of `0` has no
    ///   "strictly below" to clamp to and suppresses the advance outright — the safe
    ///   direction, and unreachable anyway: the cloud sequence starts at 1, and
    ///   arming is refused for a seq at or below the cursor.
    ///
    /// The catch-up replay uses `set_sync_cursor` directly: it *has* fetched the
    /// whole window, so its advance is authoritative and unaffected by either.
    /// Returns whether the cursor actually moved.
    pub fn advance_live_cursor(&mut self, cursor: u64) -> bool {
        if self.pull_gap_open {
            return false;
        }
        let capped = match self.failed_live_apply_floor {
            Some(floor) => cursor.min(floor.saturating_sub(1)),
            None => cursor,
        };
        let before = self.state.last_sync_cursor;
        self.set_sync_cursor(capped);
        self.state.last_sync_cursor != before
    }

    /// Remember that a catch-up request failed, with the wait the cloud asked for if it
    /// sent one (the longest if several arrive before it is read).
    pub fn note_cloud_refusal(&mut self, retry_after: Option<std::time::Duration>) {
        let longest = self
            .cloud_refusal
            .and_then(|r| r.retry_after)
            .max(retry_after);
        self.cloud_refusal = Some(CloudRefusal {
            retry_after: longest,
        });
    }

    /// Record whether the last pull was refused because the workspace lacks cloud migration 49
    /// (see [`crate::pull::replay::MISSING_AUTHOR_COLUMNS`]); a pull that goes through clears it.
    pub fn note_author_columns_missing(&mut self, missing: bool) {
        self.author_columns_missing = missing;
    }

    /// Remember that the cloud refused a request because the access token expired.
    /// Returns whether this starts an expiry (false when one is already recorded), so the
    /// caller logs it once.
    pub fn note_jwt_expired(&mut self) -> bool {
        self.jwt_expired_reported = true;
        if self.sign_in_expiry.is_some() {
            return false;
        }
        self.sign_in_expiry = Some(SignInExpiry {
            since: Instant::now(),
            next: SignInNext::Waiting,
        });
        true
    }

    /// Ends the recorded expiry (the sign-in was refreshed, the person signed in again or
    /// signed out) and returns how long it lasted (`None` when none was recorded).
    pub fn end_sign_in_expiry(&mut self) -> Option<Duration> {
        self.sign_in_expiry.take().map(|e| e.since.elapsed())
    }

    /// What is true of the recorded expiry, if there is one.
    pub fn sign_in_expiry_next(&self) -> Option<SignInNext> {
        self.sign_in_expiry.map(|e| e.next)
    }

    /// Set what is true of the recorded expiry; returns whether it changed (`false` when
    /// none is recorded or it already was so). A sign-in that must be done again by the
    /// person is not left by a refresh outcome.
    pub fn set_sign_in_expiry_next(&mut self, next: SignInNext) -> bool {
        match self.sign_in_expiry.as_mut() {
            Some(e) if e.next != next && e.next != SignInNext::SignInAgain => {
                e.next = next;
                true
            }
            _ => false,
        }
    }

    /// The expired sign-in cannot be refreshed by the device: the person must sign in
    /// again. Returns whether this is news (so the caller logs it once).
    pub fn note_sign_in_needs_person(&mut self) -> bool {
        match self.sign_in_expiry.as_mut() {
            Some(e) if e.next != SignInNext::SignInAgain => {
                e.next = SignInNext::SignInAgain;
                true
            }
            _ => false,
        }
    }

    /// Deletes and membership removals this device still owes the cloud. Rows still to be
    /// pushed are not tracked by the state and are not counted.
    pub fn queued_removals(&self) -> usize {
        self.state.pending_deletes.len() + self.state.pending_member_removals.len()
    }

    /// The text for the status pill while the sign-in is refused as expired: the reason,
    /// what happens next, and how many deletes and removals are queued. `None` when it is
    /// not expired.
    pub fn sign_in_expired_summary(&self) -> Option<String> {
        let next = match self.sign_in_expiry?.next {
            SignInNext::Waiting => "It has not been refreshed yet.",
            SignInNext::Refreshing => "This device is refreshing it now.",
            SignInNext::RetryLater => "The last refresh failed and will be tried again.",
            SignInNext::SignInAgain => "Sign in again to continue.",
        };
        let queued = match self.queued_removals() {
            0 => String::new(),
            n => format!(" {n} delete(s) and removal(s) are waiting to be sent."),
        };
        Some(format!(
            "Your sync sign-in has expired, so nothing is sent or received. {next}{queued}"
        ))
    }

    /// Whether the cloud has said the access token expired since the last
    /// [`Self::take_jwt_expired`].
    pub fn jwt_expired_reported(&self) -> bool {
        self.jwt_expired_reported
    }

    /// Clear the "JWT expired" report; returns whether there was one.
    pub fn take_jwt_expired(&mut self) -> bool {
        std::mem::take(&mut self.jwt_expired_reported)
    }

    /// The request failure noted since the last call, if any. A catch-up cycle clears it
    /// when it starts and its task reads it, inside the cycle's lock, when it ends: one
    /// cycle's failure is never attributed to another.
    pub fn take_cloud_refusal(&mut self) -> Option<CloudRefusal> {
        self.cloud_refusal.take()
    }

    /// Return the last recorded `relationships` sweep cursor, if any (T10).
    pub fn last_rel_cursor(&self) -> Option<u64> {
        self.state.last_rel_cursor
    }

    /// What this device knows about the node rows below the node cursor that may still
    /// commit late (see [`crate::pull::replay::OverlapState`]).
    pub fn node_overlap(&self) -> crate::pull::replay::OverlapState {
        self.state.node_overlap
    }

    /// Keep what a node replay learned about the rows below the cursor, once every row it
    /// read has been applied. Persisted by the next `save`.
    pub fn keep_node_overlap(&mut self, overlap: crate::pull::replay::OverlapState) {
        self.state.node_overlap = overlap;
    }

    /// The relationship counterpart of [`Self::node_overlap`].
    pub fn rel_overlap(&self) -> crate::pull::replay::OverlapState {
        self.state.rel_overlap
    }

    /// The relationship counterpart of [`Self::keep_node_overlap`].
    pub fn keep_rel_overlap(&mut self, overlap: crate::pull::replay::OverlapState) {
        self.state.rel_overlap = overlap;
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
    /// never received, and drop the membership base with them (see
    /// [`Self::forget_database_history`]). `db_epoch` is a stable per-DB stamp (the DB
    /// file's creation time). Returns `true` only when it actually dropped something
    /// worth logging; the first run (no prior epoch) records the epoch without a
    /// meaningful reset. Caller persists via `save`.
    pub fn reset_cursors_if_db_changed(&mut self, db_epoch: &str) -> bool {
        if self.state.db_epoch.as_deref() == Some(db_epoch) {
            return false;
        }
        let dropped = self.forget_database_history();
        self.state.db_epoch = Some(db_epoch.to_string());
        dropped
    }

    /// Tie the state to the database it is used with, by the stamp on the database's
    /// settings node: first half of renewing it. `in_database` is the stamp read there
    /// (`None` when the database holds none) and `fresh` the new one the caller is about to
    /// write there. When this state recorded a stamp and the database holds another, or
    /// none (and not the one a crash left half written, see [`SyncStateData::db_stamp_next`]),
    /// it is not the database the state describes (restored from a backup, rebuilt, or
    /// overwritten in place, which a changed file would not show): everything recorded
    /// about the old one is dropped ([`Self::forget_database_history`]). A state with no
    /// recorded stamp (the first session, or a state from before stamps) has nothing to
    /// disagree with.
    ///
    /// The caller saves, writes `fresh` into the database, and then calls
    /// [`Self::commit_db_stamp`]. Returns `true` when it dropped something worth logging.
    pub fn begin_db_stamp(&mut self, in_database: Option<&str>, fresh: &str) -> bool {
        // Verified again only by the commit that follows the fresh stamp reaching the
        // database: a stamp that could not be read or written leaves it unverified.
        self.stamp_verified = false;
        let known = |stamp: &Option<String>| stamp.is_some() && stamp.as_deref() == in_database;
        let foreign = self.state.db_stamp.is_some()
            && !known(&self.state.db_stamp)
            && !known(&self.state.db_stamp_next);
        let dropped = foreign && self.forget_database_history();
        if foreign || (!known(&self.state.db_stamp) && known(&self.state.db_stamp_next)) {
            // The stamp the database carries is now the one the state goes by: a foreign
            // database's, or the pending one a crash left in the database. Keeping the
            // older stamp and replacing the pending one would leave the stamp the database
            // holds recorded nowhere.
            self.state.db_stamp = in_database.map(str::to_string);
        }
        self.state.db_stamp_next = Some(fresh.to_string());
        dropped
    }

    /// Compare the write generation the database carries (`None` when it holds none) with
    /// the one this state recorded. A database that carries an older one, or none, where
    /// the state recorded one is an earlier copy of the database (restored under the same
    /// stamp, which only a session start renews): everything recorded about the later
    /// contents is dropped ([`Self::forget_database_history`]), so no note the copy lacks
    /// is owed as a cloud delete. A state with no recorded generation has nothing to
    /// disagree with. The state then goes by the database's generation. Returns `true`
    /// when it dropped something worth logging.
    pub fn check_db_generation(&mut self, in_database: Option<u64>) -> bool {
        let older = self
            .state
            .db_generation
            .is_some_and(|recorded| in_database.is_none_or(|held| held < recorded));
        let dropped = older && self.forget_database_history();
        self.state.db_generation = in_database;
        dropped
    }

    /// The write generation this state recorded for the database.
    pub fn db_generation(&self) -> Option<u64> {
        self.state.db_generation
    }

    /// The database holds this generation: record it. Called after the database write
    /// landed, never before, so the database never carries a lower one than the state.
    pub fn record_db_generation(&mut self, generation: u64) {
        self.state.db_generation = Some(generation);
    }

    /// The fresh stamp is in the database: it is the stamp the state goes by.
    pub fn commit_db_stamp(&mut self) {
        if let Some(next) = self.state.db_stamp_next.take() {
            self.state.db_stamp = Some(next);
            self.stamp_verified = true;
        }
    }

    /// Forget what this state recorded about the contents of the database it tracked: both
    /// cursors, the cloud membership edges it holds, and the removals and deletes owed.
    ///
    /// The recorded cloud edges are the base the connect-time reconcile judges a REMOVAL
    /// against ("recorded as synced, absent here, so removed here"), and the owed removals
    /// are intentions of the old database. A restored or rebuilt database that kept them
    /// would read every membership it lost as a removal and delete the cloud's edges. The
    /// base is learned again from what the cloud and the database both hold. Returns
    /// whether there was anything to drop.
    fn forget_database_history(&mut self) -> bool {
        // Only the membership edges: the parent edges are the evidence a move is judged by,
        // and a database that lost memberships is not a database that lost moves.
        let membership: Vec<String> = self
            .edge_endpoints
            .iter()
            .filter(|(id, (collection, member))| {
                **id == crate::push::postgrest::member_of_edge_id(collection, member)
            })
            .map(|(id, _)| id.clone())
            .collect();
        let dropped = self.state.last_sync_cursor.is_some()
            || self.state.last_rel_cursor.is_some()
            || !membership.is_empty()
            || !self.state.pending_member_removals.is_empty()
            || !self.state.held_hard_deletes.is_empty()
            || !self.state.held_node_refetches.is_empty()
            || !self.state.held_tombstones.is_empty()
            || !self.state.pending_deletes.is_empty()
            || !self.synced_ids.is_empty();
        self.state.last_sync_cursor = None;
        self.state.last_rel_cursor = None;
        self.state.node_overlap = Default::default();
        self.state.rel_overlap = Default::default();
        self.state.pending_member_removals.clear();
        // A removal held for the old database would delete a note the restored one
        // holds again.
        self.state.held_hard_deletes.clear();
        self.state.held_node_refetches.clear();
        self.drop_held_tombstones();
        self.held_retries.clear();
        self.clear_waiting_edges();
        // A delete queued for the old database would tombstone, for everyone, a note the
        // restored database holds again.
        self.state.pending_deletes.clear();
        // The record of what the old database held: a restored database that kept it would
        // read every note it lacks as a delete made here and tombstone it for everyone.
        self.forget_all_synced_ids();
        for id in membership {
            self.unindex_edge(&id);
            self.edge_endpoints.remove(&id);
            self.edges_dirty.remove(&id);
            self.edges_removed.insert(id);
        }
        dropped
    }

    /// The name this device puts on the links it writes (see [`SyncStateData::device_id`]).
    /// Made and saved on first use. `None` only when the name could not be saved: a name
    /// that is not kept would differ after a restart and so never match, which is the
    /// same as sending none.
    pub fn device_id(&mut self) -> Option<String> {
        if let Some(id) = &self.state.device_id {
            return Some(id.clone());
        }
        let id = uuid::Uuid::new_v4().to_string();
        self.state.device_id = Some(id.clone());
        match self.save() {
            Ok(()) => Some(id),
            Err(e) => {
                self.state.device_id = None;
                tracing::warn!(error = %e, "could not save this device's name for its links — they are sent without one");
                None
            }
        }
    }

    /// This device's bound PersonNode id, if the identity bind has completed.
    pub fn bound_person_id(&self) -> Option<&str> {
        self.state.bound_person_id.as_deref()
    }

    /// Record the person and account of a bind that landed: `bound_person_id` is the
    /// signed-in session's person, `local_person_id` and the account (`account_uid`)
    /// are the binding's.
    ///
    /// A removal in force belongs to the account it was applied to: while the
    /// database is removed, a bind by another account records that account's person
    /// for its session but does not take over the binding's person and account. So
    /// another account can never lift that removal, however often it signs in again;
    /// "Sign out and unbind" ends it.
    pub fn set_bound_person_id(&mut self, person_node_id: &str, uid: &str) {
        self.state.bound_person_id = Some(person_node_id.to_string());
        self.mirror_bound_person();
        let own = crate::chat_sync::private_collection_id(person_node_id);
        self.chat_setting.set_own_collection(Some(&own));
        // A private collection recorded for another person is not this person's.
        if self.chat_setting.private_collection().as_deref() != Some(own.as_str()) {
            self.chat_setting.set_private_collection(None);
        }
        let removed = matches!(
            self.state.workspace_terminal,
            Some(WorkspaceTerminal::Removed | WorkspaceTerminal::RemovedPendingWipe)
        );
        let another_account = self
            .state
            .local_uid
            .as_deref()
            .is_some_and(|bound| bound != uid);
        if !(removed && another_account) {
            self.state.local_person_id = Some(person_node_id.to_string());
            self.state.local_uid = Some(uid.to_string());
        }
        self.mirror_local_person();
        // Keep the ORIGINAL instant across a sign-out and sign-in: nodes made in
        // between are still this workspace's never-synced nodes.
        if self.state.bound_at.is_none() {
            self.state.bound_at = Some(Utc::now());
        }
    }

    /// End the signed-in session's identity (a sign-out): forget the session's person
    /// and its private collection. The binding stays: the database is still bound to
    /// its workspace for the same account (`account_uid`, `local_person_id`), so the
    /// same account signing in again keeps its first-sync consent. Only an unbind
    /// (`clear_workspace_binding`) ends the binding. Caller persists via `save`.
    pub fn clear_bound_person_id(&mut self) {
        self.state.bound_person_id = None;
        self.mirror_bound_person();
        self.mirror_local_person();
        self.set_workspace_role(None);
        self.chat_setting.set_own_collection(None);
    }

    /// The signed-in person's role in the bound workspace, as last read.
    pub fn workspace_role(&self) -> Option<&WorkspaceRole> {
        self.state.workspace_role.as_ref()
    }

    /// Record the role a status check read (`None`: the check named none). Returns whether
    /// it changed. Caller persists via `save`.
    pub fn set_workspace_role(&mut self, role: Option<WorkspaceRole>) -> bool {
        if self.state.workspace_role == role {
            return false;
        }
        self.state.workspace_role = role;
        *self
            .workspace_role
            .write()
            .unwrap_or_else(|e| e.into_inner()) = self.state.workspace_role.clone();
        true
    }

    /// A shared view of [`Self::workspace_role`], for a reader that cannot take the
    /// state's lock: it follows every change.
    pub fn workspace_role_handle(&self) -> Arc<std::sync::RwLock<Option<WorkspaceRole>>> {
        self.workspace_role.clone()
    }

    /// A shared view of the bound person ([`Self::bound_person_id`]), for a reader that
    /// cannot take the state's lock: it follows every sign-in and sign-out.
    pub fn bound_person_handle(&self) -> Arc<std::sync::RwLock<Option<String>>> {
        self.bound_person.clone()
    }

    /// A shared view of the binding's person ([`Self::local_person_id`]), for a reader that
    /// cannot take the state's lock. Unlike [`Self::bound_person_handle`] it survives a
    /// sign-out: it follows a bind and an unbind only.
    pub fn local_person_handle(&self) -> Arc<std::sync::RwLock<Option<String>>> {
        self.local_person.clone()
    }

    fn mirror_local_person(&self) {
        *self.local_person.write().unwrap_or_else(|e| e.into_inner()) =
            self.local_person_id().map(str::to_string);
    }

    fn mirror_bound_person(&self) {
        *self.bound_person.write().unwrap_or_else(|e| e.into_inner()) =
            self.state.bound_person_id.clone();
    }

    /// The workspace display name recorded at bind, if any.
    pub fn workspace_name(&self) -> Option<&str> {
        self.state.workspace_name.as_deref()
    }

    /// The local seeded person a member never pushes, if one was recorded.
    pub fn local_seed_person_id(&self) -> Option<&str> {
        self.state.local_seed_person_id.as_deref()
    }

    /// Whether the local seeded person was already adopted into the bound person.
    pub fn local_seed_adopted(&self) -> bool {
        self.state.local_seed_adopted
    }

    /// Record that the local seeded person was adopted into the bound person.
    /// Caller persists via `save`.
    pub fn set_local_seed_adopted(&mut self, adopted: bool) {
        self.state.local_seed_adopted = adopted;
    }

    /// Record what the bind step learned about the workspace and the local
    /// person this device must not push. Caller persists via `save`.
    pub fn set_bind_record(&mut self, workspace_name: &str, local_seed_person_id: Option<&str>) {
        self.state.workspace_name = Some(workspace_name.to_string());
        // The first recorded seed stays: a later bind must not swap in another person.
        if self.state.local_seed_person_id.is_none() {
            self.state.local_seed_person_id = local_seed_person_id.map(str::to_string);
        }
    }

    /// Forget the recorded local seed and its adoption: the workspace owner has
    /// none, since the owner's first local person is the one bound. Caller persists
    /// via `save`.
    pub fn clear_local_seed(&mut self) {
        self.state.local_seed_person_id = None;
        self.state.local_seed_adopted = false;
    }

    /// Forget the workspace name and the bound person after an unbind. The local
    /// seed and whether it was adopted stay: they describe this database, and once
    /// the seed is archived a later bind could not find it again. Caller persists
    /// via `save`.
    pub fn clear_bind_record(&mut self) {
        self.clear_bound_person_id();
        self.state.workspace_name = None;
        self.clear_unconfirmed_roots();
        self.clear_parked();
    }

    /// Record seeded roots as held back until the workspace's copy arrives (a member's
    /// bind, ADR-106). Caller persists via `save`.
    pub fn hold_unconfirmed_roots<'a>(&mut self, ids: impl IntoIterator<Item = &'a String>) {
        let mut set = self
            .unconfirmed_roots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for id in ids {
            if set.insert(id.clone()) {
                self.state.unconfirmed_roots.push(id.clone());
            }
        }
    }

    /// The workspace's copy of `node_id` arrived (or is known to be there): it is no
    /// longer held back.
    pub fn confirm_root_in_cloud(&mut self, node_id: &str) {
        if self.parked.contains_key(node_id) {
            // A parked row keeps its hold until it is released by `unpark_row_up_to`.
            return;
        }
        let mut set = self
            .unconfirmed_roots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if set.remove(node_id) {
            self.state.unconfirmed_roots.retain(|id| id != node_id);
        }
    }

    /// Read the parked rows from their table (and move any an earlier build kept in the state
    /// file into it), and hold their nodes back from every push (the hold is in memory, derived
    /// from the table, so it cannot be lost with a state file that was not saved).
    fn load_parked(&mut self) -> Result<(), anyhow::Error> {
        let mut rows: Vec<(String, i64, String)> = Vec::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT node_id, version, body FROM parked_rows")
                .context("failed to prepare the parked rows read")?;
            let found = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })
                .context("failed to read the parked rows")?;
            for row in found {
                rows.push(row.context("failed to read a parked row")?);
            }
        }
        for (id, version, body) in rows {
            let parked = serde_json::from_str::<ParkedRow>(&body).unwrap_or_else(|e| {
                // An unreadable row is kept, held and shown, never dropped: the cursor has
                // passed it, so it is the only record of that row.
                tracing::error!(node_id = %id, error = %e, "a parked row could not be read: its node stays held back and the status shows it");
                ParkedRow {
                    row: serde_json::Value::Null,
                    reason: format!("the stored row could not be read: {e}"),
                    version,
                    existed_locally: false,
                    field: String::new(),
                    node_type: String::new(),
                }
            });
            self.parked_sizes.insert(id.clone(), body.len());
            self.parked_bytes = self.parked_bytes.saturating_add(body.len());
            self.parked.insert(id, parked);
        }
        // Rows an earlier build kept in the state file move into the table, and the file is
        // rewritten without them at once: left there until some later save, a row released and
        // a restart in between would bring it back (a tombstoned one would recreate a node).
        let legacy = std::mem::take(&mut self.state.parked_rows);
        let migrated = !legacy.is_empty();
        for (id, parked) in legacy {
            if !self.parked.contains_key(&id) {
                self.store_parked(&id, &parked)?;
                let size = serde_json::to_string(&parked)?.len();
                self.parked_sizes.insert(id.clone(), size);
                self.parked_bytes = self.parked_bytes.saturating_add(size);
                self.parked.insert(id, parked);
            }
        }
        if migrated {
            self.save()
                .context("failed to rewrite the state file without the migrated parked rows")?;
        }
        let held: Vec<String> = self.parked.keys().cloned().collect();
        let mut set = self
            .unconfirmed_roots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        set.extend(held);
        Ok(())
    }

    /// Write a parked row to its table, durable against power loss before this returns: the
    /// cursor lives in the fsynced state file, so a row the cursor has passed must not be a row
    /// the disk may not have (the connection's usual `synchronous=NORMAL` survives a process
    /// crash only). `synchronous=FULL` is set for this one write and put back.
    fn store_parked(&self, id: &str, parked: &ParkedRow) -> Result<(), anyhow::Error> {
        let body = serde_json::to_string(parked)?;
        self.conn
            .pragma_update(None, "synchronous", "FULL")
            .context("failed to make the parked row write durable")?;
        let written = self.conn.execute(
            "INSERT OR REPLACE INTO parked_rows (node_id, version, bytes, body) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![id, parked.version, body.len() as i64, body],
        );
        let restored = self.conn.pragma_update(None, "synchronous", "NORMAL");
        written.context("failed to store a parked row")?;
        restored.context("failed to restore the connection's synchronous setting")?;
        Ok(())
    }

    /// Retry the table deletes that failed earlier (a released row, a reset): until they
    /// succeed the rows are gone from memory and from the hold, and would only come back at a
    /// load. Called before every later parked-row write and by the retry pass.
    pub fn flush_parked_deletes(&mut self) {
        if self.pending_clear && self.empty_parked_table() {
            self.pending_clear = false;
        }
        let ids: Vec<String> = self.pending_row_deletes.iter().cloned().collect();
        for id in ids {
            if self
                .conn
                .execute("DELETE FROM parked_rows WHERE node_id = ?1", [&id])
                .is_ok()
            {
                self.pending_row_deletes.remove(&id);
            }
        }
    }

    /// Empty the table: a delete, and failing that dropping and recreating it.
    fn empty_parked_table(&self) -> bool {
        self.conn.execute("DELETE FROM parked_rows", []).is_ok()
            || self
                .conn
                .execute_batch(
                    "DROP TABLE IF EXISTS parked_rows;
                     CREATE TABLE parked_rows (node_id TEXT PRIMARY KEY, version INTEGER NOT NULL, bytes INTEGER NOT NULL, body TEXT NOT NULL);",
                )
                .is_ok()
    }

    /// Set `row` (the cloud row of `node_id`, serialized) aside because core refused it, and
    /// hold the node back from every push: the workspace keeps its copy untouched and this
    /// device sends nothing about the node until the row applies. The row is written to its own
    /// table at once (durable before this returns; no rewrite of the state file). A row older
    /// than the one already parked for the node does not replace it. Returns `Ok(false)`, parking
    /// nothing, when [`MAX_PARKED_ROWS`] other rows or [`MAX_PARKED_BYTES`] are already parked;
    /// `Err` when the row could not be stored.
    pub fn park_row(
        &mut self,
        node_id: &str,
        row: serde_json::Value,
        reason: &str,
        version: i64,
        existed_locally: bool,
        field: (&str, &str),
    ) -> Result<bool, anyhow::Error> {
        self.flush_parked_deletes();
        if self.pending_clear {
            anyhow::bail!(
                "the parked-rows table has not been emptied yet: nothing is parked until it is"
            );
        }
        let held = self.parked.get(node_id);
        if held.is_some_and(|h| h.version > version) {
            return Ok(true);
        }
        // The same row refused for the same reason again: nothing to write.
        if held.is_some_and(|h| {
            h.version == version
                && h.reason == reason
                && h.field == field.0
                && h.node_type == field.1
        }) {
            return Ok(true);
        }
        // What the first parking saw stays: a node that was here then is still one that may
        // have been deleted here since, whatever newer row is parked over the old one.
        let existed = existed_locally || held.is_some_and(|h| h.existed_locally);
        let parked = ParkedRow {
            row,
            reason: reason.to_string(),
            version,
            existed_locally: existed,
            field: field.0.to_string(),
            node_type: field.1.to_string(),
        };
        let size = serde_json::to_string(&parked)?.len();
        let replaced = self.parked_sizes.get(node_id).copied().unwrap_or(0);
        let was_held = held.is_some_and(|h| is_held_reason(&h.reason));
        let present = held.is_some();
        let (held_rows, held_bytes) = self.held_totals();
        if is_held_reason(reason) {
            if size > MAX_HELD_BYTES {
                return Ok(false);
            }
            // Room is made by dropping the held rows oldest in the workspace: a held row never
            // stops the pull.
            let (mut rows, mut bytes) = (held_rows, held_bytes);
            if was_held {
                rows -= 1;
                bytes = bytes.saturating_sub(replaced);
            }
            while rows >= MAX_HELD_ROWS || bytes.saturating_add(size) > MAX_HELD_BYTES {
                let Some(oldest) = self.oldest_held_row(node_id) else {
                    break;
                };
                let freed = self.parked_sizes.get(&oldest).copied().unwrap_or(0);
                tracing::warn!(node_id = %oldest, "the list of comments and replies held on this device is full: the one oldest in the workspace is dropped to make room (it is applied again only by a full catch-up)");
                self.unpark_row_up_to(&oldest, i64::MAX);
                rows -= 1;
                bytes = bytes.saturating_sub(freed);
            }
        } else {
            let others = self.parked.len() - held_rows - usize::from(present && !was_held);
            let other_bytes = self
                .parked_bytes
                .saturating_sub(held_bytes)
                .saturating_sub(if was_held { 0 } else { replaced });
            if others >= MAX_PARKED_ROWS || other_bytes.saturating_add(size) > MAX_PARKED_BYTES {
                return Ok(false);
            }
        }
        self.store_parked(node_id, &parked)?;
        // A delete still pending for this id must not remove the row just stored.
        self.pending_row_deletes.remove(node_id);
        self.parked_writes += 1;
        self.parked_bytes = self
            .parked_bytes
            .saturating_sub(replaced)
            .saturating_add(size);
        self.parked_sizes.insert(node_id.to_string(), size);
        self.parked.insert(node_id.to_string(), parked);
        self.unconfirmed_roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(node_id.to_string());
        Ok(true)
    }

    /// How many held rows (see [`is_held_reason`]) are parked, and their bytes.
    fn held_totals(&self) -> (usize, usize) {
        self.parked
            .iter()
            .filter(|(_, p)| is_held_reason(&p.reason))
            .fold((0, 0), |(rows, bytes), (id, _)| {
                (
                    rows + 1,
                    bytes + self.parked_sizes.get(id).copied().unwrap_or(0),
                )
            })
    }

    /// The held row oldest in the workspace (lowest `sync_seq`, then id), other than `keep`.
    fn oldest_held_row(&self, keep: &str) -> Option<String> {
        self.parked
            .iter()
            .filter(|(id, p)| id.as_str() != keep && is_held_reason(&p.reason))
            .min_by_key(|(id, p)| {
                (
                    p.row
                        .get("sync_seq")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(i64::MIN),
                    id.as_str(),
                )
            })
            .map(|(id, _)| id.clone())
    }

    /// How many parked-row writes were made (tests).
    #[doc(hidden)]
    pub fn parked_store_writes(&self) -> u64 {
        self.parked_writes
    }

    /// The parked row of one node.
    pub fn parked_row(&self, node_id: &str) -> Option<ParkedRow> {
        self.parked.get(node_id).cloned()
    }

    /// The node ids of the parked rows.
    pub fn parked_ids(&self) -> Vec<String> {
        self.parked.keys().cloned().collect()
    }

    /// The parked rows, by node id (every row cloned: for tests and small sets).
    pub fn parked_rows(&self) -> Vec<(String, ParkedRow)> {
        self.parked
            .iter()
            .map(|(id, row)| (id.clone(), row.clone()))
            .collect()
    }

    /// The text for the status pill while rows are parked: which fields to declare, as plain
    /// identifiers (`type.field`), at most ten, and how many comments wait for their author.
    /// `None` when nothing is parked, or only rows held for their link.
    pub fn parked_fields_summary(&self) -> Option<String> {
        if self.parked.is_empty() {
            return None;
        }
        let prefix = crate::declarations::PROBLEM_PREFIX;
        let (refused, rest): (Vec<&ParkedRow>, Vec<&ParkedRow>) = self
            .parked
            .values()
            .filter(|p| !is_held_reason(&p.reason))
            .partition(|p| p.reason.starts_with(REFUSED_PREFIX));
        let without_author = self
            .parked
            .values()
            .filter(|p| p.reason.starts_with(HELD_FOR_AUTHOR_PREFIX))
            .count();
        let (problems, waiting): (Vec<&ParkedRow>, Vec<&ParkedRow>) =
            rest.into_iter().partition(|p| p.reason.starts_with(prefix));
        let limited = |mut names: Vec<String>| {
            names.sort();
            names.dedup();
            let more = names.len().saturating_sub(10);
            names.truncate(10);
            let mut list = names.join(", ");
            if more > 0 {
                list.push_str(&format!(" and {more} more"));
            }
            list
        };
        let mut parts = Vec::new();
        if !waiting.is_empty() {
            let list = limited(
                waiting
                    .iter()
                    .map(|p| {
                        if p.field.is_empty() {
                            "(unreadable)".to_string()
                        } else {
                            format!("{}.{}", p.node_type, p.field)
                        }
                    })
                    .collect(),
            );
            parts.push(format!(
                "{} synced item(s) are waiting for fields this device does not have: {list}. Add each field to its type here, or change the item on a device that has the field (that device then sends its definition).",
                waiting.len()
            ));
        }
        if !refused.is_empty() {
            let list = limited(
                refused
                    .iter()
                    .map(|p| {
                        let why: String = p
                            .reason
                            .trim_start_matches(REFUSED_PREFIX)
                            .chars()
                            .take(160)
                            .collect();
                        format!("{} ({why})", p.node_type)
                    })
                    .collect(),
            );
            parts.push(format!(
                "{} synced item(s) were refused and are not applied: {list}. They stay untouched in the workspace and are tried again the next time the app starts.",
                refused.len()
            ));
        }
        if !problems.is_empty() {
            let list = limited(
                problems
                    .iter()
                    .map(|p| p.reason.trim_start_matches(prefix).to_string())
                    .collect(),
            );
            parts.push(format!(
                "{} synced item(s) are not applied: {list}. Make the two definitions the same, or remove one.",
                problems.len()
            ));
        }
        if without_author > 0 {
            parts.push(format!(
                "{without_author} comment(s) or reply(ies) wait for their author from the workspace and are applied once the workspace records one."
            ));
        }
        // Only rows held for their link (see [`HELD_FOR_LINK_PREFIX`]): nothing to show.
        (!parts.is_empty()).then(|| parts.join(" "))
    }

    /// The text for the status pill while typed edges wait past the bound for an item that has
    /// not arrived (kept waiting edges at [`MAX_CATCH_UP_RETRIES`]: the relationship cursor has
    /// passed them, and they are not applied). `None` when none is. A kept edge is forgotten when
    /// it applies or can no longer apply, which takes it out of this text.
    pub fn waiting_edges_summary(&self) -> Option<String> {
        let mut kinds: Vec<String> = self
            .waiting_edges()
            .into_iter()
            .filter(|e| {
                e.waited >= MAX_CATCH_UP_RETRIES
                    && crate::typed_edges::is_typed_edge(&e.in_node, &e.out_node, &e.rel_type)
            })
            .map(|e| e.rel_type)
            .collect();
        if kinds.is_empty() {
            return None;
        }
        let count = kinds.len();
        kinds.sort();
        kinds.dedup();
        let more = kinds.len().saturating_sub(5);
        kinds.truncate(5);
        let mut list = kinds.join(", ");
        if more > 0 {
            list.push_str(&format!(" and {more} more"));
        }
        Some(format!(
            "{count} relationship(s) between items are not applied: an item each names has not arrived on this device ({list}). Each applies when its item arrives."
        ))
    }

    /// The one text for the status pill: the parked rows' and the refused edges' notices,
    /// whichever exist. `None` when there is neither.
    pub fn status_notice(&self) -> Option<String> {
        let parts: Vec<String> = [
            self.author_columns_missing.then(|| {
                format!(
                    "Sync is stopped: {}.",
                    crate::pull::replay::MISSING_AUTHOR_COLUMNS
                )
            }),
            self.sign_in_expired_summary(),
            self.parked_fields_summary(),
            self.refused_edges_summary(),
            self.waiting_edges_summary(),
            self.held_typed_removals_summary(),
        ]
        .into_iter()
        .flatten()
        .collect();
        if parts.is_empty() {
            None
        } else {
            Some(parts.join(" "))
        }
    }

    /// Record how many typed edges removed here while offline were not deleted in the workspace
    /// because there were more than one reconcile may delete (0 clears the notice).
    pub fn set_held_typed_removals(&mut self, count: usize) {
        self.held_typed_removals = count;
    }

    /// The text for the status pill while removals made here are held back (see
    /// [`Self::set_held_typed_removals`]). `None` when none is.
    pub fn held_typed_removals_summary(&self) -> Option<String> {
        if self.held_typed_removals == 0 {
            return None;
        }
        Some(format!(
            "{} relationship(s) removed on this device while it was offline were not removed in the workspace: that many at once looks like a restored or rebuilt database, not an edit. They stay in the workspace and may come back here; remove them again if they should go.",
            self.held_typed_removals
        ))
    }

    /// How many rows are parked.
    pub fn parked_row_count(&self) -> usize {
        self.parked.len()
    }

    /// The node's row (or a tombstone or delete of it) was applied: a parked entry of version
    /// `up_to` or older is dropped (from the table too) and the node released from the push
    /// hold. A newer parked entry stays. Pass `i64::MAX` for a delete, which supersedes any
    /// parked version.
    pub fn unpark_row_up_to(&mut self, node_id: &str, up_to: i64) {
        if self
            .parked
            .get(node_id)
            .is_some_and(|held| held.version <= up_to)
        {
            self.parked.remove(node_id);
            let size = self.parked_sizes.remove(node_id).unwrap_or(0);
            self.parked_bytes = self.parked_bytes.saturating_sub(size);
            if let Err(e) = self
                .conn
                .execute("DELETE FROM parked_rows WHERE node_id = ?1", [node_id])
            {
                // Released in memory regardless (the node is not held, the row is not applied
                // again); the table row is deleted as soon as the store allows it.
                self.pending_row_deletes.insert(node_id.to_string());
                tracing::error!(node_id, error = %e, "a released parked row could not be deleted from its table; the delete is retried before the next parked-row write");
            }
            self.confirm_root_in_cloud(node_id);
        }
    }

    /// Forget every parked row (the workspace's data was reset or left).
    fn clear_parked(&mut self) {
        self.parked.clear();
        self.parked_sizes.clear();
        self.parked_bytes = 0;
        self.pending_row_deletes.clear();
        if !self.empty_parked_table() {
            self.pending_clear = true;
            tracing::error!("the parked-rows table could not be emptied (the workspace was reset or left); it is retried before the next parked-row write");
        }
    }

    /// Test hook (not for production code): make every DELETE on the parked-rows table fail
    /// (`true`) or work again (`false`), as a store with a write fault would.
    #[doc(hidden)]
    pub fn block_parked_deletes(&self, block: bool) {
        self.conn
            .execute_batch(if block {
                "CREATE TRIGGER IF NOT EXISTS parked_no_delete BEFORE DELETE ON parked_rows BEGIN SELECT RAISE(ABORT, 'blocked'); END;"
            } else {
                "DROP TRIGGER IF EXISTS parked_no_delete;"
            })
            .unwrap();
    }

    /// Test hook (not for production code): make the next parking fail, as a store that cannot be
    /// written would.
    #[doc(hidden)]
    pub fn break_parked_storage(&self) {
        self.conn.execute_batch("DROP TABLE parked_rows").unwrap();
    }

    /// The workspace holds `node_id` and a pull kept this device's own row over it (a
    /// person's edit of a seeded root): the hold goes, and so does the sweep mark a
    /// member's bind stamped for the row. That mark claimed a point the device and the
    /// workspace held the same content at, which they never did; left in place, the sweep
    /// would read the workspace's row at a version tie as a plain fast-forward and write
    /// the edit over its different content. With no mark the first-contact guard decides.
    /// Does nothing for a root that is not held.
    pub fn release_kept_root(&mut self, node_id: &str) {
        if !self.is_unconfirmed_root(node_id) {
            return;
        }
        self.confirm_root_in_cloud(node_id);
        if let Some(entry) = self.nodes.get_mut(node_id) {
            entry.last_synced_cloud_version = 0;
            self.mark_dirty(node_id);
        }
    }

    fn clear_unconfirmed_roots(&mut self) {
        self.unconfirmed_roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.state.unconfirmed_roots.clear();
    }

    /// Is `node_id` a seeded root recorded at bind whose workspace copy has not arrived?
    pub fn is_unconfirmed_root(&self, node_id: &str) -> bool {
        self.unconfirmed_roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(node_id)
    }

    /// A shared view of the held-back roots, for the built-in gate (no state lock).
    pub fn unconfirmed_roots_handle(&self) -> Arc<std::sync::Mutex<HashSet<String>>> {
        self.unconfirmed_roots.clone()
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

    /// The never-joined collections the reconcile removed as restricted without the
    /// person ([`SyncStateData::restricted_away_collections`]).
    pub fn restricted_away_collections(&self) -> &[String] {
        &self.state.restricted_away_collections
    }

    /// Replace the record of never-joined collections removed as restricted. Stored
    /// sorted and deduplicated.
    pub fn set_restricted_away_collections(&mut self, mut collections: Vec<String>) {
        collections.sort();
        collections.dedup();
        self.state.restricted_away_collections = collections;
    }

    /// Record how the membership reconcile's accessibility probe went. Returns true
    /// exactly when a failure opens a new streak (so it is logged once per streak); a
    /// clean probe ends the streak.
    pub fn note_collection_probe(&mut self, failed: bool) -> bool {
        let opened = failed && !self.collection_probe_failing;
        self.collection_probe_failing = failed;
        opened
    }

    /// Do not walk these collections opened again before `until`.
    pub fn defer_reopen(&mut self, ids: &[String], until: std::time::Instant) {
        for id in ids {
            self.reopen_deferred.insert(id.clone(), until);
        }
    }

    /// May the collection opened again be walked at `now`? A deferral that has run out
    /// is forgotten.
    pub fn reopen_due(&mut self, id: &str, now: std::time::Instant) -> bool {
        match self.reopen_deferred.get(id) {
            Some(until) if *until > now => false,
            Some(_) => {
                self.reopen_deferred.remove(id);
                true
            }
            None => true,
        }
    }

    /// Whether the last accessibility probe failed (a failure streak is open).
    pub fn collection_probe_failing(&self) -> bool {
        self.collection_probe_failing
    }

    /// The suspect wholesale loss the membership reconcile is waiting to corroborate.
    pub fn suspect_collection_loss(&self) -> Option<&crate::pull::membership::SuspectLoss> {
        self.state.suspect_collection_loss.as_ref()
    }

    /// Record (or, with `None`, end) the suspect wholesale loss. Caller persists via
    /// `save`.
    pub fn set_suspect_collection_loss(
        &mut self,
        loss: Option<crate::pull::membership::SuspectLoss>,
    ) {
        self.state.suspect_collection_loss = loss;
    }

    // ── Workspace status and the removal wipe ─────────────────────────────────

    /// When this database first bound a person to its workspace, if recorded.
    pub fn bound_at(&self) -> Option<DateTime<Utc>> {
        self.state.bound_at
    }

    /// The path of the metadata file this state is saved to.
    pub fn file_path(&self) -> &Path {
        &self.file_path
    }

    /// The persisted stop state (suspended or removed), `None` while active.
    pub fn workspace_terminal(&self) -> Option<WorkspaceTerminal> {
        self.state.workspace_terminal
    }

    /// Record the stop state. The first removal also records when it was applied.
    /// Caller persists via `save`.
    pub fn set_workspace_terminal(&mut self, terminal: WorkspaceTerminal) {
        if terminal == WorkspaceTerminal::RemovedPendingWipe && self.state.removal_at.is_none() {
            self.state.removal_at = Some(Utc::now());
        }
        self.state.workspace_terminal = Some(terminal);
    }

    /// Back to active. Caller persists via `save`.
    pub fn clear_workspace_terminal(&mut self) {
        self.state.workspace_terminal = None;
        self.state.removal_at = None;
    }

    /// Put back a removal instant read earlier (undoing a state change that could
    /// not be saved).
    pub fn restore_removal_at(&mut self, at: Option<DateTime<Utc>>) {
        self.state.removal_at = at;
    }

    /// When the removal was first applied, if one is in progress or done.
    pub fn removal_at(&self) -> Option<DateTime<Utc>> {
        self.state.removal_at
    }

    /// The account this database is bound for, surviving a sign-out; cleared by an
    /// unbind. `None` when the database was never bound.
    pub fn account_uid(&self) -> Option<&str> {
        self.state.local_uid.as_deref()
    }

    /// The person node the wipe must keep: the one this database bound, even after a
    /// sign-out cleared the bound id.
    pub fn local_person_id(&self) -> Option<&str> {
        self.state
            .local_person_id
            .as_deref()
            .or(self.state.bound_person_id.as_deref())
    }

    /// Ids of the nodes this database has actually synced with its workspace: a
    /// confirmed push or a pull that landed (`last_synced_cloud_version > 0`). A
    /// node whose entry is still at version zero never reached the cloud and is not
    /// in this set. This is the node half of the synced-state map the
    /// removal wipe is driven by.
    pub fn synced_node_ids(&self) -> HashSet<String> {
        self.nodes
            .values()
            .filter(|n| n.last_synced_cloud_version > 0)
            .map(|n| n.node_id.clone())
            .collect()
    }

    /// Forget everything the workspace gave this database: the per-node and edge
    /// maps, both cursors, the collection set, queued cloud deletes and the pull
    /// freezes. The bound identity (`bound_person_id`, the account, `bound_at`) and
    /// the stop state stay, because "Sign out and unbind" is the step that ends them.
    ///
    /// Without the cursor reset, re-binding the same workspace after a wipe would skip
    /// every row below the old cursor and the database would stay empty. Caller
    /// persists via `save`.
    pub fn reset_workspace_data(&mut self) {
        self.clear_unconfirmed_roots();
        self.clear_parked();
        for id in self.nodes.keys().cloned().collect::<Vec<_>>() {
            self.removed.insert(id);
        }
        self.nodes.clear();
        self.dirty.clear();
        for id in self.edge_endpoints.keys().cloned().collect::<Vec<_>>() {
            self.edges_removed.insert(id);
        }
        self.edge_endpoints.clear();
        self.edges_by_node.clear();
        self.edges_dirty.clear();
        self.clear_typed_edges();
        // The text this device pushed to the workspace goes with the workspace's data:
        // the person no longer has access to it (the removal wipe saves what the cloud
        // never received separately). Applied by the next `save`.
        self.pushed_ids.clear();
        self.pushed_clear_pending = true;
        self.state.last_sync_cursor = None;
        self.state.last_rel_cursor = None;
        self.state.node_overlap = Default::default();
        self.state.rel_overlap = Default::default();
        self.state.known_collections.clear();
        self.state.restricted_away_collections.clear();
        self.state.suspect_collection_loss = None;
        self.state.pending_deletes.clear();
        self.forget_all_synced_ids();
        self.state.pending_member_removals.clear();
        self.state.held_hard_deletes.clear();
        self.state.held_node_refetches.clear();
        self.drop_held_tombstones();
        self.held_retries.clear();
        self.clear_waiting_edges();
        self.pull_gap_open = false;
        self.subscription_covering = false;
        self.failed_live_apply_floor = None;
    }

    /// End the binding to the workspace: forget the bound identity and when it was
    /// bound, lift the stop state and reset the synced-state map and cursors. Used by the unbind, so a later bind starts
    /// clean. Caller persists via `save`.
    pub fn clear_workspace_binding(&mut self) {
        self.clear_bound_person_id();
        self.state.local_person_id = None;
        self.mirror_local_person();
        self.state.local_uid = None;
        self.state.bound_at = None;
        self.state.workspace_terminal = None;
        self.state.removal_at = None;
        // The choice belongs to the workspace being left; the next one starts unread
        // (blocking) and is read from that workspace's cloud row.
        self.state.sync_ai_chats = None;
        self.chat_setting.set_unreadable();
        self.state.known_chat_ids.clear();
        self.state.chat_child_ids.clear();
        self.state.created_here_chat_ids.clear();
        self.state.private_collection_id = None;
        self.chat_setting.clear_known();
        // The map and cursors describe the old workspace; the next one starts clean.
        self.reset_workspace_data();
    }

    // ── "Sync AI chats" (ADR-085 §4) ──────────────────────────────────────────

    /// The shared cell behind the choice. Gates are built from a clone of it.
    pub fn chat_sync_setting(&self) -> ChatSyncSetting {
        self.chat_setting.clone()
    }

    /// The last value read from the cloud, for display: `None` when never read. Not what
    /// the gates use (they use the shared cell, which only a cloud read sets).
    pub fn sync_ai_chats(&self) -> Option<bool> {
        self.state.sync_ai_chats
    }

    /// Record a value READ FROM THE CLOUD (or just written to it) and publish it to every
    /// gate. Caller persists via `save`.
    pub fn set_sync_ai_chats(&mut self, on: bool) {
        self.state.sync_ai_chats = Some(on);
        self.chat_setting.set_read(Some(on));
    }

    /// The cloud value could not be read: every gate blocks chats until it can be. The
    /// cached display value is kept. Caller persists via `save` if it wants the ids saved.
    pub fn set_sync_ai_chats_unreadable(&mut self) {
        self.chat_setting.set_unreadable();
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

    /// Queue `node_id`'s delete last in the outbox, moving it there when it is already
    /// queued: a delete that waits for its parent's goes behind it. Caller persists via
    /// `save`.
    pub fn queue_pending_delete_last(&mut self, node_id: &str) {
        self.clear_pending_delete(node_id);
        self.state.pending_deletes.push(node_id.to_owned());
    }

    /// Node ids still owed a cloud delete, oldest first.
    pub fn pending_deletes(&self) -> &[String] {
        &self.state.pending_deletes
    }

    // ── Synced ids: the record a lost local delete is recovered from ───────────

    /// Record that the cloud holds `node_id` live and this device has it too. Called
    /// wherever a sync mark is confirmed (a push ack, a pull that landed). Held in memory
    /// until the next flush.
    pub fn record_synced_id(&mut self, node_id: &str) {
        if self.synced_ids.insert(node_id.to_owned()) {
            self.synced_ids_removed.remove(node_id);
            self.synced_ids_dirty.insert(node_id.to_owned());
        }
    }

    /// Drop `node_id` from the record: the cloud has settled its delete, or the pull took
    /// the note away here, so a missing note is no longer a delete owed.
    pub fn forget_synced_id(&mut self, node_id: &str) {
        self.lost_suspects.remove(node_id);
        if self.synced_ids.remove(node_id) {
            self.synced_ids_dirty.remove(node_id);
            self.synced_ids_removed.insert(node_id.to_owned());
        }
    }

    /// Drop the whole record (the database it described is gone).
    fn forget_all_synced_ids(&mut self) {
        self.synced_ids.clear();
        self.synced_ids_dirty.clear();
        self.synced_ids_removed.clear();
        self.synced_ids_clear_pending = true;
        self.lost_suspects.clear();
    }

    /// Drop these ids from the record: the pull took the notes away here (a subtree
    /// dropped for a lost collection or a cloud delete), so their absence is not a delete
    /// this device owes.
    pub fn forget_synced_ids<'a>(&mut self, ids: impl IntoIterator<Item = &'a String>) {
        for id in ids {
            self.forget_synced_id(id);
        }
    }

    /// Has the cloud been seen to hold `node_id` live (see [`Self::record_synced_id`])?
    pub fn has_synced_id(&self, node_id: &str) -> bool {
        self.synced_ids.contains(node_id)
    }

    /// How many ids the record holds.
    pub fn synced_id_count(&self) -> usize {
        self.synced_ids.len()
    }

    /// The shared count of events the push consumer has not finished handling; the
    /// consumer keeps it, [`Self::lost_deletes`] reads it.
    pub fn intake_pending_handle(&self) -> Arc<AtomicUsize> {
        self.intake_pending.clone()
    }

    /// How long an id must have been missing before it is owed (tests shorten it).
    pub fn set_lost_delete_confirm_after(&mut self, after: Duration) {
        self.lost_confirm_after = after;
    }

    /// The recorded ids `present` does not hold and the outbox does not already owe: the ids
    /// [`Self::lost_deletes`] would read as missing. A caller whose `present` is a listing
    /// confirms these against the local store first (see
    /// `crate::push::supabase::park_lost_deletes`).
    pub fn unlisted_synced_ids(&self, present: &HashSet<String>) -> Vec<String> {
        let owed: HashSet<&String> = self.state.pending_deletes.iter().collect();
        self.synced_ids
            .iter()
            .filter(|id| !present.contains(*id) && !owed.contains(*id))
            .cloned()
            .collect()
    }

    /// The deletes this device lost: ids recorded as held by the cloud that are gone from
    /// the local store (`present` is every id the store holds) and are not already in the
    /// outbox.
    ///
    /// This is a recovery for a delete event that never reached the push consumer (the
    /// broadcast skipped it), and it is only as good as the record. It is deliberately slow
    /// to conclude, and answers nothing (`Err`) when it cannot be trusted:
    /// - before THIS session has tied the state to the database it runs against (the
    ///   stamp was read and the fresh one written, see [`Self::commit_db_stamp`]): the
    ///   record might describe another database;
    /// - while the push consumer still has events it has not finished handling: a removal
    ///   the pull made, or a delete made here, may be among them;
    /// - when the answer would be most of the record (more than `MASS_LOSS_FLOOR` ids and
    ///   more than half of it): that is a restored, replaced or emptied database the stamp
    ///   did not tell apart, not a person's deletes. Nothing is owed then, on this pass
    ///   or any until the record shrinks or the daemon restarts.
    ///
    /// An id missing for the first time is only suspected; it is owed once a later pass,
    /// at least the confirm delay on and with nothing queued at either, still finds it
    /// missing. `now` is the time of this pass.
    pub fn lost_deletes(
        &mut self,
        present: &HashSet<String>,
        now: Instant,
    ) -> Result<LostDeletes, LostDeletesRefused> {
        if !self.stamp_verified {
            self.lost_suspects.clear();
            return Err(LostDeletesRefused::DatabaseNotTied);
        }
        if self
            .intake_pending
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
        {
            self.lost_suspects.clear();
            return Err(LostDeletesRefused::EventsPending);
        }
        let missing = self.unlisted_synced_ids(present);
        if missing.len() > MASS_LOSS_FLOOR && missing.len() * 2 > self.synced_ids.len() {
            self.lost_suspects.clear();
            return Err(LostDeletesRefused::MostOfTheRecord {
                lost: missing.len(),
                recorded: self.synced_ids.len(),
            });
        }
        let mut confirmed: Vec<String> = Vec::new();
        let mut suspects: HashMap<String, Instant> = HashMap::with_capacity(missing.len());
        for id in missing {
            match self.lost_suspects.get(&id) {
                Some(since) if now.saturating_duration_since(*since) >= self.lost_confirm_after => {
                    // Stays suspected as of its first sighting until it is parked or the
                    // note is back, so what a pass's cap leaves over is owed again next
                    // pass, not suspected afresh.
                    suspects.insert(id.clone(), *since);
                    confirmed.push(id);
                }
                Some(since) => {
                    suspects.insert(id, *since);
                }
                None => {
                    suspects.insert(id, now);
                }
            }
        }
        let waiting = suspects.len() - confirmed.len();
        self.lost_suspects = suspects;
        confirmed.sort();
        Ok(LostDeletes { confirmed, waiting })
    }

    /// Park a cloud hard delete of `node_id` whose local removal was held back, for a
    /// retry. Idempotent. Caller persists via `save`.
    pub fn hold_hard_delete(&mut self, node_id: &str) {
        if !self.state.held_hard_deletes.iter().any(|id| id == node_id) {
            self.state.held_hard_deletes.push(node_id.to_owned());
            self.rearm_held_retries(HeldItem::HardDelete, node_id);
        }
    }

    /// The held hard delete was applied, or no longer applies (the node is gone, or the
    /// cloud holds the row again).
    pub fn release_hard_delete(&mut self, node_id: &str) {
        self.state.held_hard_deletes.retain(|id| id != node_id);
        self.rearm_held_retries(HeldItem::HardDelete, node_id);
    }

    /// Node ids whose cloud hard delete is still to be applied here, oldest first.
    pub fn held_hard_deletes(&self) -> &[String] {
        &self.state.held_hard_deletes
    }

    /// Park a node whose cut live row must be fetched by id. Idempotent. Caller
    /// persists via `save`.
    pub fn hold_node_refetch(&mut self, node_id: &str) {
        if !self
            .state
            .held_node_refetches
            .iter()
            .any(|id| id == node_id)
        {
            self.state.held_node_refetches.push(node_id.to_owned());
            self.rearm_held_retries(HeldItem::NodeRefetch, node_id);
        }
    }

    /// The held node was fetched whole (or the cloud no longer has it).
    pub fn release_node_refetch(&mut self, node_id: &str) {
        self.state.held_node_refetches.retain(|id| id != node_id);
        self.rearm_held_retries(HeldItem::NodeRefetch, node_id);
    }

    /// Node ids still to be fetched by id, oldest first.
    pub fn held_node_refetches(&self) -> &[String] {
        &self.state.held_node_refetches
    }

    /// Park a cloud tombstone of `node_id` whose local removal the tenant's access check
    /// refused, for a retry at each catch-up. Idempotent. Caller persists via `save`.
    pub fn hold_tombstone(&mut self, node_id: &str) {
        // Held again: its journal group is live, so it is no longer waiting to be released.
        self.dropped_held_removals.retain(|id| id != node_id);
        if !self.state.held_tombstones.iter().any(|id| id == node_id) {
            self.state.held_tombstones.push(node_id.to_owned());
            self.rearm_held_retries(HeldItem::Tombstone, node_id);
        }
    }

    /// The held tombstone was applied, or no longer applies (the cloud row is live again
    /// or gone).
    pub fn release_tombstone(&mut self, node_id: &str) {
        self.state.held_tombstones.retain(|id| id != node_id);
        self.rearm_held_retries(HeldItem::Tombstone, node_id);
    }

    /// Empty the held list, remembering the removals so their journal groups are released
    /// once the caller has saved the cleared state.
    fn drop_held_tombstones(&mut self) {
        for id in std::mem::take(&mut self.state.held_tombstones) {
            if !self.dropped_held_removals.contains(&id) {
                self.dropped_held_removals.push(id);
            }
        }
    }

    /// Release the journal groups of every held removal dropped from this state since the
    /// last call (a database change, a restore, an unbind, a reset). Call it after the
    /// cleared state is saved: a state that could not be saved still lists them, and
    /// their protection must stay. Only this database's removals are released: the journal
    /// file is shared with the user's other databases. Two accepted edge cases: a crash
    /// between the save and this call leaves a group held (text is never lost, only kept),
    /// and removals are matched by root id alone, so two databases holding the same root id
    /// share one hold.
    pub fn release_dropped_held_removals(
        &mut self,
        journal: &crate::conflict_journal::ConflictJournal,
    ) {
        if !self.dropped_held_removals.is_empty() {
            journal.release_held_removals(&std::mem::take(&mut self.dropped_held_removals));
        }
    }

    /// Node ids whose cloud tombstone is still to be applied here, oldest first.
    pub fn held_tombstones(&self) -> &[String] {
        &self.state.held_tombstones
    }

    /// Whether a catch-up retries the held `kind` item `node_id` now: it has been retried fewer
    /// than [`MAX_CATCH_UP_RETRIES`] times without settling, or the last retry is at least
    /// [`HELD_RETRY_AFTER`] ago.
    pub fn held_retry_due(&self, kind: HeldItem, node_id: &str) -> bool {
        self.held_retries
            .get(&(kind, node_id.to_owned()))
            .is_none_or(|(n, at)| *n < MAX_CATCH_UP_RETRIES || at.elapsed() >= HELD_RETRY_AFTER)
    }

    /// A catch-up retried the held `kind` item `node_id` and it is still held. Returns `true`
    /// when this retry reached the bound (the caller says so, once).
    pub fn note_held_retry_failed(&mut self, kind: HeldItem, node_id: &str) -> bool {
        let (n, at) = self
            .held_retries
            .entry((kind, node_id.to_owned()))
            .or_insert((0, Instant::now()));
        *at = Instant::now();
        if *n >= MAX_CATCH_UP_RETRIES {
            return false;
        }
        *n += 1;
        *n == MAX_CATCH_UP_RETRIES
    }

    /// Test hook (not for production code): make every held item's last retry `by` older.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn age_held_retries(&mut self, by: Duration) {
        for (_, at) in self.held_retries.values_mut() {
            if let Some(earlier) = at.checked_sub(by) {
                *at = earlier;
            }
        }
    }

    /// Something about the held `kind` item `node_id` changed (a new cloud event held it
    /// again, or it was released): the catch-ups retry it again from the start.
    pub fn rearm_held_retries(&mut self, kind: HeldItem, node_id: &str) {
        self.held_retries.remove(&(kind, node_id.to_owned()));
    }

    /// Record that each of `edges` (pulled edges still waiting for a node) held the
    /// relationship cursor through one more catch-up, keeping the whole row, and return each
    /// edge's count (at most [`MAX_CATCH_UP_RETRIES`]) and whether this catch-up brought it
    /// to the bound. Written durably (`synchronous=FULL`) in one transaction before this
    /// returns: the caller lets the cursor, which lives in the fsynced state file, pass an
    /// edge at the bound, and the edge must then be on disk. `Err` when nothing could be
    /// written; the caller then lets none pass.
    pub fn note_edges_waited(
        &mut self,
        edges: &[WaitingEdge],
    ) -> Result<Vec<(u32, bool)>, anyhow::Error> {
        if edges.is_empty() {
            return Ok(Vec::new());
        }
        self.conn
            .pragma_update(None, "synchronous", "FULL")
            .context("failed to make the waiting edge write durable")?;
        let written = (|| -> Result<Vec<(u32, bool)>, anyhow::Error> {
            let tx = self.conn.unchecked_transaction()?;
            let mut counts = Vec::with_capacity(edges.len());
            for edge in edges {
                let before: u32 = tx
                    .query_row(
                        "SELECT waited FROM waiting_edges WHERE edge_id = ?1",
                        params![edge.edge_id],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                let now = (before + 1).min(MAX_CATCH_UP_RETRIES);
                tx.execute(
                    "INSERT OR REPLACE INTO waiting_edges \
                     (edge_id, rel_type, in_node, out_node, seq, row, waited) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        edge.edge_id,
                        edge.rel_type,
                        edge.in_node,
                        edge.out_node,
                        edge.seq,
                        edge.row,
                        now
                    ],
                )?;
                counts.push((
                    now,
                    before < MAX_CATCH_UP_RETRIES && now == MAX_CATCH_UP_RETRIES,
                ));
            }
            tx.commit()?;
            Ok(counts)
        })();
        let restored = self.conn.pragma_update(None, "synchronous", "NORMAL");
        let counts = written.context("failed to record the waiting edges")?;
        restored.context("failed to restore the connection's synchronous setting")?;
        Ok(counts)
    }

    /// Every kept waiting edge (see [`Self::note_edges_waited`]), lowest `sync_seq` first.
    pub fn waiting_edges(&self) -> Vec<WaitingEdge> {
        let Ok(mut stmt) = self.conn.prepare(
            "SELECT edge_id, rel_type, in_node, out_node, seq, row, waited FROM waiting_edges \
             ORDER BY seq, edge_id",
        ) else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map([], |r| {
            Ok(WaitingEdge {
                edge_id: r.get(0)?,
                rel_type: r.get(1)?,
                in_node: r.get(2)?,
                out_node: r.get(3)?,
                seq: r.get(4)?,
                row: r.get(5)?,
                waited: r.get(6)?,
            })
        }) else {
            return Vec::new();
        };
        rows.filter_map(Result::ok).collect()
    }

    /// Forget the kept waiting edges `edge_ids`: each applied, or left the buffer.
    pub fn forget_waiting_edges(&mut self, edge_ids: &[String]) {
        for id in edge_ids {
            if let Err(e) = self
                .conn
                .execute("DELETE FROM waiting_edges WHERE edge_id = ?1", params![id])
            {
                tracing::error!(error = %e, edge_id = %id, "a waiting edge record could not be deleted");
            }
        }
    }

    /// Replace the stored cloud row of the kept waiting edge `edge_id` (the workspace's row
    /// read again), keeping its count.
    pub fn replace_waiting_edge_row(&mut self, edge_id: &str, row: &str) {
        if let Err(e) = self.conn.execute(
            "UPDATE waiting_edges SET row = ?2 WHERE edge_id = ?1",
            params![edge_id, row],
        ) {
            tracing::error!(error = %e, edge_id = %edge_id, "a waiting edge record could not be updated");
        }
    }

    /// The kept waiting edge `edge_id`, if any.
    pub fn waiting_edge(&self, edge_id: &str) -> Option<WaitingEdge> {
        self.conn
            .query_row(
                "SELECT edge_id, rel_type, in_node, out_node, seq, row, waited FROM waiting_edges \
                 WHERE edge_id = ?1",
                params![edge_id],
                |r| {
                    Ok(WaitingEdge {
                        edge_id: r.get(0)?,
                        rel_type: r.get(1)?,
                        in_node: r.get(2)?,
                        out_node: r.get(3)?,
                        seq: r.get(4)?,
                        row: r.get(5)?,
                        waited: r.get(6)?,
                    })
                },
            )
            .ok()
    }

    /// Test hook (not for production code): make the next waiting-edge write fail, as a store
    /// that cannot be written would.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn break_waiting_edges_storage(&self) {
        self.conn.execute_batch("DROP TABLE waiting_edges").unwrap();
    }

    /// Forget every kept waiting edge (the workspace's data left this database).
    fn clear_waiting_edges(&mut self) {
        if let Err(e) = self.conn.execute("DELETE FROM waiting_edges", []) {
            tracing::error!(error = %e, "the waiting edge records could not be cleared");
        }
    }

    /// Park a collection removal made here: `member` left `collection`, and the cloud
    /// edge is still owed a delete. Idempotent. Caller persists via `save`.
    pub fn mark_pending_member_removal(&mut self, collection: &str, member: &str) {
        if !self.has_pending_member_removal(collection, member) {
            self.state
                .pending_member_removals
                .push((collection.to_owned(), member.to_owned()));
        }
    }

    /// The owed delete landed, was refused, or no longer applies.
    pub fn clear_pending_member_removal(&mut self, collection: &str, member: &str) {
        self.state
            .pending_member_removals
            .retain(|(c, m)| !(c == collection && m == member));
    }

    /// Is a delete of this membership still owed to the cloud?
    pub fn has_pending_member_removal(&self, collection: &str, member: &str) -> bool {
        self.state
            .pending_member_removals
            .iter()
            .any(|(c, m)| c == collection && m == member)
    }

    /// Every removal still owed to the cloud, as `(collection, member)`, oldest first.
    pub fn pending_member_removals(&self) -> &[(String, String)] {
        &self.state.pending_member_removals
    }

    // ── Per-node state ────────────────────────────────────────────────────────

    /// Return the sync state for `node_id`, if tracked.
    pub fn get_node_state(&self, node_id: &str) -> Option<&NodeSyncState> {
        self.nodes.get(node_id)
    }

    /// Record convergence with the cloud row: advance the synced version.
    ///
    /// Call this ONLY when this device's row and the cloud row are known to have
    /// held the same content at `cloud_version` — a confirmed push, or a pull apply
    /// that landed (or was recognised as this device's own echo). Consumers read
    /// [`NodeSyncState::last_synced_cloud_version`] as evidence of exactly that; see
    /// its docs for what a call made without it costs.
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
        }
        self.mark_dirty(node_id);
        self.record_synced_id(node_id);
    }

    /// [`Self::mark_synced`] for a pull that WROTE the local row: `mark_version` is the
    /// sweep mark (local version space, possibly below the row after a version tie the
    /// cloud won) and `landed_local_version` the version the local row now holds with
    /// the cloud's content. The second is recorded as the confirmed version, so a
    /// removal before the next push sweep still sees the row as the cloud's text.
    ///
    /// A landing normally bumps the local version by exactly one. When the row had moved
    /// further than that past the version last confirmed, it had local changes the
    /// landing did not account for (a move not yet pushed, or an edit the cloud's text
    /// replaced): the node is flagged `pending_move` so the push sweep still visits it.
    pub fn mark_synced_landed(
        &mut self,
        node_id: &str,
        mark_version: u64,
        landed_local_version: u64,
    ) {
        let prior_confirmed = self
            .nodes
            .get(node_id)
            .map_or(0, |n| n.confirmed_local_version);
        self.mark_synced_echo(node_id, mark_version, landed_local_version);
        if prior_confirmed > 0 && landed_local_version > prior_confirmed + 1 {
            if let Some(entry) = self.nodes.get_mut(node_id) {
                entry.pending_move = true;
            }
        }
    }

    /// [`Self::mark_synced_landed`] for a cloud row the local row already held (this
    /// device's own write coming back): nothing was overwritten, so nothing is pending.
    pub fn mark_synced_echo(
        &mut self,
        node_id: &str,
        mark_version: u64,
        landed_local_version: u64,
    ) {
        self.mark_synced(node_id, mark_version);
        self.confirm_landed(node_id, landed_local_version);
        // The workspace's copy of a seeded root a member's bind held back has arrived.
        self.confirm_root_in_cloud(node_id);
    }

    /// Does `node_id` have a local change the push sweep must still settle (see
    /// [`NodeSyncState::pending_move`])?
    pub fn has_pending_move(&self, node_id: &str) -> bool {
        self.nodes.get(node_id).is_some_and(|n| n.pending_move)
    }

    /// A change of `node_id`'s parent edge could not be sent to the cloud (the live push
    /// of the edge failed): keep the node in the push sweep until the cloud shows its
    /// parent. Only a note the cloud already holds is flagged; a note it does not hold is
    /// sent whole (with its parent) by the sweep anyway. Held in memory and written by
    /// [`Self::flush_owed_edge`] or the next state save; the caller flushes, because the
    /// flag is the only record of the change and has to outlive a restart.
    pub fn mark_pending_move(&mut self, node_id: &str) {
        let Some(entry) = self.nodes.get_mut(node_id) else {
            return;
        };
        if entry.last_synced_cloud_version == 0 || entry.pending_move {
            return;
        }
        entry.pending_move = true;
        self.mark_dirty(node_id);
    }

    /// The sweep has settled the parent edges of these nodes: the flag goes.
    pub fn clear_pending_moves<'a>(&mut self, node_ids: impl IntoIterator<Item = &'a String>) {
        for id in node_ids {
            if let Some(entry) = self.nodes.get_mut(id) {
                if entry.pending_move {
                    entry.pending_move = false;
                    self.mark_dirty(id);
                }
            }
        }
    }

    /// A local write placed `child` under `parent` (`removed` false) or took it out from
    /// under `parent` (`removed` true) at `at` (the time the live push saw the write, which
    /// can be later than the write when the consumer lags). A write that leaves the note
    /// under the parent already recorded is a reorder and changes nothing; with nothing
    /// recorded yet the first write seen counts as the move. Only
    /// a note with a state row is tracked (an unsynced one has no cloud edge to be
    /// compared with). See [`NodeSyncState::local_parent`].
    pub fn note_local_parent_edge(
        &mut self,
        child: &str,
        parent: &str,
        removed: bool,
        at: DateTime<Utc>,
    ) {
        let Some(entry) = self.nodes.get_mut(child) else {
            return;
        };
        if removed {
            if entry.local_parent.as_deref() == Some(parent) {
                entry.local_parent = None;
                entry.local_parent_since = None;
                self.mark_dirty(child);
            }
        } else if entry.local_parent.as_deref() != Some(parent) {
            entry.local_parent = Some(parent.to_owned());
            entry.local_parent_since = Some(at);
            self.mark_dirty(child);
        }
    }

    /// The cloud changed `child`'s parent here (a pulled move, or the removal of its parent
    /// edge): the move recorded by [`Self::note_local_parent_edge`] no longer describes where
    /// the note is, so it is forgotten. Left in place, a later move of the note back under
    /// the recorded parent would read as a reorder and keep the old time.
    pub fn forget_local_parent(&mut self, child: &str) {
        if let Some(entry) = self.nodes.get_mut(child) {
            if entry.local_parent.is_some() || entry.local_parent_since.is_some() {
                entry.local_parent = None;
                entry.local_parent_since = None;
                self.mark_dirty(child);
            }
        }
    }

    /// When the move that put `child` under `parent` was made, if this device saw it
    /// (see [`Self::note_local_parent_edge`]); `None` when `child` is under another
    /// parent as far as the record goes, or no move was seen.
    pub fn reparented_at(&self, child: &str, parent: &str) -> Option<DateTime<Utc>> {
        let entry = self.nodes.get(child)?;
        if entry.local_parent.as_deref() == Some(parent) {
            entry.local_parent_since
        } else {
            None
        }
    }

    /// A pull landed the cloud's text at LOCAL version `landed_local_version`: the
    /// row now holds exactly the cloud's content there, whatever was confirmed before
    /// (a re-created row can land BELOW an old confirmed version), so it is SET, not
    /// raised, and the write-ahead flag goes.
    pub fn confirm_landed(&mut self, node_id: &str, landed_local_version: u64) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        entry.confirmed_local_version = landed_local_version;
        entry.first_contact_hold = false;
        entry.incoming_from_cloud = false;
        entry.incoming_content = None;
        self.mark_dirty(node_id);
    }

    /// Record that this device's row held exactly the cloud's content at LOCAL
    /// version `local_version` (the version of the snapshot that was pushed, or the
    /// version a pull landed at). Always a local-space number: never derive it from
    /// a cloud version, which runs on an independent counter. Monotonic.
    pub fn confirm_local(&mut self, node_id: &str, local_version: u64) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        if local_version > entry.confirmed_local_version {
            entry.confirmed_local_version = local_version;
        }
        // A push of the row as it stood at a first-contact yield, or of a later edit, put
        // this device's text in the workspace: nothing is held back any more.
        if local_version >= entry.converged_local_version {
            entry.first_contact_hold = false;
        }
        // The write-ahead flag is NOT touched: a push acknowledgement for an older
        // snapshot can arrive while a pull is mid-write, and only the pull's own
        // settle may clear its flag.
        self.mark_dirty(node_id);
    }

    /// Record that a push sweep found the cloud row already holding exactly this
    /// device's content at LOCAL version `local_version`, so the row needs no write
    /// until it changes. Local-space number, monotonic. Does not touch the sweep mark,
    /// which is the OCC base against the cloud's own counter.
    pub fn mark_converged(&mut self, node_id: &str, local_version: u64) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        if local_version > entry.converged_local_version {
            entry.converged_local_version = local_version;
        }
        self.mark_dirty(node_id);
    }

    /// A push sweep yielded a built-in root to the workspace's row at first contact: the
    /// device has now seen that row. Record it as the sync base, so the person's NEXT edit
    /// of the root is an ordinary push at the workspace's version + 1 and the first-contact
    /// guard (which protects the workspace from the device's scaffolding and from the edit
    /// already set aside) no longer stops it.
    ///
    /// `mark_version` is the sweep mark in local version space (the lower of the two
    /// counters, [`crate::pull::supabase::synced_mark_version`]); `local_version` is the
    /// local row's version at the yield, recorded as converged so the edit that was just
    /// set aside is not selected again, across a restart too; `fingerprint` and
    /// `cloud_version` identify the workspace's row (the fingerprint is of the
    /// WORKSPACE's content, not of the device's row), the base a later field-wise merge
    /// compares both sides against. The confirmed version is not raised; the hold is
    /// marked (see [`Self::first_contact_text_held_back`]). The sweep mark is only ever raised. Unlike
    /// [`Self::mark_synced`] it does not claim that the device holds the cloud's text, so
    /// the record a lost local delete is recovered from is left alone.
    pub fn record_first_contact_base(
        &mut self,
        node_id: &str,
        mark_version: u64,
        local_version: u64,
        fingerprint: String,
        cloud_version: u64,
    ) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        if mark_version > entry.last_synced_cloud_version {
            entry.last_synced_cloud_version = mark_version;
        }
        if local_version > entry.converged_local_version {
            entry.converged_local_version = local_version;
        }
        entry.first_contact_hold = true;
        self.record_synced_content(node_id, fingerprint, cloud_version);
    }

    /// Does this device hold text for `node_id` that the workspace does not have, after a
    /// push sweep yielded the node to the workspace's row at first contact
    /// ([`Self::record_first_contact_base`])? That yield records the workspace's row as the
    /// base and marks the hold; the device's row still holds its own text. A push of the
    /// root acknowledged at or past the yield ([`Self::confirm_local`]) or a pull landing
    /// the workspace's row ([`Self::confirm_landed`]) ends it.
    pub fn first_contact_text_held_back(&self, node_id: &str) -> bool {
        self.nodes
            .get(node_id)
            .is_some_and(|n| n.first_contact_hold)
    }

    /// Record the content (see [`crate::merge::content_fingerprint`]) this device and
    /// the cloud now hold in common for `node_id` and the cloud's own version of that
    /// row. Call it wherever a pull
    /// landed the cloud's row or a push was acknowledged, next to the sync mark: it is
    /// the base the field-wise merge compares both sides against.
    pub fn record_synced_content(
        &mut self,
        node_id: &str,
        fingerprint: String,
        cloud_version: u64,
    ) {
        let entry = self
            .nodes
            .entry(node_id.to_owned())
            .or_insert_with(|| NodeSyncState::new(node_id));
        // Acknowledgements and landings can be recorded out of order: an older row never
        // replaces the base of a newer one.
        if cloud_version < entry.synced_cloud_version {
            return;
        }
        entry.synced_content = Some(fingerprint.clone());
        entry.synced_cloud_version = cloud_version;
        self.mark_dirty(node_id);
        self.settle_pushed_edit_against_landing(node_id, &fingerprint, cloud_version);
    }

    // ── Pushed edits (the pushing device's own copy) ────────────────────

    /// Keep `content` as the latest text this device pushed for `node_id`, replacing
    /// any earlier one. Call it where a push of an EDIT to a note the cloud already
    /// held was acknowledged, with the cloud's version after the push. Not for the
    /// first push of a note (a note created here has nothing another device could
    /// have missed that the creation did not carry) and not for text without
    /// anything in it: an emptied note has nothing to lose, and the older text goes.
    ///
    /// Written straight to the table (a small WAL commit, no fsync, like the sync
    /// marks); a failure is logged and never breaks the push.
    pub fn record_pushed_edit(
        &mut self,
        node_id: &str,
        content: &str,
        fingerprint: &str,
        cloud_version: u64,
    ) {
        if content.trim().is_empty() {
            self.forget_pushed_edits(&[node_id.to_owned()]);
            return;
        }
        if self.pushed_clear_pending {
            match self.conn.execute("DELETE FROM pushed_edits", []) {
                Ok(_) => self.pushed_clear_pending = false,
                Err(e) => {
                    tracing::warn!(node_id, error = %e, "sync state: could not clear the pushed edits");
                    return;
                }
            }
        }
        let now = Utc::now().to_rfc3339();
        // The same row pushed again (nothing of it changed): only the version moves, the
        // text is not written a second time.
        if self.pushed_ids.contains(node_id) {
            let same = self
                .conn
                .query_row(
                    "SELECT fingerprint = ?2 FROM pushed_edits WHERE node_id = ?1",
                    params![node_id, fingerprint],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap_or(false);
            if same {
                if let Err(e) = self.conn.execute(
                    "UPDATE pushed_edits SET cloud_version = ?2, pushed_at = ?3 WHERE node_id = ?1",
                    params![node_id, cloud_version as i64, now],
                ) {
                    tracing::warn!(node_id, error = %e, "sync state: could not advance the pushed text");
                }
                return;
            }
        }
        // A text longer than the limit (1 MiB) is cut, with a marker, so one big note is not stored a second time on every push.
        let kept = cap_pushed_text(content);
        let written = self.conn.execute(
            "INSERT INTO pushed_edits \
                (node_id, content, fingerprint, cloud_version, pushed_at, saved) \
             VALUES (?1, ?2, ?3, ?4, ?5, 0) \
             ON CONFLICT(node_id) DO UPDATE SET \
                content = excluded.content, \
                fingerprint = excluded.fingerprint, \
                cloud_version = excluded.cloud_version, \
                pushed_at = excluded.pushed_at, \
                saved = 0",
            params![
                node_id,
                kept.as_ref(),
                fingerprint,
                cloud_version as i64,
                now
            ],
        );
        match written {
            Ok(_) => {
                self.pushed_ids.insert(node_id.to_owned());
            }
            Err(e) => {
                tracing::warn!(node_id, error = %e, "sync state: could not keep the pushed text")
            }
        }
    }

    /// Would a row with `fingerprint` carry a text edit over what this device last
    /// synced of `node_id`? `true` when the synced text is unknown (a base in the old
    /// format counts as unknown unless the row is that very content). A push that only
    /// changed properties or lifecycle (a checkbox, an archive) says `false`.
    pub fn text_differs_from_synced(&self, node_id: &str, fingerprint: &str) -> bool {
        match self
            .nodes
            .get(node_id)
            .and_then(|n| n.synced_content.as_deref())
        {
            Some(synced) if crate::merge::has_text_part(synced) => {
                !crate::merge::same_text(synced, fingerprint)
            }
            // Stored by a build before the text digest: its text cannot be told. A row of
            // exactly that content changed nothing; any other counts as a possible edit.
            Some(synced) => !crate::merge::same_content(synced, fingerprint),
            None => true,
        }
    }

    /// The nodes whose pushed text is already in the conflict journal (the saved flag):
    /// a delete that wrote the copy and then did not finish, or whose notes are gone.
    pub fn saved_pushed_edit_ids(&self) -> Vec<String> {
        let Ok(mut stmt) = self
            .conn
            .prepare("SELECT node_id FROM pushed_edits WHERE saved = 1")
        else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) else {
            return Vec::new();
        };
        rows.filter_map(Result::ok).collect()
    }

    /// Does `node_id` have a pushed-edit record?
    pub fn has_pushed_edit(&self, node_id: &str) -> bool {
        self.pushed_ids.contains(node_id)
    }

    /// The pushed-edit records of `ids` (those that have one).
    pub fn pushed_edits_of(&self, ids: &[String]) -> HashMap<String, PushedEdit> {
        let mut out = HashMap::new();
        for id in ids.iter().filter(|id| self.pushed_ids.contains(*id)) {
            let row = self.conn.query_row(
                "SELECT content, fingerprint, cloud_version, pushed_at, saved \
                 FROM pushed_edits WHERE node_id = ?1",
                params![id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                },
            );
            match row {
                Ok((content, fingerprint, version, pushed_at, saved)) => {
                    out.insert(
                        id.clone(),
                        PushedEdit {
                            node_id: id.clone(),
                            content,
                            fingerprint,
                            cloud_version: version.max(0) as u64,
                            pushed_at: DateTime::parse_from_rfc3339(&pushed_at)
                                .map(|t| t.with_timezone(&Utc))
                                .unwrap_or_else(|_| Utc::now()),
                            saved: saved != 0,
                        },
                    );
                }
                Err(e) => {
                    tracing::warn!(node_id = %id, error = %e, "sync state: could not read the pushed text")
                }
            }
        }
        out
    }

    /// The pushed text of these notes is in the conflict journal now: a retry of the
    /// delete that put it there does not save it again.
    pub fn mark_pushed_edits_saved(&mut self, ids: &[String]) {
        for id in ids.iter().filter(|id| self.pushed_ids.contains(*id)) {
            if let Err(e) = self.conn.execute(
                "UPDATE pushed_edits SET saved = 1 WHERE node_id = ?1",
                params![id],
            ) {
                tracing::warn!(node_id = %id, error = %e, "sync state: could not mark the pushed text saved");
            }
        }
    }

    /// Drop the pushed-edit records of `ids`: the note was deleted here, or its text
    /// was surfaced, or the cloud's text moved past it.
    pub fn forget_pushed_edits(&mut self, ids: &[String]) {
        for id in ids {
            if !self.pushed_ids.remove(id) {
                continue;
            }
            if let Err(e) = self
                .conn
                .execute("DELETE FROM pushed_edits WHERE node_id = ?1", params![id])
            {
                // Keep the id known so a later call retries the delete.
                self.pushed_ids.insert(id.clone());
                tracing::warn!(node_id = %id, error = %e, "sync state: could not drop the pushed text");
            }
        }
    }

    /// A landing of the cloud's row at `cloud_version` with fingerprint `fingerprint`:
    /// a record of an older push is settled by it. The same text (a peer's move or a
    /// property change bumped the version) leaves the record, now at the newer version; other text means the
    /// cloud moved on past what this device pushed, which the device that wrote it did
    /// after reading it, so the record goes.
    fn settle_pushed_edit_against_landing(
        &mut self,
        node_id: &str,
        fingerprint: &str,
        cloud_version: u64,
    ) {
        if !self.pushed_ids.contains(node_id) {
            return;
        }
        let recorded = self.conn.query_row(
            "SELECT fingerprint, cloud_version FROM pushed_edits WHERE node_id = ?1",
            params![node_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
        );
        let Ok((recorded_fp, recorded_version)) = recorded else {
            return;
        };
        if (cloud_version as i64) <= recorded_version {
            return;
        }
        if crate::merge::same_text(&recorded_fp, fingerprint) {
            if let Err(e) = self.conn.execute(
                "UPDATE pushed_edits SET cloud_version = ?2 WHERE node_id = ?1",
                params![node_id, cloud_version as i64],
            ) {
                tracing::warn!(node_id, error = %e, "sync state: could not advance the pushed text");
            }
        } else {
            self.forget_pushed_edits(&[node_id.to_owned()]);
        }
    }

    /// Record, before a pulled row is written locally, that these nodes are about to
    /// come from the cloud: `(id, content fingerprint of the cloud row)`, the fingerprint
    /// as [`crate::pull::supabase::RemoteApply::synced_content`] gives it. Call
    /// [`Self::flush_node_marks`] before the write; settle with
    /// [`Self::settle_incoming`] after it.
    pub fn note_incoming(&mut self, rows: &[(String, Option<String>)]) {
        for (id, content) in rows {
            let entry = self
                .nodes
                .entry(id.clone())
                .or_insert_with(|| NodeSyncState::new(id.as_str()));
            // The latest announced row is the one the local write is about to land.
            entry.incoming_from_cloud = true;
            entry.incoming_content = content.clone();
            self.mark_dirty(id);
        }
    }

    /// Ids of the nodes a pulled row was announced for whose pull has not settled (the
    /// write-ahead flag of [`Self::note_incoming`] is still set): the daemon stopped
    /// between the flag and the settle, so the local row may hold the cloud's row.
    pub fn incoming_node_ids(&self) -> HashSet<String> {
        self.nodes
            .values()
            .filter(|n| n.incoming_from_cloud)
            .map(|n| n.node_id.clone())
            .collect()
    }

    /// The pulled rows are settled (written and marked, or declined): drop the
    /// write-ahead flag. A declined row keeps its own local content, so it must not
    /// stay flagged as the cloud's.
    pub fn settle_incoming(&mut self, node_ids: &[String]) {
        for id in node_ids {
            let drop_entry = match self.nodes.get_mut(id) {
                Some(entry) if entry.incoming_from_cloud => {
                    entry.incoming_from_cloud = false;
                    entry.incoming_content = None;
                    entry.last_synced_cloud_version == 0 && entry.confirmed_local_version == 0
                }
                _ => continue,
            };
            if drop_entry {
                self.remove_node(id);
            } else {
                self.mark_dirty(id);
            }
        }
    }

    /// Write the dirty per-node rows to disk now (a small WAL commit; the JSON state
    /// file is not rewritten). Used where a sync mark must survive a crash that comes
    /// right after it.
    pub fn flush_node_marks(&mut self) -> Result<(), anyhow::Error> {
        self.flush_node_table()
            .with_context(|| format!("failed to flush node sync marks for {:?}", self.file_path))
    }

    /// [`Self::flush_node_marks`] plus the recorded cloud edges, for an owed parent-edge
    /// change: the flag has to survive a restart, and so do the cloud edges this device
    /// knows it holds (recorded in memory when they apply). A move to the top level is
    /// judged against that record after the restart, and a lost one reads as another
    /// device's newer move.
    pub fn flush_owed_edge(&mut self) -> Result<(), anyhow::Error> {
        self.flush_node_marks()?;
        self.flush_edge_table().with_context(|| {
            format!(
                "failed to flush has_child edge endpoints for {:?}",
                self.file_path
            )
        })
    }

    /// The gate that makes a local content write and the sync mark that follows it
    /// one step with respect to the other writer of cloud content. The pull apply
    /// (live row, or a reconnect page) and the forced replace-with-cloud both hold it
    /// across "check the sync point, write the node, record the sync point"; without
    /// it a pull that lands cloud v+1 between the replace's check and its write is
    /// followed by the forced write of v, and the peer's v+1 is gone locally until the
    /// node changes again.
    ///
    /// Clone it out under the `sync_state` lock, DROP that lock, then lock the gate:
    /// the order is always gate, then `sync_state`, never the reverse (the apply path
    /// takes the `sync_state` lock itself for edge endpoints, so holding that lock
    /// across the gate would deadlock).
    pub fn apply_gate(&self) -> Arc<tokio::sync::Mutex<()>> {
        self.apply_gate.clone()
    }

    /// Remove a node's sync state entirely (node was deleted).
    pub fn remove_node(&mut self, node_id: &str) {
        self.nodes.remove(node_id);
        self.dirty.remove(node_id);
        self.removed.insert(node_id.to_owned());
    }

    // ── Batch queries ─────────────────────────────────────────────────────────

    /// Return IDs of nodes whose local version exceeds the last synced version.
    ///
    /// `local_versions` is a `node_id → local_version` snapshot from the local
    /// DB. Nodes absent from the sync state are treated as `synced_v = 0`. Since
    /// the local DB starts node versions at 1, any new local node satisfies
    /// `local_v > 0` and is correctly flagged as unsynced.
    ///
    /// A node is also left out while its local version has not moved past
    /// [`NodeSyncState::converged_local_version`]: a sweep already found the cloud row
    /// holding exactly its content at that version. The sweep mark lives in the cloud's
    /// counter space and the two counters run independently, so a row a pull landed
    /// one version above the cloud's never reaches its mark; without this a restart
    /// would probe every such row again.
    pub fn find_unsynced_nodes(&self, local_versions: &HashMap<String, u64>) -> Vec<String> {
        local_versions
            .iter()
            .filter(|(id, &local_v)| {
                let state = self.nodes.get(*id);
                let synced_v = state.map_or(0, |n| n.last_synced_cloud_version);
                let converged_v = state.map_or(0, |n| n.converged_local_version);
                state.is_some_and(|n| n.pending_move)
                    || (local_v > synced_v && local_v > converged_v)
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

/// In tests, open one libsql database before the first sync state. libsql (core's store)
/// sets SQLite's threading mode, which it can only do before SQLite is first used, and it
/// fails every later store in the process when this table was opened first: a test run
/// filtered to tests that open sync state before a store would otherwise break.
#[cfg(test)]
fn libsql_first() {
    static OPENED: std::sync::Once = std::sync::Once::new();
    OPENED.call_once(|| {
        std::thread::spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("a runtime to open libsql")
                .block_on(async {
                    libsql::Builder::new_local(":memory:")
                        .build()
                        .await
                        .expect("open an in-memory libsql database");
                });
        })
        .join()
        .expect("open libsql first");
    });
}

/// Open (creating if absent) the per-node sync-state table.
fn open_node_table(db_path: &Path) -> Result<Connection, anyhow::Error> {
    #[cfg(test)]
    libsql_first();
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
    // This file holds the full text of pushed edits (`pushed_edits`). A deleted row must not
    // leave its text behind in free pages (a "Delete" of a saved copy promises it is gone).
    conn.pragma_update(None, "secure_delete", "ON")
        .context("failed to set secure_delete=ON")?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS node_sync_state (
            node_id                   TEXT PRIMARY KEY,
            last_synced_cloud_version INTEGER NOT NULL,
            confirmed_local_version   INTEGER NOT NULL DEFAULT 0,
            incoming_from_cloud       INTEGER NOT NULL DEFAULT 0,
            converged_local_version   INTEGER NOT NULL DEFAULT 0,
            synced_content            TEXT,
            synced_cloud_version      INTEGER NOT NULL DEFAULT 0,
            pending_move              INTEGER NOT NULL DEFAULT 0,
            local_parent              TEXT,
            local_parent_since        TEXT,
            incoming_content          TEXT,
            first_contact_hold        INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS has_child_edge_endpoints (
            edge_id   TEXT PRIMARY KEY,
            parent_id TEXT NOT NULL,
            child_id  TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS typed_edges (
            edge_id   TEXT PRIMARY KEY,
            in_node   TEXT NOT NULL,
            out_node  TEXT NOT NULL,
            rel_type  TEXT NOT NULL,
            state     TEXT NOT NULL,
            reason    TEXT NOT NULL DEFAULT '',
            properties TEXT NOT NULL DEFAULT '{}',
            seq       INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS typed_edges_by_in_node ON typed_edges (in_node);
        CREATE TABLE IF NOT EXISTS dismissed_refused_edges (
            edge_id    TEXT PRIMARY KEY,
            reason     TEXT NOT NULL,
            properties TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS synced_ids (
            node_id TEXT PRIMARY KEY
        );
        CREATE TABLE IF NOT EXISTS parked_rows (
            node_id TEXT PRIMARY KEY,
            version INTEGER NOT NULL,
            bytes   INTEGER NOT NULL,
            body    TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS waiting_edges (
            edge_id  TEXT PRIMARY KEY,
            rel_type TEXT NOT NULL,
            in_node  TEXT NOT NULL,
            out_node TEXT NOT NULL,
            seq      INTEGER NOT NULL,
            row      TEXT NOT NULL,
            waited   INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pushed_edits (
            node_id       TEXT PRIMARY KEY,
            content       TEXT NOT NULL,
            fingerprint   TEXT NOT NULL,
            cloud_version INTEGER NOT NULL,
            pushed_at     TEXT NOT NULL,
            saved         INTEGER NOT NULL DEFAULT 0
        )",
    )
    .context("failed to create the sync-state tables")?;
    // A table written by a build that predates the confirmed-version columns would
    // make every start fail at the read below: add them.
    let have: Vec<String> = {
        let mut stmt = conn
            .prepare("SELECT name FROM pragma_table_info('node_sync_state')")
            .context("failed to read node_sync_state columns")?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .context("failed to read node_sync_state columns")?;
        rows.collect::<Result<_, _>>()
            .context("failed to read node_sync_state columns")?
    };
    for (col, definition) in [
        ("confirmed_local_version", "INTEGER NOT NULL DEFAULT 0"),
        ("incoming_from_cloud", "INTEGER NOT NULL DEFAULT 0"),
        ("converged_local_version", "INTEGER NOT NULL DEFAULT 0"),
        ("synced_content", "TEXT"),
        ("synced_cloud_version", "INTEGER NOT NULL DEFAULT 0"),
        ("pending_move", "INTEGER NOT NULL DEFAULT 0"),
        ("local_parent", "TEXT"),
        ("local_parent_since", "TEXT"),
        ("incoming_content", "TEXT"),
        ("first_contact_hold", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        if !have.iter().any(|c| c == col) {
            conn.execute(
                &format!("ALTER TABLE node_sync_state ADD COLUMN {col} {definition}"),
                [],
            )
            .with_context(|| format!("failed to add node_sync_state.{col}"))?;
        }
    }
    // A `typed_edges` table made by an earlier build lacks the columns added since (the table is
    // only created if missing): every write and read of it would fail and the reconcile would
    // silently judge nothing.
    let have: Vec<String> = {
        let mut stmt = conn
            .prepare("SELECT name FROM pragma_table_info('typed_edges')")
            .context("failed to read typed_edges columns")?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .context("failed to read typed_edges columns")?;
        rows.collect::<Result<_, _>>()
            .context("failed to read typed_edges columns")?
    };
    for (col, definition) in [
        ("properties", "TEXT NOT NULL DEFAULT '{}'"),
        ("seq", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        if !have.iter().any(|c| c == col) {
            conn.execute(
                &format!("ALTER TABLE typed_edges ADD COLUMN {col} {definition}"),
                [],
            )
            .with_context(|| format!("failed to add typed_edges.{col}"))?;
        }
    }
    Ok(conn)
}

/// `content`, or its first part with the cut marker when it is longer than
/// [`crate::conflict_journal::PUSHED_TEXT_MAX_BYTES`].
fn cap_pushed_text(content: &str) -> std::borrow::Cow<'_, str> {
    use crate::conflict_journal::{PUSHED_TEXT_CUT_MARKER, PUSHED_TEXT_MAX_BYTES};
    if content.len() <= PUSHED_TEXT_MAX_BYTES {
        return std::borrow::Cow::Borrowed(content);
    }
    let mut end = PUSHED_TEXT_MAX_BYTES - PUSHED_TEXT_CUT_MARKER.len();
    while !content.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!("{}{}", &content[..end], PUSHED_TEXT_CUT_MARKER))
}

/// The ids that have a pushed-edit record (called once at startup).
fn read_pushed_ids(conn: &Connection) -> Result<HashSet<String>, anyhow::Error> {
    let mut stmt = conn
        .prepare("SELECT node_id FROM pushed_edits")
        .context("failed to prepare pushed_edits read")?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .context("failed to query pushed_edits")?;
    let mut ids = HashSet::new();
    for row in rows {
        ids.insert(row.context("failed to read pushed_edits row")?);
    }
    Ok(ids)
}

/// The ids recorded as held by the cloud (called once at startup).
fn read_synced_ids(conn: &Connection) -> Result<HashSet<String>, anyhow::Error> {
    let mut stmt = conn
        .prepare("SELECT node_id FROM synced_ids")
        .context("failed to prepare synced_ids read")?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .context("failed to query synced_ids")?;
    let mut ids = HashSet::new();
    for row in rows {
        ids.insert(row.context("failed to read synced_ids row")?);
    }
    Ok(ids)
}

/// The by-node index of a set of recorded edges (see `SyncStateManager::edges_by_node`).
fn index_edges_by_node(
    edges: &HashMap<String, (String, String)>,
) -> HashMap<String, HashSet<String>> {
    let mut index: HashMap<String, HashSet<String>> = HashMap::new();
    for (id, (a, b)) in edges {
        for node in [a, b] {
            index.entry(node.clone()).or_default().insert(id.clone());
        }
    }
    index
}

/// Where a typed edge stands with the workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedEdgeState {
    /// The workspace holds it (pushed here, or pulled from it): the base a removal is
    /// judged against and the key an id-only delete resolves through.
    Synced,
    /// Made here and not delivered yet (an endpoint not in the workspace, a workspace not
    /// upgraded, offline): offered again by the sweep.
    Owed,
    /// The workspace refused it, or this device could not apply it: final, shown to the
    /// person, not retried.
    Refused,
    /// Taken out here and the delete is not delivered yet: sent again by the sweep, and a
    /// pull of the same edge is skipped meanwhile (it would undo the removal).
    RemovalOwed,
    /// A workspace row that was not applied because this device holds a newer value of a
    /// one-valued relationship that is not delivered yet. Kept (with its properties and
    /// `seq`) so it can be applied if that value is refused or removed.
    Superseded,
}

impl TypedEdgeState {
    fn as_str(self) -> &'static str {
        match self {
            TypedEdgeState::Synced => "synced",
            TypedEdgeState::Owed => "owed",
            TypedEdgeState::Refused => "refused",
            TypedEdgeState::RemovalOwed => "removal_owed",
            TypedEdgeState::Superseded => "superseded",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "synced" => Some(TypedEdgeState::Synced),
            "owed" => Some(TypedEdgeState::Owed),
            "refused" => Some(TypedEdgeState::Refused),
            "removal_owed" => Some(TypedEdgeState::RemovalOwed),
            "superseded" => Some(TypedEdgeState::Superseded),
            _ => None,
        }
    }
}

/// An edge of a kind other than `has_child`, `member_of` and `mentions`, as this device
/// knows it: `in_node` is the source (core's `from_id`), `out_node` the target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedEdge {
    pub in_node: String,
    pub out_node: String,
    pub rel_type: String,
    pub state: TypedEdgeState,
    /// Why it is refused; empty in the other states.
    pub reason: String,
    /// The properties the edge carried, kept with an edge this device could not apply so
    /// that it can be applied again when what it needed (a declaration) arrives.
    pub properties: serde_json::Value,
    /// The `sync_seq` the workspace gave the row (0 when not known): the order that settles
    /// two devices' different values of a one-valued relationship.
    pub seq: i64,
}

/// How the reason of an edge this device could not apply from the workspace starts. Such an
/// edge is applied again when a schema changes; an edge the workspace refused is not.
pub const APPLY_REFUSAL_PREFIX: &str = "this device could not apply it";
/// The reason recorded for an edge the workspace's access check refused: offered once more
/// at each session start, because access may have changed since.
pub const ACCESS_REFUSAL: &str = "the workspace refused it, you may not have access to both items";
/// The reason recorded for a removal the workspace's access check refused.
pub const REMOVAL_REFUSAL: &str = "the workspace refused the removal, the relationship stays there";

impl TypedEdge {
    pub fn new(in_node: &str, out_node: &str, rel_type: &str, state: TypedEdgeState) -> Self {
        Self {
            in_node: in_node.to_string(),
            out_node: out_node.to_string(),
            rel_type: rel_type.to_string(),
            state,
            reason: String::new(),
            properties: serde_json::json!({}),
            seq: 0,
        }
    }

    /// An edge the workspace sent that this device could not apply (yet), with what is
    /// needed to apply it again.
    pub fn not_applied(
        in_node: &str,
        out_node: &str,
        rel_type: &str,
        reason: &str,
        properties: &serde_json::Value,
    ) -> Self {
        Self {
            properties: properties.clone(),
            ..Self::refused(in_node, out_node, rel_type, reason)
        }
    }

    /// A workspace row set aside for a newer value made here (see [`TypedEdgeState::Superseded`]).
    pub fn superseded(
        in_node: &str,
        out_node: &str,
        rel_type: &str,
        properties: &serde_json::Value,
        seq: i64,
    ) -> Self {
        Self {
            state: TypedEdgeState::Superseded,
            properties: properties.clone(),
            seq,
            ..Self::new(in_node, out_node, rel_type, TypedEdgeState::Superseded)
        }
    }

    /// Was this edge refused here at apply (so a schema change may let it apply)?
    pub fn is_apply_refusal(&self) -> bool {
        self.state == TypedEdgeState::Refused && self.reason.starts_with(APPLY_REFUSAL_PREFIX)
    }

    /// This edge as the workspace's row number `seq`.
    pub fn with_seq(mut self, seq: i64) -> Self {
        self.seq = seq;
        self
    }

    pub fn refused(in_node: &str, out_node: &str, rel_type: &str, reason: &str) -> Self {
        Self {
            reason: reason.to_string(),
            ..Self::new(in_node, out_node, rel_type, TypedEdgeState::Refused)
        }
    }

    pub fn id(&self) -> String {
        crate::push::supabase::edge_id(&self.in_node, &self.out_node, &self.rel_type)
    }
}

fn typed_edge_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Option<TypedEdge>> {
    let state: String = r.get(3)?;
    Ok(TypedEdgeState::parse(&state).map(|state| TypedEdge {
        in_node: r.get(0).unwrap_or_default(),
        out_node: r.get(1).unwrap_or_default(),
        rel_type: r.get(2).unwrap_or_default(),
        state,
        reason: r.get(4).unwrap_or_default(),
        properties: r
            .get::<_, String>(5)
            .ok()
            .and_then(|p| serde_json::from_str(&p).ok())
            .unwrap_or_else(|| serde_json::json!({})),
        seq: r.get(6).unwrap_or(0),
    }))
}

/// Read the whole `has_child_edge_endpoints` table into memory (called once at
/// startup, alongside [`read_node_table`]).
fn read_edge_table(conn: &Connection) -> Result<HashMap<String, (String, String)>, anyhow::Error> {
    let mut stmt = conn
        .prepare("SELECT edge_id, parent_id, child_id FROM has_child_edge_endpoints")
        .context("failed to prepare has_child_edge_endpoints read")?;

    let rows = stmt
        .query_map([], |row| {
            let edge_id: String = row.get(0)?;
            let parent_id: String = row.get(1)?;
            let child_id: String = row.get(2)?;
            Ok((edge_id, parent_id, child_id))
        })
        .context("failed to query has_child_edge_endpoints")?;

    let mut edges = HashMap::new();
    for row in rows {
        let (edge_id, parent_id, child_id) =
            row.context("failed to read has_child_edge_endpoints row")?;
        edges.insert(edge_id, (parent_id, child_id));
    }
    Ok(edges)
}

/// Read the whole per-node table into memory (called once at startup).
fn read_node_table(conn: &Connection) -> Result<HashMap<String, NodeSyncState>, anyhow::Error> {
    let mut stmt = conn
        .prepare(
            "SELECT node_id, last_synced_cloud_version, confirmed_local_version, \
                    incoming_from_cloud, converged_local_version, \
                    synced_content, synced_cloud_version, pending_move, \
                    local_parent, local_parent_since, incoming_content, \
                    first_contact_hold \
             FROM node_sync_state",
        )
        .context("failed to prepare node_sync_state read")?;

    let rows = stmt
        .query_map([], |row| {
            let node_id: String = row.get(0)?;
            let last_synced_cloud_version: i64 = row.get(1)?;
            let confirmed: i64 = row.get(2)?;
            let incoming: i64 = row.get(3)?;
            let converged: i64 = row.get(4)?;
            let synced_content: Option<String> = row.get(5)?;
            let synced_cloud_version: i64 = row.get(6)?;
            let pending_move: i64 = row.get(7)?;
            let local_parent: Option<String> = row.get(8)?;
            let local_parent_since: Option<String> = row.get(9)?;
            let incoming_content: Option<String> = row.get(10)?;
            let first_contact_hold: i64 = row.get(11)?;
            Ok((
                node_id,
                last_synced_cloud_version,
                confirmed,
                incoming,
                converged,
                synced_content,
                synced_cloud_version,
                pending_move,
                local_parent,
                local_parent_since,
                incoming_content,
                first_contact_hold,
            ))
        })
        .context("failed to query node_sync_state")?;

    let mut nodes = HashMap::new();
    for row in rows {
        let (
            node_id,
            version,
            confirmed,
            incoming,
            converged,
            synced_content,
            synced_cloud_version,
            pending_move,
            local_parent,
            local_parent_since,
            incoming_content,
            first_contact_hold,
        ) = row.context("failed to read node_sync_state row")?;
        nodes.insert(
            node_id.clone(),
            NodeSyncState {
                node_id,
                last_synced_cloud_version: version as u64,
                confirmed_local_version: confirmed.max(0) as u64,
                incoming_from_cloud: incoming != 0,
                incoming_content,
                converged_local_version: converged.max(0) as u64,
                synced_content,
                synced_cloud_version: synced_cloud_version.max(0) as u64,
                pending_move: pending_move != 0,
                first_contact_hold: first_contact_hold != 0,
                local_parent,
                local_parent_since: local_parent_since
                    .and_then(|at| DateTime::parse_from_rfc3339(&at).ok())
                    .map(|at| at.with_timezone(&Utc)),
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
    use crate::chat_policy::SettingState;
    use tempfile::tempdir;

    #[test]
    fn deleted_rows_are_overwritten_in_the_node_table() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.db");
        let conn = open_node_table(&path).unwrap();
        let on: i64 = conn
            .query_row("PRAGMA secure_delete", [], |r| r.get(0))
            .unwrap();
        assert_eq!(on, 1, "secure_delete must be on for the node table");
    }

    // ── load ──────────────────────────────────────────────────────────────────

    /// RV2: a node table written by the build before this PR (5 columns) must still load.
    #[test]
    fn load_accepts_a_node_table_from_the_previous_build() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        {
            let c = Connection::open(dir.path().join("sync_state.db")).unwrap();
            c.execute_batch(
                "CREATE TABLE node_sync_state (node_id TEXT PRIMARY KEY, \
                 last_synced_cloud_version INTEGER NOT NULL, pending_confirmation INTEGER, \
                 idempotency_key TEXT, last_error TEXT); \
                 INSERT INTO node_sync_state VALUES ('n1', 3, NULL, NULL, NULL);",
            )
            .unwrap();
        }
        let mgr = SyncStateManager::load(path).expect("old node table must load");
        assert_eq!(
            mgr.get_node_state("n1").unwrap().last_synced_cloud_version,
            3
        );
    }

    /// The merge base (content digest and when it was recorded) is durable: a restart
    /// between a sync and a later offline edit must not forget what was synced, and a
    /// node table from the previous build (no such columns) loads with none.
    #[test]
    fn the_merge_base_survives_a_restart_and_an_old_table_loads_without_one() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        {
            let c = Connection::open(dir.path().join("sync_state.db")).unwrap();
            c.execute_batch(
                "CREATE TABLE node_sync_state (node_id TEXT PRIMARY KEY, \
                 last_synced_cloud_version INTEGER NOT NULL, pending_confirmation INTEGER, \
                 idempotency_key TEXT, last_error TEXT); \
                 INSERT INTO node_sync_state VALUES ('old', 3, NULL, NULL, NULL);",
            )
            .unwrap();
        }
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let old = mgr.get_node_state("old").unwrap();
        assert_eq!(
            (old.synced_content.as_deref(), old.synced_cloud_version),
            (None, 0)
        );

        mgr.mark_synced("n1", 4);
        mgr.record_synced_content("n1", "digest-a".to_string(), 7);
        mgr.flush_node_marks().unwrap();
        drop(mgr);

        let reloaded = SyncStateManager::load(path).unwrap();
        let n1 = reloaded.get_node_state("n1").unwrap();
        assert_eq!(n1.synced_content.as_deref(), Some("digest-a"));
        assert_eq!(n1.synced_cloud_version, 7);
        assert_eq!(
            reloaded.get_node_state("old").unwrap().synced_content,
            None,
            "a row that predates the base has none"
        );
    }

    /// A same-parent reorder does not move the note: the time of the move that put it under
    /// its parent stands, whatever later writes touch the same edge. A removal of the edge
    /// and a move under another parent start the record over. Durable.
    #[test]
    fn a_reorder_keeps_the_time_of_the_move_and_a_new_parent_replaces_it() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("x", 1);
        // The row exists on disk before the move is recorded, so the record is an update.
        mgr.flush_owed_edge().unwrap();
        let at = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        let (t10, t30, t40, t50) = (
            at("2026-01-01T00:00:10Z"),
            at("2026-01-01T00:00:30Z"),
            at("2026-01-01T00:00:40Z"),
            at("2026-01-01T00:00:50Z"),
        );

        mgr.note_local_parent_edge("x", "p2", false, t10);
        assert_eq!(mgr.reparented_at("x", "p2"), Some(t10));
        assert_eq!(mgr.reparented_at("x", "p1"), None, "another parent");

        // The reorder among p2's children rewrites the edge, not the move.
        mgr.note_local_parent_edge("x", "p2", false, t30);
        assert_eq!(mgr.reparented_at("x", "p2"), Some(t10));

        // The old parent's edge going away does not undo the new one.
        mgr.note_local_parent_edge("x", "p1", true, t30);
        assert_eq!(mgr.reparented_at("x", "p2"), Some(t10));

        mgr.flush_owed_edge().unwrap();
        let reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(reloaded.reparented_at("x", "p2"), Some(t10), "durable");

        // Taken out from under p2 (to the top level), then put under p4.
        mgr.note_local_parent_edge("x", "p2", true, t40);
        assert_eq!(mgr.reparented_at("x", "p2"), None);
        mgr.note_local_parent_edge("x", "p4", false, t50);
        assert_eq!(mgr.reparented_at("x", "p4"), Some(t50));
    }

    /// A parent the cloud gave the note here ends the record, so moving it back under the
    /// parent it had been moved to is a move again.
    #[test]
    fn a_parent_given_by_the_cloud_ends_the_record_of_the_move() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        mgr.mark_synced("x", 1);
        let t = Utc::now();
        mgr.note_local_parent_edge("x", "p1", false, t);
        mgr.forget_local_parent("x");
        assert_eq!(mgr.reparented_at("x", "p1"), None);
        let later = t + chrono::Duration::seconds(5);
        mgr.note_local_parent_edge("x", "p1", false, later);
        assert_eq!(mgr.reparented_at("x", "p1"), Some(later), "a fresh move");
    }

    /// A note without a state row (never synced) is not tracked.
    #[test]
    fn a_note_without_a_state_row_has_no_move_time() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        mgr.note_local_parent_edge("never-synced", "p", false, Utc::now());
        assert_eq!(mgr.reparented_at("never-synced", "p"), None);
        assert!(mgr.get_node_state("never-synced").is_none());
    }

    /// An acknowledgement of an older cloud row, arriving late, never replaces the base
    /// recorded for a newer one.
    #[test]
    fn an_older_cloud_row_never_replaces_the_merge_base_of_a_newer_one() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        mgr.record_synced_content("n", "newer".to_string(), 5);
        mgr.record_synced_content("n", "older".to_string(), 4);
        let entry = mgr.get_node_state("n").unwrap();
        assert_eq!(entry.synced_content.as_deref(), Some("newer"));
        assert_eq!(entry.synced_cloud_version, 5);
        mgr.record_synced_content("n", "newest".to_string(), 6);
        assert_eq!(
            mgr.get_node_state("n").unwrap().synced_content.as_deref(),
            Some("newest")
        );
    }

    /// A pull that lands the cloud's row over a row that had moved further than the
    /// landing's own bump flags the node, so the sweep still settles its place; a
    /// landing over an untouched row, or the echo of our own write, does not. The flag
    /// persists and is cleared once the sweep has settled the parent edge.
    #[test]
    fn a_landing_over_local_changes_keeps_the_node_in_the_sweep_until_it_is_settled() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        for id in ["moved", "untouched", "echo"] {
            mgr.mark_synced(id, 1);
            mgr.confirm_local(id, 1);
        }
        // `moved` went to local v2 (a move), then the landing wrote it to v3.
        mgr.mark_synced_landed("moved", 3, 3);
        // `untouched` was at the confirmed v1; the landing is the one bump to v2.
        mgr.mark_synced_landed("untouched", 2, 2);
        // `echo` is the cloud's copy of what this device wrote.
        mgr.mark_synced_echo("echo", 9, 9);

        assert!(mgr.has_pending_move("moved"));
        assert!(!mgr.has_pending_move("untouched"));
        assert!(!mgr.has_pending_move("echo"));
        let local = HashMap::from([
            ("moved".to_string(), 3u64),
            ("untouched".to_string(), 2u64),
            ("echo".to_string(), 9u64),
        ]);
        assert_eq!(
            mgr.find_unsynced_nodes(&local),
            vec!["moved".to_string()],
            "the marks alone call all three synced; the flag keeps `moved` in the sweep"
        );

        mgr.flush_node_marks().unwrap();
        drop(mgr);
        let mut reloaded = SyncStateManager::load(path).unwrap();
        assert!(
            reloaded.has_pending_move("moved"),
            "the flag survives a restart"
        );
        reloaded.clear_pending_moves(["moved".to_string()].iter());
        assert!(!reloaded.has_pending_move("moved"));
        assert!(reloaded.find_unsynced_nodes(&local).is_empty());
    }

    #[test]
    fn load_creates_empty_state_when_file_missing() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        let mgr = SyncStateManager::load(path).unwrap();
        assert!(mgr.last_sync_cursor().is_none());
        assert!(mgr.get_node_state("anything").is_none());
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

    /// What a device knows about the rows below each cursor survives a restart, so a quiet
    /// device whose rows have settled reads none of them again; it goes with the cursors.
    #[test]
    fn the_overlap_below_each_cursor_persists_and_goes_with_the_cursors() {
        use crate::pull::replay::{OverlapState, OverlapWait};
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.reset_cursors_if_db_changed("epoch-A");
        assert_eq!(mgr.node_overlap(), OverlapState::default());
        assert_eq!(mgr.rel_overlap(), OverlapState::default());
        let nodes = OverlapState {
            settled_through: Some(1440),
            waiting: None,
        };
        let edges = OverlapState {
            settled_through: Some(300),
            waiting: Some(OverlapWait {
                cursor: 320,
                since: 1_800_000_000,
            }),
        };
        mgr.set_sync_cursor(1440);
        mgr.set_rel_cursor(320);
        mgr.keep_node_overlap(nodes);
        mgr.keep_rel_overlap(edges);
        mgr.save().unwrap();

        let mut back = SyncStateManager::load(path).unwrap();
        assert_eq!((back.node_overlap(), back.rel_overlap()), (nodes, edges));

        // The database changed identity: the cursors drop, and with them the overlap.
        assert!(back.reset_cursors_if_db_changed("epoch-B"));
        assert_eq!(back.last_sync_cursor(), None);
        assert_eq!(back.node_overlap(), OverlapState::default());
        assert_eq!(back.rel_overlap(), OverlapState::default());
    }

    /// A `typed_edges` table made by the earlier build (no `seq` column) is migrated when the
    /// state opens: writes and reads work, and what the old table held is kept.
    #[test]
    fn a_typed_edges_table_from_the_earlier_build_is_migrated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        drop(SyncStateManager::load(path.clone()).unwrap());
        {
            let c = Connection::open(dir.path().join("sync_state.db")).unwrap();
            c.execute_batch(
                "DROP TABLE typed_edges;
                 CREATE TABLE typed_edges (
                    edge_id TEXT PRIMARY KEY, in_node TEXT NOT NULL, out_node TEXT NOT NULL,
                    rel_type TEXT NOT NULL, state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',
                    properties TEXT NOT NULL DEFAULT '{}');
                 INSERT INTO typed_edges (edge_id, in_node, out_node, rel_type, state)
                    VALUES ('old', 'a', 'b', 'blocks', 'synced');",
            )
            .unwrap();
        }
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let old = mgr.typed_edge("old").expect("the old row is still read");
        assert_eq!((old.state, old.seq), (TypedEdgeState::Synced, 0));
        mgr.set_typed_edge(&TypedEdge::new("a", "c", "blocks", TypedEdgeState::Synced).with_seq(9));
        let id = crate::push::supabase::edge_id("a", "c", "blocks");
        assert_eq!(
            mgr.typed_edge(&id).unwrap().seq,
            9,
            "a write with a seq works"
        );
        assert_eq!(mgr.typed_edges_in(TypedEdgeState::Synced).len(), 2);
        // Opening it again changes nothing (idempotent).
        drop(mgr);
        let again = SyncStateManager::load(path).unwrap();
        assert_eq!(again.typed_edges_in(TypedEdgeState::Synced).len(), 2);
    }

    /// The removals held back by the cap show in the status text until a reconcile judges within
    /// it; a superseded workspace row keeps its properties and order.
    #[test]
    fn held_removals_show_in_the_status_and_a_superseded_row_keeps_its_data() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert!(mgr.status_notice().is_none());
        mgr.set_held_typed_removals(21);
        assert!(mgr.status_notice().unwrap().contains("21 relationship(s)"));
        mgr.set_held_typed_removals(0);
        assert!(mgr.status_notice().is_none());
        mgr.set_typed_edge(&TypedEdge::superseded(
            "a",
            "b",
            "owns",
            &serde_json::json!({ "p": 1 }),
            99,
        ));
        let got = mgr
            .typed_edge(&crate::push::supabase::edge_id("a", "b", "owns"))
            .unwrap();
        assert_eq!(got.state, TypedEdgeState::Superseded);
        assert_eq!(
            (got.seq, got.properties),
            (99, serde_json::json!({ "p": 1 }))
        );
        assert!(
            mgr.status_notice().is_none(),
            "not a refusal, nothing to show"
        );
    }

    fn listed_targets(mgr: &SyncStateManager) -> Vec<String> {
        mgr.listed_refused_edges()
            .into_iter()
            .map(|e| e.out_node)
            .collect()
    }

    /// A dismissed refusal is no longer listed or counted in the status text, also after a
    /// restart, and the edge's own record is left exactly as it was.
    #[test]
    fn a_dismissed_refusal_is_not_listed_and_stays_dismissed_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let props = serde_json::json!({ "p": 1 });
        mgr.set_typed_edge(&TypedEdge::not_applied(
            "a",
            "b",
            "tasks",
            "this device could not apply it: not defined",
            &props,
        ));
        mgr.set_typed_edge(&TypedEdge::refused("a", "c", "tasks", "not accepted"));
        let b = crate::push::supabase::edge_id("a", "b", "tasks");
        let before = mgr.typed_edge(&b).unwrap();

        assert!(mgr.dismiss_refused_edge(&b));
        assert!(!mgr.dismiss_refused_edge(&b), "already dismissed");
        assert_eq!(listed_targets(&mgr), vec!["c"]);
        assert!(mgr
            .status_notice()
            .unwrap()
            .starts_with("1 relationship(s) between items were not synced"));
        assert_eq!(
            mgr.typed_edge(&b).unwrap(),
            before,
            "the record is unchanged"
        );
        assert_eq!(mgr.typed_edges_in(TypedEdgeState::Refused).len(), 2);

        drop(mgr);
        let mgr = SyncStateManager::load(path).unwrap();
        assert_eq!(listed_targets(&mgr), vec!["c"]);
        assert_eq!(mgr.typed_edge(&b).unwrap(), before);
    }

    /// A dismissal holds for one refusal: the same edge refused for another reason, written
    /// again with other content, or delivered and then refused again, is listed again.
    #[test]
    fn a_dismissed_refusal_is_listed_again_when_it_changes() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        let id = crate::push::supabase::edge_id("a", "b", "tasks");
        let reason = "this device could not apply it: not defined";
        mgr.set_typed_edge(&TypedEdge::not_applied(
            "a",
            "b",
            "tasks",
            reason,
            &serde_json::json!({ "p": 1 }),
        ));
        assert!(mgr.dismiss_refused_edge(&id));
        // The same refusal written again stays dismissed.
        mgr.set_typed_edge(&TypedEdge::not_applied(
            "a",
            "b",
            "tasks",
            reason,
            &serde_json::json!({ "p": 1 }),
        ));
        assert!(listed_targets(&mgr).is_empty());

        // Other content.
        mgr.set_typed_edge(&TypedEdge::not_applied(
            "a",
            "b",
            "tasks",
            reason,
            &serde_json::json!({ "p": 2 }),
        ));
        assert_eq!(listed_targets(&mgr), vec!["b"]);
        assert!(mgr.dismiss_refused_edge(&id));

        // Another reason.
        mgr.set_typed_edge(&TypedEdge::refused("a", "b", "tasks", "not accepted"));
        assert_eq!(listed_targets(&mgr), vec!["b"]);
        assert!(mgr.dismiss_refused_edge(&id));

        // Delivered, then refused again exactly as dismissed.
        mgr.set_typed_edge(&TypedEdge::new("a", "b", "tasks", TypedEdgeState::Synced));
        mgr.set_typed_edge(&TypedEdge::refused("a", "b", "tasks", "not accepted"));
        assert_eq!(listed_targets(&mgr), vec!["b"]);
        assert!(mgr.dismiss_refused_edge(&id));

        // Forgotten (the workspace no longer holds it), then refused again.
        mgr.forget_typed_edge(&id);
        mgr.set_typed_edge(&TypedEdge::refused("a", "b", "tasks", "not accepted"));
        assert_eq!(listed_targets(&mgr), vec!["b"]);
        assert!(mgr.dismiss_refused_edge(&id));

        // The workspace's data left this database, then the same refusal came back.
        mgr.clear_typed_edges();
        mgr.set_typed_edge(&TypedEdge::refused("a", "b", "tasks", "not accepted"));
        assert_eq!(listed_targets(&mgr), vec!["b"]);
    }

    /// "Dismiss all" dismisses every listed refusal in one step and only refusals; an edge
    /// in another state cannot be dismissed.
    #[test]
    fn dismiss_all_clears_every_listed_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        mgr.set_typed_edge(&TypedEdge::refused("a", "b", "tasks", "not accepted"));
        mgr.set_typed_edge(&TypedEdge::refused("a", "c", "tasks", ACCESS_REFUSAL));
        mgr.set_typed_edge(&TypedEdge::refused("a", "d", "tasks", REMOVAL_REFUSAL));
        mgr.set_typed_edge(&TypedEdge::new("a", "e", "tasks", TypedEdgeState::Owed));
        assert!(mgr.dismiss_refused_edge(&crate::push::supabase::edge_id("a", "b", "tasks")));

        assert_eq!(mgr.dismiss_all_refused_edges(), 2);
        assert!(listed_targets(&mgr).is_empty());
        assert!(mgr.status_notice().is_none());
        assert_eq!(mgr.dismiss_all_refused_edges(), 0);
        assert!(!mgr.dismiss_refused_edge(&crate::push::supabase::edge_id("a", "e", "tasks")));
        assert_eq!(
            mgr.typed_edge(&crate::push::supabase::edge_id("a", "e", "tasks"))
                .unwrap()
                .state,
            TypedEdgeState::Owed
        );
        assert_eq!(mgr.typed_edges_in(TypedEdgeState::Refused).len(), 3);
    }

    /// An access refusal the person dismissed is not offered to the workspace again at the
    /// next connect.
    #[test]
    fn a_dismissed_access_refusal_is_not_offered_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        mgr.set_typed_edge(&TypedEdge::refused("a", "b", "tasks", ACCESS_REFUSAL));
        mgr.set_typed_edge(&TypedEdge::refused("a", "c", "tasks", ACCESS_REFUSAL));
        assert!(mgr.dismiss_refused_edge(&crate::push::supabase::edge_id("a", "b", "tasks")));
        assert_eq!(mgr.reopen_access_refusals(), 1);
        assert_eq!(
            mgr.typed_edge(&crate::push::supabase::edge_id("a", "b", "tasks"))
                .unwrap()
                .state,
            TypedEdgeState::Refused
        );
    }

    /// An edge the workspace's access check refused is offered again at the next connect and
    /// no other refusal is.
    #[test]
    fn only_access_refusals_are_offered_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        mgr.set_typed_edge(&TypedEdge::refused("a", "b", "tasks", ACCESS_REFUSAL));
        mgr.set_typed_edge(&TypedEdge::refused("a", "c", "tasks", "not accepted"));
        mgr.set_typed_edge(&TypedEdge::refused("a", "d", "tasks", REMOVAL_REFUSAL));
        assert_eq!(mgr.reopen_access_refusals(), 1);
        let state_of = |m: &SyncStateManager, to: &str| {
            m.typed_edge(&crate::push::supabase::edge_id("a", to, "tasks"))
                .unwrap()
                .state
        };
        assert_eq!(state_of(&mgr, "b"), TypedEdgeState::Owed);
        assert_eq!(state_of(&mgr, "c"), TypedEdgeState::Refused);
        assert_eq!(state_of(&mgr, "d"), TypedEdgeState::Refused);
        assert_eq!(mgr.reopen_access_refusals(), 0);
    }

    /// A typed edge record survives a restart in its state, is told apart from a delivered
    /// one, drives the status text only while refused, and goes with the workspace's data.
    #[test]
    fn typed_edge_records_persist_and_only_refused_ones_show() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.set_typed_edge(&TypedEdge::new("a", "b", "blocks", TypedEdgeState::Synced));
        mgr.set_typed_edge(&TypedEdge::new("a", "c", "blocks", TypedEdgeState::Owed));
        assert!(mgr.status_notice().is_none());
        mgr.set_typed_edge(&TypedEdge::refused("a", "d", "tasks", "not accepted"));
        let notice = mgr.status_notice().unwrap();
        assert!(notice.contains("tasks (not accepted)"), "{notice}");
        assert!(notice.contains("1 relationship"), "{notice}");
        drop(mgr);

        let mut back = SyncStateManager::load(path).unwrap();
        let id = crate::push::supabase::edge_id("a", "b", "blocks");
        assert_eq!(back.typed_edge(&id).unwrap().state, TypedEdgeState::Synced);
        assert_eq!(back.typed_edges_in(TypedEdgeState::Owed).len(), 1);
        assert_eq!(back.typed_edge_ids().len(), 3);
        back.forget_typed_edge(&id);
        assert!(back.typed_edge(&id).is_none());
        back.reset_workspace_data();
        assert!(back.typed_edge_ids().is_empty());
        assert!(back.status_notice().is_none());
    }

    /// The by-node index answers the same as a scan would, through every way the recorded
    /// edges change: a re-record with other endpoints, a forget, the membership drop and
    /// the workspace reset, and a fresh load.
    #[test]
    fn recorded_mention_edges_are_found_by_node_through_every_change() {
        use crate::push::supabase::edge_id;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let ab = edge_id("a", "b", "mentions");
        let ac = edge_id("a", "c", "mentions");
        mgr.record_edge_endpoints(&ab, "a", "b");
        mgr.record_edge_endpoints(&ac, "a", "c");
        // Not a mention: a parent edge and a membership edge touching "a".
        mgr.record_edge_endpoints("parent-edge", "a", "kid");
        mgr.record_edge_endpoints(
            &crate::push::postgrest::member_of_edge_id("coll", "a"),
            "coll",
            "a",
        );
        let pair = |x: &str, y: &str| (x.to_string(), y.to_string());

        assert_eq!(
            mgr.recorded_mention_edges_of("a"),
            vec![pair("a", "b"), pair("a", "c")]
        );
        assert_eq!(mgr.recorded_mention_edges_of("b"), vec![pair("a", "b")]);
        assert!(
            mgr.recorded_mention_edges_of("kid").is_empty(),
            "a parent edge is not a mention"
        );
        assert!(mgr.recorded_mention_edges_of("nobody").is_empty());

        // Re-recorded under the same id with other endpoints: the old ends let go.
        mgr.record_edge_endpoints(&ab, "x", "y");
        assert!(mgr.recorded_mention_edges_of("b").is_empty());
        assert!(
            !mgr.edges_by_node.contains_key("b"),
            "the index let the old end go"
        );
        mgr.record_edge_endpoints(&ab, "a", "b");
        assert_eq!(mgr.recorded_mention_edges_of("b"), vec![pair("a", "b")]);

        mgr.forget_edge_endpoints(&ab);
        assert!(mgr.recorded_mention_edges_of("b").is_empty());
        assert!(
            !mgr.edges_by_node.contains_key("b"),
            "a forgotten edge leaves the index"
        );
        assert_eq!(mgr.recorded_mention_edges_of("a"), vec![pair("a", "c")]);

        mgr.save().unwrap();
        let mut back = SyncStateManager::load(path).unwrap();
        assert_eq!(back.recorded_mention_edges_of("c"), vec![pair("a", "c")]);

        back.reset_workspace_data();
        assert!(back.recorded_mention_edges_of("a").is_empty());
        assert!(back.recorded_mention_edges_of("c").is_empty());
        assert!(
            back.edges_by_node.is_empty(),
            "a reset leaves no index entries"
        );
    }

    /// A waiting edge's count rises once per catch-up up to the bound, which is reported
    /// once; the record survives a fresh load and goes with the workspace's data.
    #[test]
    fn waiting_edges_count_to_the_bound_survive_a_load_and_go_with_a_reset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let edge = WaitingEdge {
            edge_id: "e1".into(),
            rel_type: "blocks".into(),
            in_node: "a".into(),
            out_node: "b".into(),
            seq: 7,
            row: "{}".into(),
            waited: 0,
        };
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let mut reached = Vec::new();
        for _ in 0..MAX_CATCH_UP_RETRIES + 2 {
            let counts = mgr.note_edges_waited(std::slice::from_ref(&edge)).unwrap();
            reached.push(counts[0]);
        }
        let expected: Vec<(u32, bool)> = (1..=MAX_CATCH_UP_RETRIES + 2)
            .map(|n| {
                let now = n.min(MAX_CATCH_UP_RETRIES);
                (now, n == MAX_CATCH_UP_RETRIES)
            })
            .collect();
        assert_eq!(reached, expected);
        drop(mgr);

        let mut mgr = SyncStateManager::load(path).unwrap();
        let kept = mgr.waiting_edges();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].waited, MAX_CATCH_UP_RETRIES);
        assert_eq!((kept[0].in_node.as_str(), kept[0].seq), ("a", 7));
        mgr.reset_workspace_data();
        assert!(mgr.waiting_edges().is_empty());
    }

    /// A typed edge kept waiting is shown as not applied only once it has waited out the bound
    /// (before that it still holds the cursor), a structural link never is, and a forgotten
    /// edge leaves the text.
    #[test]
    fn a_typed_edge_waiting_past_the_bound_is_shown_until_it_is_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        let edge = |id: &str, kind: &str| WaitingEdge {
            edge_id: id.into(),
            rel_type: kind.into(),
            in_node: "a".into(),
            out_node: "b".into(),
            seq: 7,
            row: "{}".into(),
            waited: 0,
        };
        let edges = [edge("e1", "blocks"), edge("e2", "has_child")];
        for _ in 1..MAX_CATCH_UP_RETRIES {
            mgr.note_edges_waited(&edges).unwrap();
        }
        assert!(mgr.status_notice().is_none(), "still holding the cursor");
        mgr.note_edges_waited(&edges).unwrap();
        let notice = mgr.status_notice().unwrap();
        assert!(
            notice.starts_with("1 relationship(s) between items are not applied"),
            "{notice}"
        );
        assert!(notice.contains("(blocks)"), "{notice}");
        assert!(!notice.contains("has_child"), "{notice}");
        mgr.forget_waiting_edges(&["e1".into()]);
        assert!(mgr.status_notice().is_none());
    }

    /// A held item is retried up to the bound (the last retry reported once), and a new hold
    /// after a release starts again.
    #[test]
    fn held_retries_stop_at_the_bound_and_restart_when_held_anew() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        mgr.hold_tombstone("n");
        let mut last = Vec::new();
        while mgr.held_retry_due(HeldItem::Tombstone, "n") {
            last.push(mgr.note_held_retry_failed(HeldItem::Tombstone, "n"));
        }
        assert_eq!(last.len() as u32, MAX_CATCH_UP_RETRIES);
        assert_eq!(last.iter().filter(|b| **b).count(), 1);
        assert!(*last.last().unwrap());
        mgr.hold_tombstone("n");
        assert!(
            !mgr.held_retry_due(HeldItem::Tombstone, "n"),
            "held again while held: no change"
        );
        assert!(mgr.held_retry_due(HeldItem::HardDelete, "n"), "per kind");
        mgr.release_tombstone("n");
        mgr.hold_tombstone("n");
        assert!(mgr.held_retry_due(HeldItem::Tombstone, "n"));
    }

    /// A has_child edge id → endpoints mapping recorded and saved by one
    /// `SyncStateManager` instance must be readable by a completely separate
    /// instance loaded from the same path afterward — the durability a
    /// process restart depends on to resolve a later `RelDeleteById`.
    #[test]
    fn edge_endpoints_round_trip_across_a_fresh_load() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");

        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.edge_endpoints("edge-1"), None);

        mgr.record_edge_endpoints("edge-1", "parent-1", "child-1");
        assert_eq!(mgr.edge_endpoints("edge-1"), Some(("parent-1", "child-1")));
        mgr.save().unwrap();

        // A fresh instance — no in-memory state shared with `mgr` — still
        // resolves the mapping from disk.
        let mgr2 = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(
            mgr2.edge_endpoints("edge-1"),
            Some(("parent-1", "child-1")),
            "a mapping saved by one process must resolve in a freshly-loaded one"
        );
        assert_eq!(
            mgr2.edge_endpoints_snapshot().get("edge-1"),
            Some(&("parent-1".to_string(), "child-1".to_string()))
        );

        // Forgetting it (the edge was detached) removes it durably too.
        let mut mgr3 = SyncStateManager::load(path.clone()).unwrap();
        mgr3.forget_edge_endpoints("edge-1");
        assert_eq!(mgr3.edge_endpoints("edge-1"), None);
        mgr3.save().unwrap();

        let mgr4 = SyncStateManager::load(path).unwrap();
        assert_eq!(
            mgr4.edge_endpoints("edge-1"),
            None,
            "a forgotten mapping must not resurrect on the next load"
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

    /// One session's renewal of the stamp, as the orchestrator does it: check, write the
    /// database (not here), commit.
    fn session(mgr: &mut SyncStateManager, in_database: Option<&str>, fresh: &str) -> bool {
        let dropped = mgr.begin_db_stamp(in_database, fresh);
        mgr.commit_db_stamp();
        dropped
    }

    /// A database that is not the one the state recorded (restored from a backup, rebuilt,
    /// overwritten in place) must not be judged against the old membership base: every
    /// membership it lost would read as removed here and the cloud edges be deleted. The
    /// recorded memberships, the owed removals and deletes, and the cursors are dropped; a
    /// parent edge (the evidence for moves) is not.
    #[test]
    fn a_database_with_another_stamp_drops_the_history_the_state_kept() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();

        // The first session: nothing recorded, nothing to disagree with.
        assert!(!session(&mut mgr, None, "s1"));
        let membership = crate::push::postgrest::member_of_edge_id("coll-a", "note-1");
        mgr.record_edge_endpoints(&membership, "coll-a", "note-1");
        mgr.record_edge_endpoints("parent-edge", "parent-1", "child-1");
        mgr.mark_pending_member_removal("coll-b", "note-2");
        mgr.mark_pending_delete("note-3");
        mgr.set_sync_cursor(42);
        mgr.save().unwrap();

        // The next session finds the stamp it wrote: the history stays, the stamp renews.
        assert!(!session(&mut mgr, Some("s1"), "s2"));
        assert!(mgr.edge_endpoints(&membership).is_some());
        assert!(mgr.has_pending_member_removal("coll-b", "note-2"));
        assert_eq!(mgr.last_sync_cursor(), Some(42));
        assert_eq!(mgr.data().db_stamp.as_deref(), Some("s2"));

        // A database restored from a backup taken in the first session carries "s1".
        assert!(session(&mut mgr, Some("s1"), "s3"));
        assert!(mgr.edge_endpoints(&membership).is_none());
        assert!(
            mgr.edge_endpoints("parent-edge").is_some(),
            "moves keep their evidence"
        );
        assert!(mgr.pending_member_removals().is_empty());
        assert!(mgr.pending_deletes().is_empty());
        assert_eq!(mgr.last_sync_cursor(), None);
        mgr.save().unwrap();
        let reloaded = SyncStateManager::load(path).unwrap();
        assert!(
            reloaded.edge_endpoints(&membership).is_none(),
            "the dropped base stays dropped"
        );
        assert_eq!(reloaded.data().db_stamp.as_deref(), Some("s3"));
    }

    /// A copy of the database taken while the daemon ran carries the stamp the state still
    /// holds (the stamp is renewed only at a session start), so the stamp check does not
    /// see it. Its write generation is older than the one the state recorded: the state
    /// forgets what it owes for the later contents, so no note the copy lacks is owed as a
    /// delete. The same database, at the same or a later generation, keeps its history.
    #[test]
    fn a_same_stamp_restore_with_an_older_generation_drops_the_owed_deletes() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert!(!session(&mut mgr, None, "s1"));
        assert!(!mgr.check_db_generation(None), "nothing recorded yet");
        mgr.record_db_generation(1);
        mgr.mark_pending_delete("note-3");
        mgr.record_synced_id("note-5");

        // The same database, at the generation the state recorded or a later one.
        assert!(!mgr.check_db_generation(Some(1)));
        assert!(
            !mgr.check_db_generation(Some(2)),
            "ahead of the state: not older"
        );
        assert!(mgr.pending_deletes().contains(&"note-3".to_string()));

        // A copy taken at generation 1 while the state moved on to 3.
        mgr.record_db_generation(3);
        assert!(mgr.check_db_generation(Some(1)));
        assert!(mgr.pending_deletes().is_empty());
        assert!(
            !mgr.has_synced_id("note-5"),
            "the record of the later contents goes"
        );
        assert_eq!(mgr.db_generation(), Some(1), "the state goes by the copy");

        // A database with no generation at all is older than one the state recorded.
        mgr.record_db_generation(4);
        mgr.mark_pending_delete("note-4");
        assert!(mgr.check_db_generation(None));
        assert!(mgr.pending_deletes().is_empty());
    }

    /// A database with no stamp at all (rebuilt, or from before stamps) is foreign to a
    /// state that wrote one; a state that wrote none has nothing to compare.
    #[test]
    fn a_database_without_a_stamp_is_foreign_to_a_state_that_wrote_one() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert!(!session(&mut mgr, None, "s1"));
        let membership = crate::push::postgrest::member_of_edge_id("coll-a", "note-1");
        mgr.record_edge_endpoints(&membership, "coll-a", "note-1");

        assert!(session(&mut mgr, None, "s2"));
        assert!(mgr.edge_endpoints(&membership).is_none());

        // A state wiped while the database kept its stamp: nothing recorded to drop.
        let mut wiped = SyncStateManager::load(dir.path().join("other.json")).unwrap();
        assert!(!session(&mut wiped, Some("old"), "s3"));
    }

    /// A second renewal that does not land, after a first that crashed before its commit,
    /// still leaves the database's stamp recorded.
    #[test]
    fn an_interrupted_renewal_after_a_crash_keeps_the_databases_stamp_known() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert!(!session(&mut mgr, None, "s0"));
        let membership = crate::push::postgrest::member_of_edge_id("coll-a", "note-1");
        mgr.record_edge_endpoints(&membership, "coll-a", "note-1");

        // The database took s1; the daemon died before the commit.
        assert!(!mgr.begin_db_stamp(Some("s0"), "s1"));
        // The next renewal's write (s2) never lands: the database still holds s1.
        assert!(!mgr.begin_db_stamp(Some("s1"), "s2"));
        assert!(
            !mgr.begin_db_stamp(Some("s1"), "s3"),
            "the database's own stamp is not foreign"
        );
        assert!(mgr.edge_endpoints(&membership).is_some());
    }

    /// A crash between recording the new stamp and writing it, or between writing it and
    /// committing it, leaves a database carrying either stamp: neither is foreign, so the
    /// owed removals survive the crash.
    #[test]
    fn a_crash_while_renewing_the_stamp_is_not_a_foreign_database() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert!(!session(&mut mgr, None, "s1"));
        mgr.mark_pending_member_removal("coll-b", "note-2");

        // The state recorded "s2" as next, and the process died before the database write.
        assert!(!mgr.begin_db_stamp(Some("s1"), "s2"));
        assert!(
            !mgr.begin_db_stamp(Some("s1"), "s3"),
            "the database still holds s1"
        );
        // Or after the write, before the commit: the database holds "s3".
        assert!(
            !mgr.begin_db_stamp(Some("s3"), "s4"),
            "the database holds the pending stamp"
        );
        assert!(mgr.has_pending_member_removal("coll-b", "note-2"));
    }

    /// The file identity guard drops the membership base along with the cursors.
    #[test]
    fn a_replaced_database_file_drops_the_membership_base() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert!(!mgr.reset_cursors_if_db_changed("epoch-A"));
        let membership = crate::push::postgrest::member_of_edge_id("coll-a", "note-1");
        mgr.record_edge_endpoints(&membership, "coll-a", "note-1");
        mgr.mark_pending_member_removal("coll-b", "note-2");

        assert!(!mgr.reset_cursors_if_db_changed("epoch-A"));
        assert!(mgr.edge_endpoints(&membership).is_some());
        assert!(mgr.reset_cursors_if_db_changed("epoch-B"));
        assert!(mgr.edge_endpoints(&membership).is_none());
        assert!(mgr.pending_member_removals().is_empty());
    }

    /// A probe-failure streak is reported once, by the failure that opens it; a clean
    /// probe ends it, and the next failure opens a new one. The state is per manager
    /// (per workspace) and not persisted.
    #[test]
    fn a_probe_failure_streak_opens_once_and_ends_on_a_clean_probe() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert!(
            mgr.note_collection_probe(true),
            "the first failure opens it"
        );
        assert!(!mgr.note_collection_probe(true), "the streak goes on");
        assert!(!mgr.note_collection_probe(false), "a clean probe ends it");
        assert!(!mgr.collection_probe_failing());
        assert!(mgr.note_collection_probe(true), "a new streak opens");
        let mut other = SyncStateManager::load(dir.path().join("other.json")).unwrap();
        assert!(
            other.note_collection_probe(true),
            "another workspace has its own"
        );
    }

    /// The suspect wholesale loss the reconcile is counting survives a restart, so a
    /// daemon that restarts often still corroborates a real loss.
    #[test]
    fn suspect_collection_loss_round_trips() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.suspect_collection_loss().is_none());
        let loss = crate::pull::membership::SuspectLoss {
            dropped: vec!["c-a".into(), "c-b".into()],
            first_seen: Utc::now(),
            sightings: 2,
        };
        mgr.set_suspect_collection_loss(Some(loss.clone()));
        mgr.save().unwrap();

        let mut back = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(back.suspect_collection_loss(), Some(&loss));
        back.set_suspect_collection_loss(None);
        back.save().unwrap();
        assert!(SyncStateManager::load(path)
            .unwrap()
            .suspect_collection_loss()
            .is_none());
    }

    /// The write-ahead flag keeps the content of the row it announced across a restart,
    /// a later announcement replaces it, and the settle drops both.
    #[test]
    fn the_incoming_flag_keeps_the_announced_content_until_settled() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("n1", 1);
        mgr.note_incoming(&[("n1".into(), Some("fp-a".into()))]);
        mgr.note_incoming(&[("n1".into(), Some("fp-b".into()))]);
        mgr.flush_node_marks().unwrap();

        let mut back = SyncStateManager::load(path.clone()).unwrap();
        let state = back.get_node_state("n1").unwrap();
        assert!(state.incoming_from_cloud);
        assert_eq!(state.incoming_content.as_deref(), Some("fp-b"));

        back.settle_incoming(&["n1".to_string()]);
        back.flush_node_marks().unwrap();
        let settled = SyncStateManager::load(path).unwrap();
        let state = settled.get_node_state("n1").unwrap();
        assert!(!state.incoming_from_cloud);
        assert_eq!(state.incoming_content, None);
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
    fn restricted_away_collections_round_trip_sorted_and_deduped() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.restricted_away_collections().is_empty());
        mgr.set_restricted_away_collections(vec!["c-b".into(), "c-a".into(), "c-b".into()]);
        assert_eq!(mgr.restricted_away_collections(), ["c-a", "c-b"]);
        mgr.save().unwrap();
        let mgr2 = SyncStateManager::load(path).unwrap();
        assert_eq!(mgr2.restricted_away_collections(), ["c-a", "c-b"]);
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
        mgr.save().unwrap();

        let mgr2 = SyncStateManager::load(path).unwrap();
        assert_eq!(mgr2.last_sync_cursor(), Some(100));
        assert_eq!(
            mgr2.get_node_state("node-a")
                .unwrap()
                .last_synced_cloud_version,
            3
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

    #[test]
    fn a_refused_request_is_noted_with_the_longest_wait_and_read_once() {
        use std::time::Duration;
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        assert_eq!(mgr.take_cloud_refusal(), None);
        mgr.note_cloud_refusal(Some(Duration::from_secs(40)));
        mgr.note_cloud_refusal(Some(Duration::from_secs(90)));
        mgr.note_cloud_refusal(Some(Duration::from_secs(10)));
        mgr.note_cloud_refusal(None);
        assert_eq!(
            mgr.take_cloud_refusal(),
            Some(CloudRefusal {
                retry_after: Some(Duration::from_secs(90))
            })
        );
        assert_eq!(
            mgr.take_cloud_refusal(),
            None,
            "one cycle's request does not outlive it"
        );
        mgr.note_cloud_refusal(None);
        assert_eq!(
            mgr.take_cloud_refusal(),
            Some(CloudRefusal { retry_after: None }),
            "a refusal without a Retry-After is still a refusal"
        );
    }

    /// REGRESSION (failed live apply): a live apply that fails leaves the cursor
    /// where it was, which looks safe — but the NEXT live change applies fine and
    /// carries a HIGHER `sync_seq`, and its advance jumps the watermark past the
    /// failure. From then on the failed row sits below the cursor and no
    /// `sync_seq > cursor` replay can ever fetch it again.
    ///
    /// No subscription interruption happens here, so the pull-gap freeze never fires:
    /// this is the same permanent-unreachability shape by a different route, and it
    /// needs a per-session low-water mark of its own.
    #[test]
    fn a_live_change_cannot_advance_the_cursor_past_a_failed_apply() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.mark_subscription_covering();
        assert!(mgr.advance_live_cursor(199), "live advance while healthy");

        // Node A at seq 200 is delivered and its apply fails (a transient local DB
        // error, a conflict path returning `Err`).
        assert!(mgr.record_failed_live_apply(200).is_some());

        // Node B at seq 202 is delivered next and applies fine.
        assert!(
            !mgr.advance_live_cursor(202),
            "a live row must not move the watermark past a row that failed to apply"
        );
        assert_eq!(
            mgr.last_sync_cursor(),
            Some(199),
            "seq 200 must stay ABOVE the cursor so the catch-up replay still sees it"
        );

        // A second, HIGHER failure does not raise the floor — the lowest one governs,
        // because a replay from below it re-fetches every later failure in one pass.
        assert!(mgr.record_failed_live_apply(205).is_some());
        assert_eq!(mgr.failed_live_apply_floor(), Some(200));

        // The catch-up replayed from 199, so both 200 and 205 landed; it releases.
        let freezes = mgr.capture_freezes();
        mgr.set_sync_cursor(205);
        assert!(mgr.release_freezes(freezes).floor_cleared);
        assert!(
            mgr.advance_live_cursor(210),
            "live advance resumes after replay"
        );
        assert_eq!(mgr.last_sync_cursor(), Some(210));
    }

    /// A failure at or below the cursor arms nothing.
    ///
    /// `sync_seq` is assigned when a cloud row is WRITTEN, not when its transaction
    /// commits, so a lower seq can be broadcast after a higher one; a concurrent
    /// catch-up replay also advances the cursor on its own. Either way a floor at or
    /// below the cursor would be doubly wrong: the replay window is
    /// `sync_seq > cursor`, so no catch-up would ever fetch that row — yet the clamp
    /// would pin the live cursor below where it already sits and never let it move
    /// again, and the next catch-up would clear the floor and report success over a
    /// row it never touched. Refusing keeps the invariant the floor rests on.
    #[test]
    fn a_failure_at_or_below_the_cursor_arms_nothing() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.mark_subscription_covering();
        mgr.set_sync_cursor(300);

        // A row at seq 200 is delivered late (its transaction took the `sync_seq` at
        // write time but committed after 300's) and its apply fails.
        assert_eq!(
            mgr.record_failed_live_apply(200),
            None,
            "a row below the cursor is past any replay window — nothing to hold it for"
        );
        assert_eq!(mgr.failed_live_apply_floor(), None);
        assert_eq!(
            mgr.record_failed_live_apply(300),
            None,
            "and a row exactly AT the cursor is equally out of reach"
        );

        // The cursor is not wedged: it still advances, as it would have before the
        // failure — pinning it at 199 would freeze it for the whole session and buy
        // nothing, since no replay can reach seq 200 either way.
        assert!(mgr.advance_live_cursor(400));
        assert_eq!(mgr.last_sync_cursor(), Some(400));

        // And a catch-up finds no floor to clear, so it cannot report success over a
        // row it never fetched.
        let freezes = mgr.capture_freezes();
        assert!(!mgr.release_freezes(freezes).floor_cleared);

        // A failure ABOVE the cursor still arms normally.
        assert!(mgr.record_failed_live_apply(500).is_some());
        assert_eq!(mgr.failed_live_apply_floor(), Some(500));
    }

    /// A failure recorded while a catch-up is mid-flight must NOT be cleared by that
    /// catch-up: its replay snapshot may have been taken before that row was even
    /// committed. The generation is bumped on EVERY failure — not only one that
    /// lowers the floor — precisely so this still holds for a higher second failure.
    #[test]
    fn a_failure_recorded_mid_catch_up_survives_that_catch_ups_release() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.mark_subscription_covering();
        mgr.set_sync_cursor(99);
        assert!(mgr.record_failed_live_apply(200).is_some());

        let in_flight = mgr.capture_freezes();
        // A second row fails while that cycle is still running. It does not lower the
        // floor…
        assert!(mgr.record_failed_live_apply(300).is_some());
        assert_eq!(mgr.failed_live_apply_floor(), Some(200));
        // …but it must still keep the cycle from clearing it.
        assert!(
            !mgr.release_freezes(in_flight).floor_cleared,
            "the in-flight catch-up must not clear a failure it never replayed"
        );
        assert_eq!(mgr.failed_live_apply_floor(), Some(200), "the floor holds");
        assert!(mgr.advance_live_cursor(400));
        assert_eq!(
            mgr.last_sync_cursor(),
            Some(199),
            "the live cursor may climb to just below the floor, never past it"
        );

        // A cycle that starts after it does clear it.
        let fresh = mgr.capture_freezes();
        assert!(mgr.release_freezes(fresh).floor_cleared);
        assert_eq!(mgr.failed_live_apply_floor(), None);
        assert!(mgr.advance_live_cursor(400));
    }

    /// REGRESSION (pre-connect startup window): the startup catch-up and the realtime
    /// socket are spawned concurrently. If the cycle's `sync_seq` probe completes
    /// before the first `phx_join` is confirmed, the rows committed in between reach
    /// neither path — they are above the replay's snapshot boundary, and Realtime only
    /// carries post-join commits. Nothing was LOST (there was never coverage to lose),
    /// so no interruption opens a gap and the next live change would advance straight
    /// past that window.
    ///
    /// The orchestrator therefore holds the cursor with a gap opened before the socket
    /// exists — and the cycle that ran before the join must not be the one to release
    /// it, or the hold buys nothing.
    #[test]
    fn a_catch_up_that_ran_before_the_first_join_cannot_close_the_startup_gap() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.set_sync_cursor(99);

        // The orchestrator holds the cursor before it builds the sync service.
        let startup = mgr.open_pull_gap();

        // The startup catch-up runs to completion while the socket is still
        // handshaking: it replays up to ITS probe and finds nothing beyond.
        let early = mgr.capture_freezes();
        mgr.set_sync_cursor(150);
        assert!(
            !mgr.release_freezes(early).gap_released,
            "a cycle that ran before the first join has no live stream to hand off to"
        );
        assert_eq!(mgr.pull_gap(), Some(startup), "the pre-connect gap holds");
        assert!(
            !mgr.advance_live_cursor(400),
            "so the first post-join row cannot jump the window either"
        );
        assert_eq!(mgr.last_sync_cursor(), Some(150));

        // The socket joins. The cycle the first `Subscribed` drives DOES have the live
        // stream carrying everything past its probe, so it releases the hold.
        mgr.mark_subscription_covering();
        assert_eq!(
            mgr.pull_gap(),
            Some(startup),
            "coverage alone does not close the window it never covered"
        );
        let joined = mgr.capture_freezes();
        mgr.set_sync_cursor(300);
        assert!(mgr.release_freezes(joined).gap_released);
        assert!(mgr.advance_live_cursor(400));
        assert_eq!(mgr.last_sync_cursor(), Some(400));
    }

    /// The triggers that hold the live cursor — a subscription gap, the pre-connect
    /// startup window (a gap opened before the socket exists), and a failed live
    /// apply — each release against their OWN generation, so releasing one never
    /// silently clears another.
    #[test]
    fn releasing_one_freeze_never_clears_another() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.mark_subscription_covering();
        mgr.set_sync_cursor(99);

        // Both holds armed: a live apply failed at 200, then the socket dropped.
        assert!(mgr.record_failed_live_apply(200).is_some());
        let gap = mgr.open_pull_gap();

        // A cycle that runs INSIDE the outage replays the failed row (it is below the
        // cycle's probe, so `sync_seq > cursor` fetches it) but cannot vouch for the
        // rows after that probe — nothing is subscribed to carry them. So it clears
        // the floor and leaves the gap holding.
        let inside = mgr.capture_freezes();
        let released = mgr.release_freezes(inside);
        assert!(
            released.floor_cleared,
            "the replay did re-fetch and apply the failed row"
        );
        assert!(
            !released.gap_released,
            "but nothing covers the rows committed after its probe"
        );
        assert_eq!(mgr.pull_gap(), Some(gap));
        assert!(
            !mgr.advance_live_cursor(400),
            "the gap still holds the cursor on its own"
        );

        // Coverage returns and the cycle the `Subscribed` drives closes the gap.
        mgr.mark_subscription_covering();
        let after = mgr.capture_freezes();
        assert!(mgr.release_freezes(after).gap_released);
        assert!(mgr.advance_live_cursor(400));
        assert_eq!(mgr.last_sync_cursor(), Some(400));

        // The other direction: a live apply fails while a catch-up is already in
        // flight. That cycle captured no floor at all, so its release cannot clear the
        // one that appeared behind its back.
        let in_flight = mgr.capture_freezes();
        assert!(mgr.record_failed_live_apply(500).is_some());
        assert!(
            !mgr.release_freezes(in_flight).floor_cleared,
            "a failure the cycle never replayed must survive it"
        );
        assert_eq!(mgr.failed_live_apply_floor(), Some(500));
        assert!(mgr.advance_live_cursor(600));
        assert_eq!(
            mgr.last_sync_cursor(),
            Some(499),
            "clamped strictly below the failure rather than jumping past it"
        );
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

    // ── bind record ───────────────────────────────────────────────────────────

    /// What the bind step records survives a restart; an unbind forgets the workspace and
    /// the bound person but keeps the seed and its adoption.
    #[test]
    fn the_bind_record_persists_and_an_unbind_keeps_the_seed() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.workspace_name(), None);
        assert_eq!(mgr.local_seed_person_id(), None);

        mgr.set_bound_person_id("person-ws", "uid-1");
        mgr.set_bind_record("Acme Inc", Some("seed-person"));
        mgr.save().unwrap();

        let mut reloaded = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(reloaded.bound_person_id(), Some("person-ws"));
        assert_eq!(reloaded.workspace_name(), Some("Acme Inc"));
        assert_eq!(reloaded.local_seed_person_id(), Some("seed-person"));

        // A later bind does not swap the recorded seed for another person.
        reloaded.set_bind_record("Acme Inc", Some("another-person"));
        assert_eq!(reloaded.local_seed_person_id(), Some("seed-person"));

        // The adoption of the seed survives a restart and an unbind, like the seed.
        assert!(!reloaded.local_seed_adopted());
        reloaded.set_local_seed_adopted(true);
        reloaded.save().unwrap();
        let mut again = SyncStateManager::load(path.clone()).unwrap();
        assert!(again.local_seed_adopted());
        again.clear_bind_record();
        again.save().unwrap();
        let cleared = SyncStateManager::load(path).unwrap();
        assert!(cleared.local_seed_adopted());
        assert_eq!(cleared.bound_person_id(), None);
        assert_eq!(cleared.workspace_name(), None);
        assert_eq!(cleared.local_seed_person_id(), Some("seed-person"));
    }

    // ── "Sync AI chats" (ADR-085 §4) ──────────────────────────────────────────

    /// The ids of chats the gates saw survive a restart (a chat deleted locally can no
    /// longer be looked up, and its deletes must not be sent), and leaving the
    /// workspace forgets them.
    #[test]
    fn known_chat_ids_survive_a_restart_and_an_unbind_clears_them() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let cell = mgr.chat_sync_setting();
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(cell.clone());
        gate.note_chat("chat-1");
        gate.note_cloud_child_of_chat("orphan-1");
        mgr.save().unwrap();
        // Noted after the save: owed to the next one.
        gate.note_chat("chat-2");

        let first = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(first.data().known_chat_ids, ["chat-1"]);
        assert_eq!(first.data().chat_child_ids, ["orphan-1"]);
        let restarted =
            crate::chat_policy::ChatGate::by_type_only().with_setting(first.chat_sync_setting());
        assert!(restarted.knows_chat("chat-1"), "survives the restart");
        assert!(restarted.knows_chat("orphan-1"), "so does a cloud child");
        assert!(!restarted.knows_chat("chat-2"), "not yet saved");

        mgr.save().unwrap();
        let second = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(second.data().known_chat_ids, ["chat-1", "chat-2"]);

        mgr.clear_workspace_binding();
        mgr.save().unwrap();
        assert!(!gate.knows_chat("chat-1"), "the shared cell is cleared too");
        assert!(SyncStateManager::load(path)
            .unwrap()
            .data()
            .known_chat_ids
            .is_empty());
    }

    /// The record of chats created here and the private collection ride the state file
    /// and a restart, and leaving the workspace forgets both.
    #[test]
    fn created_here_ids_and_the_private_collection_survive_a_restart_and_an_unbind_clears_them() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let cell = mgr.chat_sync_setting();
        assert!(cell.record_created_here("chat-1"));
        assert!(!cell.record_created_here("chat-1"), "recorded once");
        cell.set_private_collection(Some("coll-1"));
        mgr.save().unwrap();
        // Recorded after the save: owed to the next one.
        cell.record_created_here("chat-2");

        let first = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(first.data().created_here_chat_ids, ["chat-1"]);
        assert_eq!(
            first.data().private_collection_id.as_deref(),
            Some("coll-1")
        );
        let restarted = first.chat_sync_setting();
        assert!(restarted.is_created_here("chat-1"));
        assert!(!restarted.is_created_here("chat-2"), "not yet saved");
        assert_eq!(restarted.private_collection().as_deref(), Some("coll-1"));

        mgr.clear_workspace_binding();
        mgr.save().unwrap();
        assert!(
            !cell.is_created_here("chat-1"),
            "the shared cell is cleared"
        );
        assert_eq!(cell.private_collection(), None);
        let after = SyncStateManager::load(path).unwrap();
        assert!(after.data().created_here_chat_ids.is_empty());
        assert_eq!(after.data().private_collection_id, None);
    }

    /// A private collection recorded for one person is dropped when another person binds,
    /// and kept when the same person binds again.
    #[test]
    fn a_private_collection_belongs_to_the_person_who_bound() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.set_bound_person_id("person-a", "uid-a");
        let a = crate::chat_sync::private_collection_id("person-a");
        mgr.chat_sync_setting().set_private_collection(Some(&a));
        mgr.set_bound_person_id("person-a", "uid-a");
        assert_eq!(
            mgr.chat_sync_setting().private_collection().as_deref(),
            Some(a.as_str())
        );
        mgr.set_bound_person_id("person-b", "uid-b");
        assert_eq!(mgr.chat_sync_setting().private_collection(), None);
        assert_eq!(
            mgr.chat_sync_setting().own_collection().as_deref(),
            Some(crate::chat_sync::private_collection_id("person-b").as_str())
        );
    }

    /// The setting is unread (blocking) for a database that never read it; a value read
    /// from the cloud turns it on, and a restart forgets that: the cache is for display.
    #[test]
    fn sync_ai_chats_is_unread_by_default_and_a_restart_never_turns_it_on() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.sync_ai_chats(), None);
        // Never read from the cloud: unread, which blocks exactly like off.
        assert_eq!(mgr.chat_sync_setting().state(), SettingState::Unknown);
        assert!(!mgr.chat_sync_setting().is_on());

        // A gate built BEFORE the change sees it at once: the cell is shared.
        let cell = mgr.chat_sync_setting();
        mgr.set_sync_ai_chats(true);
        assert!(cell.is_on());
        mgr.save().unwrap();

        // The cached value is kept for display, but a restart does NOT turn chat sync on:
        // only a read of the cloud row does.
        let reloaded = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(reloaded.sync_ai_chats(), Some(true));
        assert!(!reloaded.chat_sync_setting().is_on());
        assert_eq!(reloaded.chat_sync_setting().state(), SettingState::Unknown);

        let mut off = reloaded;
        off.set_sync_ai_chats(false);
        off.save().unwrap();
        assert!(!SyncStateManager::load(path)
            .unwrap()
            .chat_sync_setting()
            .is_on());
    }

    /// Fail-closed: a stored value that is not a boolean is read as "not on" (and the
    /// rest of the state still loads), never as on.
    #[test]
    fn an_unreadable_sync_ai_chats_value_reads_as_not_on() {
        for damaged in [
            r#""true""#,
            r#""yes""#,
            "1",
            "null",
            r#"{"on":true}"#,
            "[true]",
        ] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("s.json");
            std::fs::write(
                &path,
                format!(r#"{{"last_sync_cursor": 7, "sync_ai_chats": {damaged}}}"#),
            )
            .unwrap();
            let mgr = SyncStateManager::load(path).unwrap();
            assert!(
                !mgr.chat_sync_setting().is_on(),
                "{damaged} must not turn chat sync on"
            );
            assert_eq!(mgr.last_sync_cursor(), Some(7), "the rest still loads");
        }
    }

    /// The choice belongs to the workspace: unbinding forgets it, so the next
    /// workspace starts off.
    #[test]
    fn an_unbind_resets_sync_ai_chats_to_off() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.set_sync_ai_chats(true);
        let cell = mgr.chat_sync_setting();
        assert!(cell.is_on());
        mgr.clear_workspace_binding();
        assert_eq!(mgr.sync_ai_chats(), None);
        assert!(!cell.is_on(), "gates built earlier see the reset");
        assert_eq!(
            cell.state(),
            SettingState::Unknown,
            "unread until the new workspace's row is read"
        );
    }

    // ── mark_synced ───────────────────────────────────────────────────────────

    #[test]
    fn mark_synced_updates_version_and_clears_transient_fields() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();

        mgr.mark_synced("node-1", 4);

        let state = mgr.get_node_state("node-1").unwrap();
        assert_eq!(state.last_synced_cloud_version, 4);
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

    /// A row a sweep found equal to the cloud's is not unsynced again until it changes,
    /// even though its local counter reads above the sweep mark (the two counters are
    /// independent). The "confirmed" version, which a write that still owes a structural
    /// retry also records, does not hide a row.
    /// The first-contact hold is set only by the yield that records it, never inferred
    /// from version numbers: a node marked converged with a recorded base and no push
    /// confirmed at that version (a local type conversion) is not held back. The hold
    /// survives a restart, and ends with a push acknowledged at or past the yield or a
    /// pull landing the workspace's row.
    #[test]
    fn the_first_contact_hold_is_explicit_persists_and_ends_with_a_push_or_a_landing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.confirm_local("converted", 1);
        mgr.mark_converged("converted", 3);
        mgr.record_synced_content("converted", "fp".into(), 3);
        assert!(!mgr.first_contact_text_held_back("converted"));

        mgr.confirm_local("root", 1);
        mgr.record_first_contact_base("root", 2, 2, "fp-workspace".into(), 5);
        mgr.confirm_local("landed", 1);
        mgr.record_first_contact_base("landed", 2, 2, "fp-workspace".into(), 5);
        assert!(mgr.first_contact_text_held_back("root"));
        mgr.save().unwrap();
        mgr.flush_node_marks().unwrap();
        drop(mgr);

        let mut mgr = SyncStateManager::load(path).unwrap();
        assert!(
            mgr.first_contact_text_held_back("root"),
            "kept across a restart"
        );
        assert!(!mgr.first_contact_text_held_back("converted"));
        mgr.confirm_local("root", 1);
        assert!(
            mgr.first_contact_text_held_back("root"),
            "an acknowledgement older than the yield does not end it"
        );
        mgr.confirm_local("root", 3);
        assert!(!mgr.first_contact_text_held_back("root"), "a push ends it");
        assert!(mgr.first_contact_text_held_back("landed"));
        mgr.confirm_landed("landed", 3);
        assert!(
            !mgr.first_contact_text_held_back("landed"),
            "a landing ends it"
        );
    }

    #[test]
    fn find_unsynced_nodes_skips_a_row_the_sweep_found_equal_to_the_cloud() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        // A pull landed the cloud's v1 text at local v2: mark 1, then a sweep found it equal.
        mgr.mark_synced_landed("equal", 1, 2);
        mgr.mark_converged("equal", 2);
        mgr.mark_synced_landed("edited", 1, 2);
        mgr.mark_converged("edited", 2);
        // Confirmed but never found equal (a write whose edge retry is still owed).
        mgr.mark_synced_landed("owes_retry", 1, 3);
        mgr.mark_synced("legacy", 1);
        mgr.save().unwrap();

        let local: HashMap<String, u64> = [
            ("equal".to_owned(), 2),
            ("edited".to_owned(), 3), // edited after the match
            ("owes_retry".to_owned(), 3),
            ("legacy".to_owned(), 2),
        ]
        .into();
        let check = |mgr: &SyncStateManager| {
            let mut unsynced = mgr.find_unsynced_nodes(&local);
            unsynced.sort();
            assert_eq!(unsynced, vec!["edited", "legacy", "owes_retry"]);
        };
        check(&mgr);
        // And after a restart: the record is durable.
        check(&SyncStateManager::load(path).unwrap());
    }

    // ── pending deletes ───────────────────────────────────────────────────────

    #[test]
    fn an_expired_sign_in_starts_once_ends_with_its_length_and_shows_in_the_notice() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        mgr.mark_pending_delete("n1");
        assert!(mgr.sign_in_expired_summary().is_none());
        assert!(mgr.note_jwt_expired());
        assert!(!mgr.note_jwt_expired(), "already recorded");
        let notice = mgr.status_notice().unwrap();
        assert!(notice.contains("1 delete(s) and removal(s)"), "{notice}");
        assert!(mgr.end_sign_in_expiry().is_some());
        assert!(mgr.end_sign_in_expiry().is_none());
        assert!(mgr.status_notice().is_none());
    }

    /// The status says only what is true: not refreshed yet, refreshing, to be retried,
    /// or sign in again; an in-flight burst of events is not counted as waiting.
    #[test]
    fn the_expired_sign_in_status_follows_what_is_happening() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        mgr.intake_pending_handle()
            .store(7, std::sync::atomic::Ordering::SeqCst);
        assert!(
            !mgr.set_sign_in_expiry_next(SignInNext::Refreshing),
            "none recorded"
        );
        mgr.note_jwt_expired();
        let said = |m: &SyncStateManager| m.status_notice().unwrap();
        assert!(said(&mgr).contains("not been refreshed yet"));
        assert!(
            !said(&mgr).contains("waiting to be sent"),
            "events are not counted"
        );
        assert!(mgr.set_sign_in_expiry_next(SignInNext::Refreshing));
        assert!(said(&mgr).contains("refreshing it now"));
        assert!(mgr.set_sign_in_expiry_next(SignInNext::RetryLater));
        assert!(said(&mgr).contains("will be tried again"));
        assert!(mgr.note_sign_in_needs_person());
        assert!(!mgr.note_sign_in_needs_person(), "told once");
        assert!(said(&mgr).contains("Sign in again"));
        assert!(
            !mgr.set_sign_in_expiry_next(SignInNext::Refreshing),
            "stays"
        );
        assert_eq!(mgr.sign_in_expiry_next(), Some(SignInNext::SignInAgain));
    }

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

    /// A parent-edge change owed to the cloud flags only a note the cloud holds, and the
    /// flag survives a restart (a note that was never sent goes whole with its parent).
    #[test]
    fn an_owed_parent_edge_flags_only_a_synced_note_and_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("synced", 4);
        mgr.mark_pending_move("synced");
        // Never sent to the cloud: the sweep sends the whole note, parent included.
        mgr.mark_pending_move("unknown");
        // Known to the state but never acknowledged by the cloud.
        mgr.confirm_local("fresh", 1);
        mgr.mark_pending_move("fresh");
        assert!(mgr.has_pending_move("synced"));
        assert!(!mgr.has_pending_move("unknown"));
        assert!(!mgr.has_pending_move("fresh"));
        mgr.flush_node_marks().unwrap();

        let mut reloaded = SyncStateManager::load(path).unwrap();
        assert!(reloaded.has_pending_move("synced"));
        // Only a find_unsynced_nodes candidate while owed, whatever its version did.
        let versions: HashMap<String, u64> = [("synced".to_string(), 2)].into();
        assert_eq!(reloaded.find_unsynced_nodes(&versions), vec!["synced"]);
        reloaded.clear_pending_moves(["synced".to_string()].iter());
        assert!(reloaded.find_unsynced_nodes(&versions).is_empty());
    }

    /// A held cloud hard delete is the only record that the node must still go:
    /// idempotent, durable across a restart, and dropped with the workspace data.
    #[test]
    fn a_synced_id_is_recorded_on_a_confirmed_mark_forgotten_and_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("pushed", 3);
        mgr.mark_synced_landed("pulled", 5, 6);
        mgr.mark_synced("deleted", 1);
        mgr.forget_synced_id("deleted");
        mgr.forget_synced_id("never-recorded");
        mgr.save().unwrap();
        assert_eq!(mgr.synced_id_count(), 2);

        let back = SyncStateManager::load(path.clone()).unwrap();
        assert!(back.has_synced_id("pushed") && back.has_synced_id("pulled"));
        assert!(
            !back.has_synced_id("deleted"),
            "a forgotten id stays forgotten"
        );

        // A forget after a flush reaches the table, and a record after a forget is kept.
        let mut mgr = back;
        mgr.forget_synced_id("pushed");
        mgr.record_synced_id("deleted");
        mgr.save().unwrap();
        let back = SyncStateManager::load(path).unwrap();
        assert!(!back.has_synced_id("pushed") && back.has_synced_id("deleted"));
    }

    fn tied(mgr: &mut SyncStateManager) {
        mgr.begin_db_stamp(None, "stamp-1");
        mgr.commit_db_stamp();
    }

    fn id_set(list: &[&str]) -> HashSet<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    /// Two passes with nothing to wait for: what the first only suspects the second owes.
    fn lost_after_two_passes(
        mgr: &mut SyncStateManager,
        present: &HashSet<String>,
    ) -> Result<LostDeletes, LostDeletesRefused> {
        mgr.set_lost_delete_confirm_after(Duration::ZERO);
        let t0 = Instant::now();
        let first = mgr.lost_deletes(present, t0)?;
        assert!(
            first.confirmed.is_empty(),
            "a first sighting is only suspected"
        );
        mgr.lost_deletes(present, t0)
    }

    #[test]
    fn lost_deletes_are_the_recorded_ids_the_store_lacks_that_owe_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        tied(&mut mgr);
        for id in ["here", "lost-b", "lost-a", "owed"] {
            mgr.record_synced_id(id);
        }
        mgr.mark_pending_delete("owed");
        assert_eq!(
            lost_after_two_passes(&mut mgr, &id_set(&["here", "unrecorded"])),
            Ok(LostDeletes {
                confirmed: vec!["lost-a".to_string(), "lost-b".to_string()],
                waiting: 0
            }),
            "sorted; a note still here, one already owed and one never recorded are not lost"
        );
    }

    /// A missing id is owed only when a later pass, the confirm delay on, still finds it
    /// missing; one that came back in between is no longer suspected.
    #[test]
    fn an_id_is_owed_only_after_it_stays_missing_for_the_confirm_delay() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        tied(&mut mgr);
        mgr.record_synced_id("gone");
        mgr.record_synced_id("back");
        let t0 = Instant::now();
        let both_missing = id_set(&[]);
        let first = mgr.lost_deletes(&both_missing, t0).unwrap();
        assert_eq!((first.confirmed.len(), first.waiting), (0, 2));
        // Too soon: still waiting.
        let soon = mgr
            .lost_deletes(&both_missing, t0 + LOST_DELETE_CONFIRM_AFTER / 2)
            .unwrap();
        assert_eq!((soon.confirmed.len(), soon.waiting), (0, 2));
        // `back` is in the store again at the next pass: it is no longer suspected, and
        // would start over if it went missing again.
        let later = t0 + LOST_DELETE_CONFIRM_AFTER;
        let third = mgr.lost_deletes(&id_set(&["back"]), later).unwrap();
        assert_eq!(third.confirmed, vec!["gone".to_string()]);
        let again = mgr
            .lost_deletes(&id_set(&[]), later + Duration::from_secs(1))
            .unwrap();
        assert_eq!(
            again.confirmed,
            vec!["gone".to_string()],
            "`gone` is still owed; `back` starts over"
        );
        assert_eq!(again.waiting, 1);
    }

    /// While the push consumer has events it has not finished handling, nothing is read,
    /// and what was suspected starts over: an event may be the delete that explains it.
    #[test]
    fn nothing_is_read_while_the_consumer_has_events_to_handle_and_suspicion_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        tied(&mut mgr);
        mgr.record_synced_id("gone");
        mgr.set_lost_delete_confirm_after(Duration::ZERO);
        let t0 = Instant::now();
        mgr.lost_deletes(&id_set(&[]), t0).unwrap();
        let gauge = mgr.intake_pending_handle();
        gauge.store(3, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            mgr.lost_deletes(&id_set(&[]), t0),
            Err(LostDeletesRefused::EventsPending)
        );
        gauge.store(0, std::sync::atomic::Ordering::Relaxed);
        let after = mgr.lost_deletes(&id_set(&[]), t0).unwrap();
        assert!(
            after.confirmed.is_empty(),
            "the earlier sighting does not count across a busy pass"
        );
        assert_eq!(
            mgr.lost_deletes(&id_set(&[]), t0).unwrap().confirmed.len(),
            1
        );
    }

    #[test]
    fn lost_deletes_answers_nothing_for_a_state_this_session_did_not_tie_to_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.record_synced_id("lost");
        assert_eq!(
            lost_after_two_passes_err(&mut mgr),
            LostDeletesRefused::DatabaseNotTied
        );
        // A stamp recorded by an EARLIER session is not enough: the stamp this session
        // read from the database, and the fresh one written to it, are what tie the state
        // to it, and a failure of either leaves the commit out.
        tied(&mut mgr);
        mgr.save().unwrap();
        let mut next = SyncStateManager::load(path).unwrap();
        assert!(next.has_synced_id("lost"));
        assert_eq!(
            lost_after_two_passes_err(&mut next),
            LostDeletesRefused::DatabaseNotTied,
            "a stamp that was ever committed does not verify this session"
        );
        // The stamp is read but the fresh one never reaches the database: still unverified.
        next.begin_db_stamp(Some("stamp-1"), "stamp-2");
        assert_eq!(
            lost_after_two_passes_err(&mut next),
            LostDeletesRefused::DatabaseNotTied
        );
        next.commit_db_stamp();
        assert!(lost_after_two_passes(&mut next, &id_set(&[])).is_ok());
        // Renewing the stamp in a session that was verified un-verifies it until the new
        // stamp has reached the database: a failed write leaves the state untied.
        next.begin_db_stamp(Some("stamp-2"), "stamp-3");
        assert_eq!(
            lost_after_two_passes_err(&mut next),
            LostDeletesRefused::DatabaseNotTied,
            "a renewal whose fresh stamp was not committed does not keep the session verified"
        );
    }

    /// Forgetting an id ends the suspicion of it: if it is recorded again and goes missing
    /// again, the confirmation starts over, one sighting is not two.
    #[test]
    fn forgetting_an_id_ends_the_suspicion_of_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        tied(&mut mgr);
        mgr.set_lost_delete_confirm_after(Duration::ZERO);
        mgr.record_synced_id("n");
        let t0 = Instant::now();
        let first = mgr.lost_deletes(&id_set(&[]), t0).unwrap();
        assert_eq!((first.confirmed.len(), first.waiting), (0, 1));
        mgr.forget_synced_id("n");
        mgr.record_synced_id("n");
        let again = mgr.lost_deletes(&id_set(&[]), t0).unwrap();
        assert!(
            again.confirmed.is_empty(),
            "the sighting before the forget does not count"
        );
        assert_eq!(again.waiting, 1);
    }

    fn lost_after_two_passes_err(mgr: &mut SyncStateManager) -> LostDeletesRefused {
        mgr.set_lost_delete_confirm_after(Duration::ZERO);
        mgr.lost_deletes(&id_set(&[]), Instant::now()).unwrap_err()
    }

    #[test]
    fn lost_deletes_refuses_when_most_of_the_record_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        tied(&mut mgr);
        let all: Vec<String> = (0..300).map(|i| format!("n{i}")).collect();
        for id in &all {
            mgr.record_synced_id(id);
        }
        // 200 of 300 gone: over the floor and over half.
        let present: HashSet<String> = all[..100].iter().cloned().collect();
        assert_eq!(
            lost_after_two_passes(&mut mgr, &present),
            Err(LostDeletesRefused::MostOfTheRecord {
                lost: 200,
                recorded: 300
            })
        );
        // 120 of 300 gone: over the floor but not most of the record.
        let present: HashSet<String> = all[..180].iter().cloned().collect();
        assert_eq!(
            lost_after_two_passes(&mut mgr, &present)
                .unwrap()
                .confirmed
                .len(),
            120
        );
        // Nearly all of a small record gone is a handful of deletes, not a replaced database.
        let mut small = SyncStateManager::load(dir.path().join("t.json")).unwrap();
        tied(&mut small);
        small.record_synced_id("only");
        assert_eq!(
            lost_after_two_passes(&mut small, &id_set(&[]))
                .unwrap()
                .confirmed,
            vec!["only".to_string()]
        );
    }

    #[test]
    fn a_database_that_is_not_the_recorded_one_clears_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(!mgr.begin_db_stamp(None, "stamp-1"));
        mgr.commit_db_stamp();
        mgr.record_synced_id("a");
        mgr.save().unwrap();

        // The next session finds another stamp in the database: restored or rebuilt.
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.begin_db_stamp(Some("another"), "stamp-2"));
        mgr.commit_db_stamp();
        assert!(!mgr.has_synced_id("a"));
        mgr.save().unwrap();
        assert_eq!(SyncStateManager::load(path).unwrap().synced_id_count(), 0);
    }

    /// The record of the old database is emptied in the table BEFORE the metadata that adopts
    /// the new database's stamp is written: a crash or a failed write between the two must
    /// never leave a stamp that matches the restored database next to the old record.
    #[test]
    fn a_dropped_record_is_cleared_in_the_table_before_the_metadata_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        tied(&mut mgr);
        mgr.record_synced_id("old-database-note");
        mgr.save().unwrap();

        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.begin_db_stamp(Some("restored"), "stamp-2"));
        // The metadata write fails (its directory is gone): the stamp adopting the restored
        // database never reached the file, and the old record must already be gone.
        mgr.file_path = dir.path().join("no-such-dir").join("s.json");
        assert!(mgr.save().is_err());

        let back = SyncStateManager::load(path).unwrap();
        assert_eq!(back.synced_id_count(), 0, "the old record did not survive");
    }

    #[test]
    fn synced_ids_are_forgotten_in_bulk_and_a_missing_one_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        for id in ["a", "b", "c"] {
            mgr.record_synced_id(id);
        }
        let gone = ["a".to_string(), "c".to_string(), "never".to_string()];
        mgr.forget_synced_ids(gone.iter());
        assert!(!mgr.has_synced_id("a") && mgr.has_synced_id("b") && !mgr.has_synced_id("c"));
    }

    #[test]
    fn a_changed_database_epoch_and_a_workspace_reset_clear_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.reset_cursors_if_db_changed("epoch-1");
        mgr.record_synced_id("a");
        assert!(
            mgr.reset_cursors_if_db_changed("epoch-2"),
            "dropping the record is worth logging"
        );
        assert_eq!(mgr.synced_id_count(), 0);

        mgr.record_synced_id("b");
        mgr.reset_workspace_data();
        assert_eq!(mgr.synced_id_count(), 0);
        mgr.record_synced_id("c");
        mgr.clear_workspace_binding();
        assert_eq!(mgr.synced_id_count(), 0);
    }

    #[test]
    fn held_hard_deletes_are_deduped_released_persisted_and_reset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.held_hard_deletes().is_empty());

        mgr.hold_hard_delete("a");
        mgr.hold_hard_delete("b");
        mgr.hold_hard_delete("a");
        assert_eq!(mgr.held_hard_deletes(), ["a", "b"]);
        mgr.release_hard_delete("a");
        mgr.release_hard_delete("zzz");
        assert_eq!(mgr.held_hard_deletes(), ["b"]);

        mgr.save().unwrap();
        let mut reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(reloaded.held_hard_deletes(), ["b"], "survives a restart");

        reloaded.reset_workspace_data();
        assert!(reloaded.held_hard_deletes().is_empty());
    }

    /// A tombstone whose removal the tenant's access check refused is remembered by id:
    /// idempotent, released when it applies, durable across a restart, and dropped with
    /// the workspace data, the unbind and a changed database (a removal held for the old
    /// database would delete a note the restored one holds again).
    #[test]
    fn held_tombstones_are_deduped_released_persisted_and_reset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.held_tombstones().is_empty());

        mgr.hold_tombstone("a");
        mgr.hold_tombstone("b");
        mgr.hold_tombstone("a");
        assert_eq!(mgr.held_tombstones(), ["a", "b"]);
        mgr.release_tombstone("a");
        mgr.release_tombstone("zzz");
        assert_eq!(mgr.held_tombstones(), ["b"]);

        mgr.save().unwrap();
        let mut reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(reloaded.held_tombstones(), ["b"], "survives a restart");

        reloaded.reset_workspace_data();
        assert!(
            reloaded.held_tombstones().is_empty(),
            "workspace data reset"
        );
        reloaded.hold_tombstone("c");
        reloaded.clear_workspace_binding();
        assert!(reloaded.held_tombstones().is_empty(), "unbind");
        reloaded.reset_cursors_if_db_changed("epoch-1");
        reloaded.hold_tombstone("d");
        assert!(reloaded.reset_cursors_if_db_changed("epoch-2"));
        assert!(reloaded.held_tombstones().is_empty(), "changed database");
    }

    /// A removal that is held again after its entry was dropped is no longer waiting to be
    /// released: hold, drop, re-hold, release must leave its journal group held.
    #[test]
    fn a_removal_held_again_after_a_drop_keeps_its_journal_group() {
        use crate::conflict_journal::{notice_channel, ConflictJournal};
        let dir = tempfile::tempdir().unwrap();
        let journal = ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        );
        for (root, leaf) in [("a", "la"), ("b", "lb")] {
            let group = format!("tombstone:{root}");
            journal.protect(&group, [leaf.to_string()]).unwrap();
            journal.hold(&group).unwrap();
        }
        let mut mgr = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        mgr.hold_tombstone("a");
        mgr.hold_tombstone("b");
        mgr.clear_workspace_binding(); // drops both entries
        mgr.hold_tombstone("a"); // the retry holds "a" again
        mgr.release_dropped_held_removals(&journal);
        assert!(journal.is_held("tombstone:a"), "re-held removal stays held");
        assert!(
            !journal.is_held("tombstone:b"),
            "the dropped one is released"
        );
    }

    /// A removal owed to the cloud is the only record that a membership was taken away
    /// here: idempotent, per pair, durable across a restart, and dropped with the
    /// workspace data.
    #[test]
    fn pending_member_removals_are_deduped_cleared_persisted_and_reset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert!(mgr.pending_member_removals().is_empty());

        mgr.mark_pending_member_removal("coll-a", "note-1");
        mgr.mark_pending_member_removal("coll-a", "note-1");
        mgr.mark_pending_member_removal("coll-b", "note-1");
        assert_eq!(mgr.pending_member_removals().len(), 2);
        assert!(mgr.has_pending_member_removal("coll-a", "note-1"));
        assert!(!mgr.has_pending_member_removal("coll-a", "note-2"));

        mgr.clear_pending_member_removal("coll-b", "note-1");
        mgr.clear_pending_member_removal("coll-z", "note-9"); // never queued: a no-op
        assert_eq!(
            mgr.pending_member_removals(),
            [("coll-a".to_string(), "note-1".to_string())]
        );

        mgr.save().unwrap();
        let mut reloaded = SyncStateManager::load(path).unwrap();
        assert!(reloaded.has_pending_member_removal("coll-a", "note-1"));

        reloaded.reset_workspace_data();
        assert!(reloaded.pending_member_removals().is_empty());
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

    // ── workspace status and the removal wipe ─────────────────────────────────

    /// Only a node that actually reached the cloud counts as synced: an entry still at
    /// version zero is not workspace data.
    #[test]
    fn synced_node_ids_lists_only_nodes_that_landed() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.mark_synced("landed", 2);
        mgr.mark_synced("zero", 0);

        let ids = mgr.synced_node_ids();
        assert_eq!(ids.len(), 1);
        assert!(ids.contains("landed"));
    }

    #[test]
    fn the_stop_state_survives_a_restart_and_is_cleared_by_name() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.workspace_terminal(), None);
        mgr.set_workspace_terminal(WorkspaceTerminal::Suspended);
        mgr.save().unwrap();

        let mut reloaded = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(
            reloaded.workspace_terminal(),
            Some(WorkspaceTerminal::Suspended)
        );
        reloaded.set_workspace_terminal(WorkspaceTerminal::RemovedPendingWipe);
        reloaded.save().unwrap();
        assert_eq!(
            SyncStateManager::load(path.clone())
                .unwrap()
                .workspace_terminal(),
            Some(WorkspaceTerminal::RemovedPendingWipe)
        );
        reloaded.clear_workspace_terminal();
        reloaded.save().unwrap();
        assert_eq!(
            SyncStateManager::load(path).unwrap().workspace_terminal(),
            None
        );
    }

    #[test]
    fn the_bind_instant_is_kept_across_a_sign_out_and_cleared_by_an_unbind() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        assert_eq!(mgr.bound_at(), None);
        mgr.set_bound_person_id("p", "u");
        let first = mgr.bound_at().expect("recorded at the first bind");

        // Sign-out clears the identity but not when the database was bound; the next
        // sign-in keeps the original instant.
        mgr.clear_bound_person_id();
        assert_eq!(mgr.bound_at(), Some(first));
        mgr.set_bound_person_id("p", "u");
        assert_eq!(mgr.bound_at(), Some(first));

        // The kept person survives a sign-out, and the synced map describes one
        // workspace only.
        assert_eq!(mgr.local_person_id(), Some("p"));
        mgr.mark_synced("old-workspace-node", 3);
        mgr.set_workspace_terminal(WorkspaceTerminal::RemovedPendingWipe);
        assert!(mgr.removal_at().is_some());
        mgr.clear_workspace_binding();
        assert_eq!(mgr.local_person_id(), None);
        assert_eq!(mgr.removal_at(), None);
        assert!(mgr.synced_node_ids().is_empty());
        assert_eq!(mgr.bound_at(), None);
        assert_eq!(mgr.bound_person_id(), None);
        assert_eq!(mgr.workspace_terminal(), None);
    }

    /// The shared view of the binding's person follows a bind and an unbind and survives a
    /// sign-out, which clears the signed-in view; a state file that never named a binding
    /// loads with nobody.
    #[test]
    fn the_binding_person_handle_survives_a_sign_out_and_ends_with_an_unbind() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        let signed_in = mgr.bound_person_handle();
        let kept = mgr.local_person_handle();
        let read = |h: &Arc<std::sync::RwLock<Option<String>>>| h.read().unwrap().clone();
        assert_eq!(read(&kept), None);

        mgr.set_bound_person_id("p", "u");
        assert_eq!(read(&signed_in).as_deref(), Some("p"));
        assert_eq!(read(&kept).as_deref(), Some("p"));

        mgr.clear_bound_person_id();
        assert_eq!(read(&signed_in), None);
        assert_eq!(read(&kept).as_deref(), Some("p"));

        mgr.set_bound_person_id("q", "u2");
        mgr.clear_bound_person_id();
        assert_eq!(read(&kept).as_deref(), Some("q"));

        mgr.clear_workspace_binding();
        assert_eq!(read(&kept), None);
    }

    /// A sign-out ends the session's person, not the binding: the account the
    /// database is bound for (and its person) survive it and a restart, and only an
    /// unbind forgets them.
    #[test]
    fn the_account_survives_a_sign_out_and_a_restart_and_an_unbind_clears_it() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.account_uid(), None);
        mgr.set_bound_person_id("p", "uid-1");
        mgr.clear_bound_person_id();
        mgr.save().unwrap();

        let mut back = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(back.bound_person_id(), None, "the session's person is gone");
        assert_eq!(
            back.account_uid(),
            Some("uid-1"),
            "the binding's account is not"
        );
        assert_eq!(back.local_person_id(), Some("p"));

        back.clear_workspace_binding();
        back.save().unwrap();
        let unbound = SyncStateManager::load(path).unwrap();
        assert_eq!(unbound.account_uid(), None);
        assert_eq!(unbound.local_person_id(), None);
    }

    /// Outside a removal, the account that binds is the binding's account. During a
    /// removal, another account's bind leaves the removed account (and its person) in
    /// place, so it cannot become the account that may lift the removal; the removed
    /// account itself, and an unbind, still can.
    #[test]
    fn another_account_does_not_take_over_a_removed_binding() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.set_bound_person_id("p-a", "uid-a");
        // Not removed: a bind by another account takes the binding over.
        mgr.set_bound_person_id("p-b", "uid-b");
        assert_eq!(mgr.account_uid(), Some("uid-b"));
        mgr.set_bound_person_id("p-a", "uid-a");

        for terminal in [
            WorkspaceTerminal::RemovedPendingWipe,
            WorkspaceTerminal::Removed,
        ] {
            mgr.set_workspace_terminal(terminal);
            mgr.clear_bound_person_id();
            mgr.set_bound_person_id("p-b", "uid-b");
            assert_eq!(
                mgr.bound_person_id(),
                Some("p-b"),
                "{terminal:?}: the session's person"
            );
            assert_eq!(
                mgr.account_uid(),
                Some("uid-a"),
                "{terminal:?}: still the removed account"
            );
            assert_eq!(mgr.local_person_id(), Some("p-a"), "{terminal:?}");
            // The removed account itself binds as usual.
            mgr.set_bound_person_id("p-a", "uid-a");
            assert_eq!(mgr.account_uid(), Some("uid-a"));
            assert_eq!(mgr.bound_person_id(), Some("p-a"));
        }

        // A suspension is not a removal: another account takes the binding over.
        mgr.set_workspace_terminal(WorkspaceTerminal::Suspended);
        mgr.set_bound_person_id("p-b", "uid-b");
        assert_eq!(mgr.account_uid(), Some("uid-b"));

        // After an unbind the next account is the binding's, removed or not before.
        mgr.set_workspace_terminal(WorkspaceTerminal::Removed);
        mgr.clear_workspace_binding();
        mgr.set_bound_person_id("p-c", "uid-c");
        assert_eq!(mgr.account_uid(), Some("uid-c"));
    }

    /// The reset empties the on-disk per-node and edge tables too, not just memory,
    /// and keeps the identity and the stop state.
    #[test]
    fn reset_workspace_data_empties_the_maps_and_cursors_on_disk() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("n1", 4);
        mgr.record_edge_endpoints("e1", "n1", "n2");
        mgr.set_sync_cursor(9);
        mgr.set_rel_cursor(7);
        mgr.set_known_collections(vec!["c1".into()]);
        mgr.set_suspect_collection_loss(Some(crate::pull::membership::SuspectLoss {
            dropped: vec!["c1".into()],
            first_seen: Utc::now(),
            sightings: 2,
        }));
        mgr.mark_pending_delete("gone");
        mgr.set_bound_person_id("p", "u");
        mgr.set_workspace_terminal(WorkspaceTerminal::RemovedPendingWipe);
        mgr.save().unwrap();

        mgr.reset_workspace_data();
        mgr.save().unwrap();

        let back = SyncStateManager::load(path).unwrap();
        assert!(back.synced_node_ids().is_empty());
        assert!(back.get_node_state("n1").is_none());
        assert!(back.edge_endpoints("e1").is_none());
        assert_eq!(back.last_sync_cursor(), None);
        assert_eq!(back.last_rel_cursor(), None);
        assert!(back.known_collections().is_empty());
        assert!(back.suspect_collection_loss().is_none());
        assert!(back.pending_deletes().is_empty());
        assert_eq!(back.bound_person_id(), Some("p"));
        assert_eq!(
            back.workspace_terminal(),
            Some(WorkspaceTerminal::RemovedPendingWipe)
        );
    }

    // ── pushed edits ───────────────────────────────────────────────────

    fn ids(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    /// The latest pushed text per note is kept (a later push replaces it), survives a
    /// reload, and an emptied note keeps nothing.
    #[test]
    fn a_pushed_edit_is_kept_per_note_replaced_and_survives_a_reload() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.record_pushed_edit("n1", "first", "fp1", 2);
        mgr.record_pushed_edit("n1", "second", "fp2", 3);
        mgr.record_pushed_edit("n2", "other", "fpo", 5);
        let got = mgr.pushed_edits_of(&ids(&["n1", "n2", "n3"]));
        assert_eq!(got.len(), 2, "one record per note: {got:?}");
        assert_eq!(got["n1"].content, "second");
        assert_eq!(got["n1"].cloud_version, 3);
        assert_eq!(got["n1"].fingerprint, "fp2");
        assert!(!got["n1"].saved);

        drop(mgr);
        let mut back = SyncStateManager::load(path).unwrap();
        assert!(back.has_pushed_edit("n1") && back.has_pushed_edit("n2"));
        assert_eq!(back.pushed_edits_of(&ids(&["n1"]))["n1"].content, "second");

        // The person emptied the note and it was pushed: nothing is left to lose.
        back.record_pushed_edit("n1", "  \n", "fpe", 4);
        assert!(!back.has_pushed_edit("n1"));
        assert!(back.pushed_edits_of(&ids(&["n1"])).is_empty());
    }

    /// A landing of other text at a later version means the cloud moved past this
    /// device's push: the record goes. The same text at a later version (a peer's move)
    /// keeps it, now at that version. An older or equal landing changes nothing.
    #[test]
    fn a_landing_settles_the_pushed_edit_against_the_cloud_text() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.record_pushed_edit("n1", "mine", "fp-mine", 3);
        mgr.record_synced_content("n1", "fp-mine".into(), 3);
        assert!(mgr.has_pushed_edit("n1"), "the push's own acknowledgement");

        mgr.record_synced_content("n1", "fp-mine".into(), 4);
        assert_eq!(
            mgr.pushed_edits_of(&ids(&["n1"]))["n1"].cloud_version,
            4,
            "a move bumped the version, the text is still the pushed text"
        );

        mgr.record_synced_content("n1", "fp-theirs".into(), 4);
        assert!(mgr.has_pushed_edit("n1"), "not past the recorded version");

        mgr.record_synced_content("n1", "fp-theirs".into(), 5);
        assert!(
            !mgr.has_pushed_edit("n1"),
            "another device edited after this push"
        );
        assert!(mgr.pushed_edits_of(&ids(&["n1"])).is_empty());
    }

    #[test]
    fn the_saved_flag_and_forgetting_a_pushed_edit_persist() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.record_pushed_edit("n1", "a", "fa", 2);
        mgr.record_pushed_edit("n2", "b", "fb", 2);
        mgr.mark_pushed_edits_saved(&ids(&["n1"]));
        mgr.forget_pushed_edits(&ids(&["n2", "unknown"]));
        drop(mgr);
        let back = SyncStateManager::load(path).unwrap();
        let got = back.pushed_edits_of(&ids(&["n1", "n2"]));
        assert_eq!(got.len(), 1);
        assert!(got["n1"].saved);
        // A new push of the note is a new text: it is not saved yet.
        let mut back = back;
        back.record_pushed_edit("n1", "a2", "fa2", 3);
        assert!(!back.pushed_edits_of(&ids(&["n1"]))["n1"].saved);
    }

    /// Leaving the workspace (the reset behind the removal wipe and the unbind) takes the
    /// pushed text with it, on disk too; a push after the reset and before the save
    /// survives the save.
    #[test]
    fn resetting_the_workspace_data_clears_the_pushed_edits_on_disk() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.record_pushed_edit("n1", "a", "fa", 2);
        mgr.save().unwrap();

        mgr.reset_workspace_data();
        assert!(!mgr.has_pushed_edit("n1"));
        mgr.record_pushed_edit("n9", "pushed after the reset", "f9", 1);
        mgr.save().unwrap();

        let back = SyncStateManager::load(path).unwrap();
        assert!(!back.has_pushed_edit("n1"));
        assert!(
            back.has_pushed_edit("n9"),
            "a later push is not wiped by the save"
        );
    }

    /// A text longer than a Saved copy keeps is stored cut, with the marker, within the
    /// same limit; a shorter one is stored whole.
    #[test]
    fn a_long_pushed_text_is_stored_cut_within_the_limit() {
        use crate::conflict_journal::{PUSHED_TEXT_CUT_MARKER, PUSHED_TEXT_MAX_BYTES};
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        // Multi-byte characters: the cut must land on a character boundary.
        let long = "é".repeat(PUSHED_TEXT_MAX_BYTES);
        mgr.record_pushed_edit("big", &long, "f", 2);
        mgr.record_pushed_edit("small", "short", "f", 2);
        let got = mgr.pushed_edits_of(&ids(&["big", "small"]));
        assert!(got["big"].content.len() <= PUSHED_TEXT_MAX_BYTES);
        // A 100 KiB note (past the old 64 KiB cap) is kept whole.
        let mid = "x".repeat(100 * 1024);
        mgr.record_pushed_edit("mid", &mid, "f", 2);
        assert_eq!(mgr.pushed_edits_of(&ids(&["mid"]))["mid"].content, mid);
        assert!(got["big"].content.ends_with(PUSHED_TEXT_CUT_MARKER));
        assert!(got["big"].content.starts_with("ééé"));
        assert_eq!(got["small"].content, "short");
    }

    /// The same row pushed again does not rewrite the text: only the version moves.
    #[test]
    fn the_same_pushed_row_only_advances_the_version() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.record_pushed_edit("n1", "text", "fp", 2);
        // Prove the text is not written again: change it behind the manager's back.
        mgr.conn
            .execute("UPDATE pushed_edits SET content = 'sentinel'", [])
            .unwrap();
        mgr.record_pushed_edit("n1", "text", "fp", 5);
        let got = mgr.pushed_edits_of(&ids(&["n1"]));
        assert_eq!(got["n1"].content, "sentinel");
        assert_eq!(got["n1"].cloud_version, 5);
    }

    /// A change of properties or lifecycle leaves the text part alone: the synced text is
    /// "the same", and a landing of it keeps the record.
    #[test]
    fn only_a_change_of_text_counts_as_a_text_edit() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        let fp = |text: &str, props: serde_json::Value| {
            crate::merge::content_fingerprint("text", text, &props, "active")
        };
        // Unknown synced text: counts as changed.
        assert!(mgr.text_differs_from_synced("n1", &fp("a", serde_json::json!({}))));
        mgr.record_synced_content("n1", fp("a", serde_json::json!({})), 1);
        assert!(!mgr.text_differs_from_synced("n1", &fp("a", serde_json::json!({"done": true}))));
        assert!(mgr.text_differs_from_synced("n1", &fp("b", serde_json::json!({}))));

        // A record of "b", then a property-only landing of the same text: kept.
        mgr.record_pushed_edit("n1", "b", &fp("b", serde_json::json!({})), 2);
        mgr.record_synced_content("n1", fp("b", serde_json::json!({"done": true})), 3);
        assert_eq!(mgr.pushed_edits_of(&ids(&["n1"]))["n1"].cloud_version, 3);
    }

    #[test]
    fn the_saved_ids_are_those_flagged_saved() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.record_pushed_edit("a", "x", "f", 1);
        mgr.record_pushed_edit("b", "y", "f", 1);
        mgr.mark_pushed_edits_saved(&ids(&["b"]));
        assert_eq!(mgr.saved_pushed_edit_ids(), vec!["b".to_string()]);
    }

    /// A base stored by the previous build (the hash alone) after an upgrade: it is kept as
    /// it is, the sweep does not see the note as changed, and the text-only rule says
    /// "changed" only for content that differs from it.
    #[test]
    fn an_old_format_base_is_not_a_change_and_does_not_make_noise() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let fp = |text: &str, props: serde_json::Value| {
            crate::merge::content_fingerprint("text", text, &props, "active")
        };
        let old_of = |f: String| f.split_once('.').unwrap().0.to_string();
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("n1", 3);
        mgr.confirm_local("n1", 3);
        mgr.record_synced_content("n1", old_of(fp("same", serde_json::json!({}))), 3);
        mgr.save().unwrap();
        drop(mgr);

        let mgr = SyncStateManager::load(path).unwrap();
        let stored = mgr
            .get_node_state("n1")
            .unwrap()
            .synced_content
            .clone()
            .unwrap();
        assert!(
            !crate::merge::has_text_part(&stored),
            "kept as stored, not rewritten"
        );
        // Nothing is dirty: the local version equals the confirmed one.
        let local = HashMap::from([("n1".to_string(), 3u64)]);
        assert!(mgr.find_unsynced_nodes(&local).is_empty());
        // The very same content: not an edit, no record.
        assert!(!mgr.text_differs_from_synced("n1", &fp("same", serde_json::json!({}))));
        // Another text: an edit, recorded.
        assert!(mgr.text_differs_from_synced("n1", &fp("edited", serde_json::json!({}))));
    }

    #[test]
    fn parked_rows_are_capped_versioned_stored_per_row_and_released_with_their_push_hold() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let row = serde_json::json!({ "id": "n" });
        let f = ("peerfield", "text");
        assert!(mgr.park_row("n", row.clone(), "r", 3, true, f).unwrap());
        // An older row does not replace it; a newer one does, keeping `existed_locally`.
        assert!(mgr
            .park_row("n", row.clone(), "older", 1, false, f)
            .unwrap());
        assert_eq!(mgr.parked_rows()[0].1.version, 3);
        assert!(mgr
            .park_row("n", row.clone(), "newer", 5, false, f)
            .unwrap());
        let held = mgr.parked_row("n").unwrap();
        assert_eq!((held.version, held.existed_locally), (5, true));
        assert!(mgr
            .parked_fields_summary()
            .unwrap()
            .contains("text.peerfield"));
        // Durable without a state save, and the hold comes back with it.
        let reloaded = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(reloaded.parked_row("n").unwrap().version, 5);
        assert!(reloaded.is_unconfirmed_root("n"));
        // The hold is not released by the "root landed" path while the entry stands.
        assert!(mgr.is_unconfirmed_root("n"));
        mgr.confirm_root_in_cloud("n");
        assert!(mgr.is_unconfirmed_root("n"));
        // An apply of an older version leaves it; of this version or later releases both.
        mgr.unpark_row_up_to("n", 4);
        assert_eq!(mgr.parked_row_count(), 1);
        mgr.unpark_row_up_to("n", 5);
        assert_eq!(mgr.parked_row_count(), 0);
        assert!(!mgr.is_unconfirmed_root("n"));
        assert_eq!(SyncStateManager::load(path).unwrap().parked_row_count(), 0);
        // The row cap.
        for i in 0..MAX_PARKED_ROWS {
            assert!(mgr
                .park_row(&format!("n{i}"), row.clone(), "r", 1, false, f)
                .unwrap());
        }
        assert!(!mgr
            .park_row("one-too-many", row.clone(), "r", 1, false, f)
            .unwrap());
        assert!(
            mgr.park_row("n0", row, "r", 2, false, f).unwrap(),
            "an existing entry may be replaced"
        );
    }

    /// Comments and replies held for their link or author have their own limit: a full list of
    /// other set-aside rows does not stop them, they do not fill that list, and past their own
    /// limit the one oldest in the workspace is dropped to make room rather than stopping the pull.
    #[test]
    fn held_comments_have_their_own_limit_and_never_stop_the_pull() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        let f = ("", "comment");
        let row = |seq: usize| serde_json::json!({ "sync_seq": seq });
        let link = format!("{HELD_FOR_LINK_PREFIX}its comment_on link");
        let author = format!("{HELD_FOR_AUTHOR_PREFIX}no author");
        for i in 0..MAX_PARKED_ROWS {
            assert!(mgr
                .park_row(&format!("n{i}"), row(i), "r", 1, false, ("x", "text"))
                .unwrap());
        }
        assert!(!mgr
            .park_row("refused", row(0), "r", 1, false, ("x", "text"))
            .unwrap());
        for i in 0..MAX_HELD_ROWS {
            let reason = if i % 2 == 0 { &link } else { &author };
            assert!(mgr
                .park_row(&format!("h{i}"), row(10 + i), reason, 1, false, f)
                .unwrap());
        }
        assert_eq!(mgr.parked_row_count(), MAX_PARKED_ROWS + MAX_HELD_ROWS);
        // One more held row: the held row oldest in the workspace goes, nothing else.
        assert!(mgr
            .park_row("newest", row(1_000_000), &link, 1, false, f)
            .unwrap());
        assert_eq!(mgr.parked_row_count(), MAX_PARKED_ROWS + MAX_HELD_ROWS);
        assert!(
            mgr.parked_row("h0").is_none(),
            "the oldest held row was dropped"
        );
        assert!(mgr.parked_row("h1").is_some());
        assert!(mgr.parked_row("n0").is_some(), "other set-aside rows stay");
        // Releasing a field-waiting row makes room for another, held rows notwithstanding.
        mgr.unpark_row_up_to("n0", 1);
        assert!(mgr
            .park_row("refused", row(0), "r", 1, false, ("x", "text"))
            .unwrap());
    }

    /// A workspace without cloud migration 49 is named on the status pill until a pull goes
    /// through.
    #[test]
    fn a_workspace_missing_migration_49_is_named_until_a_pull_goes_through() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        mgr.note_author_columns_missing(true);
        assert_eq!(
            mgr.status_notice(),
            Some(format!(
                "Sync is stopped: {}.",
                crate::pull::replay::MISSING_AUTHOR_COLUMNS
            ))
        );
        mgr.note_author_columns_missing(false);
        assert_eq!(mgr.status_notice(), None);
    }

    /// A state file an earlier build wrote, with a parked row in it, is migrated into the table AND
    /// rewritten without the row at once: a release followed by a restart before any other save
    /// does not bring the row back.
    #[test]
    fn migrated_parked_rows_do_not_come_back_after_a_release_and_a_restart() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        SyncStateManager::load(path.clone())
            .unwrap()
            .save()
            .unwrap();
        let mut raw: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        raw["parked_rows"] = serde_json::json!({ "old": {
            "row": { "id": "old" }, "reason": "r", "version": 1,
            "existed_locally": false, "field": "f", "node_type": "text"
        }});
        std::fs::write(&path, serde_json::to_string(&raw).unwrap()).unwrap();

        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(mgr.parked_row_count(), 1, "migrated");
        assert!(mgr.is_unconfirmed_root("old"));
        mgr.unpark_row_up_to("old", i64::MAX);
        assert_eq!(mgr.parked_row_count(), 0);
        // No save in between: a restart.
        drop(mgr);
        let reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(reloaded.parked_row_count(), 0, "not resurrected");
        assert!(!reloaded.is_unconfirmed_root("old"));
    }

    /// A delete that fails after a release is retried before the next parked-row write; a reset
    /// that cannot DELETE empties the table by dropping it; an unreadable stored row stays held
    /// and shown; the byte accounting returns to zero; and the connection is back to
    /// `synchronous=NORMAL` after the durable write.
    #[test]
    fn parked_row_store_failures_are_retried_loud_and_safe() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let f = ("peerfield", "text");
        assert!(mgr
            .park_row("a", serde_json::json!({}), "r", 1, false, f)
            .unwrap());
        assert!(mgr
            .park_row("b", serde_json::json!({}), "r", 1, false, f)
            .unwrap());
        let sync: i64 = mgr
            .conn
            .query_row("PRAGMA synchronous", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sync, 1, "NORMAL again after the durable write");

        // A delete that fails: released in memory, retried later.
        mgr.conn
            .execute_batch("CREATE TRIGGER no_delete BEFORE DELETE ON parked_rows BEGIN SELECT RAISE(ABORT, 'no'); END;")
            .unwrap();
        mgr.unpark_row_up_to("a", i64::MAX);
        assert_eq!(mgr.parked_row_count(), 1);
        assert!(!mgr.is_unconfirmed_root("a"));
        assert_eq!(mgr.parked_bytes, mgr.parked_sizes.values().sum::<usize>());
        mgr.conn.execute_batch("DROP TRIGGER no_delete").unwrap();
        mgr.flush_parked_deletes();
        assert_eq!(
            SyncStateManager::load(path.clone())
                .unwrap()
                .parked_row_count(),
            1,
            "only b is left"
        );

        // A reset that cannot DELETE still empties the table.
        mgr.conn
            .execute_batch("CREATE TRIGGER no_delete BEFORE DELETE ON parked_rows BEGIN SELECT RAISE(ABORT, 'no'); END;")
            .unwrap();
        mgr.reset_workspace_data();
        assert_eq!(mgr.parked_row_count(), 0);
        assert_eq!(mgr.parked_bytes, 0);
        assert_eq!(
            SyncStateManager::load(path.clone())
                .unwrap()
                .parked_row_count(),
            0
        );

        // An unreadable body is kept, held and shown, not dropped.
        mgr.conn
            .execute(
                "INSERT INTO parked_rows (node_id, version, bytes, body) VALUES ('bad', 4, 3, 'xyz')",
                [],
            )
            .unwrap();
        let reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(reloaded.parked_row("bad").unwrap().version, 4);
        assert!(reloaded.is_unconfirmed_root("bad"));
        assert!(reloaded
            .parked_fields_summary()
            .unwrap()
            .contains("(unreadable)"));

        // A single row larger than the limit never parks.
        let mut mgr = reloaded;
        let huge = serde_json::json!({ "content": "x".repeat(MAX_PARKED_BYTES + 1) });
        assert!(!mgr.park_row("huge", huge, "r", 1, false, f).unwrap());
    }

    /// A delete that fails while the insert works: a node released and parked again is not deleted
    /// by the stale pending delete, and nothing is parked while the table still has to be emptied.
    #[test]
    fn a_stale_pending_delete_does_not_remove_a_row_parked_again() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let f = ("peerfield", "text");
        assert!(mgr
            .park_row("a", serde_json::json!({}), "r", 1, false, f)
            .unwrap());
        mgr.block_parked_deletes(true);
        mgr.unpark_row_up_to("a", i64::MAX);
        assert!(mgr
            .park_row("a", serde_json::json!({}), "r", 2, false, f)
            .unwrap());
        mgr.block_parked_deletes(false);
        mgr.flush_parked_deletes();
        assert_eq!(mgr.parked_row_count(), 1);
        let reloaded = SyncStateManager::load(path).unwrap();
        assert_eq!(
            reloaded.parked_row("a").unwrap().version,
            2,
            "the live row survived the flush"
        );
    }

    #[test]
    fn parked_rows_are_capped_by_total_bytes_and_a_failed_store_is_an_error() {
        let dir = tempdir().unwrap();
        let mut mgr = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        let f = ("peerfield", "text");
        let big = serde_json::json!({ "content": "x".repeat(MAX_PARKED_BYTES / 4 + 1) });
        for i in 0..3 {
            assert!(mgr
                .park_row(&format!("b{i}"), big.clone(), "r", 1, false, f)
                .unwrap());
        }
        assert!(
            !mgr.park_row("b3", big.clone(), "r", 1, false, f).unwrap(),
            "the fourth quarter-of-the-limit row would pass the byte cap"
        );
        // A summary of more than ten fields says how many more.
        for i in 0..12 {
            let field = format!("f{i:02}");
            assert!(mgr
                .park_row(
                    &format!("s{i}"),
                    serde_json::json!({}),
                    "r",
                    1,
                    false,
                    (&field, "text")
                )
                .unwrap());
        }
        let text = mgr.parked_fields_summary().unwrap();
        assert!(
            text.contains("text.f00") && !text.contains("text.f11"),
            "{text}"
        );
        assert!(
            text.contains("peerfield") || text.contains("and 3 more"),
            "{text}"
        );
        mgr.break_parked_storage();
        assert!(mgr
            .park_row("late", serde_json::json!({}), "r", 1, false, f)
            .is_err());
    }

    #[test]
    fn held_roots_persist_clear_when_the_pull_lands_them_and_reset_with_the_workspace() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        let ids = vec!["r1".to_string(), "r2".to_string(), "r3".to_string()];
        mgr.hold_unconfirmed_roots(&ids);
        mgr.save().unwrap();
        assert!(mgr.is_unconfirmed_root("r1"));
        let handle = mgr.unconfirmed_roots_handle();
        assert!(handle.lock().unwrap().contains("r2"));

        let mut reloaded = SyncStateManager::load(path.clone()).unwrap();
        assert!(reloaded.is_unconfirmed_root("r1") && reloaded.is_unconfirmed_root("r3"));
        // A pull that lands (or echoes) a root releases it; other roots stay held.
        reloaded.mark_synced_landed("r1", 3, 3);
        reloaded.mark_synced_echo("r2", 3, 3);
        reloaded.save().unwrap();
        assert!(!reloaded.is_unconfirmed_root("r1") && !reloaded.is_unconfirmed_root("r2"));
        assert!(reloaded.is_unconfirmed_root("r3"));
        let again = SyncStateManager::load(path).unwrap();
        assert!(!again.is_unconfirmed_root("r1") && again.is_unconfirmed_root("r3"));

        // A workspace reset (or a failed bind) forgets what was held for it.
        reloaded.reset_workspace_data();
        assert!(!reloaded.is_unconfirmed_root("r3"));
    }

    #[test]
    fn releasing_a_kept_root_drops_its_bind_mark_but_leaves_other_marks_alone() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.json");
        let mut mgr = SyncStateManager::load(path.clone()).unwrap();
        mgr.mark_synced("held", 1);
        mgr.mark_synced("synced", 4);
        mgr.hold_unconfirmed_roots(&["held".to_string()]);

        mgr.release_kept_root("held");
        mgr.release_kept_root("synced");
        mgr.save().unwrap();

        assert!(!mgr.is_unconfirmed_root("held"));
        assert_eq!(
            mgr.get_node_state("held")
                .unwrap()
                .last_synced_cloud_version,
            0
        );
        assert_eq!(
            mgr.get_node_state("synced")
                .unwrap()
                .last_synced_cloud_version,
            4,
            "a row that was not held keeps its mark"
        );
        let again = SyncStateManager::load(path).unwrap();
        assert_eq!(
            again
                .get_node_state("held")
                .unwrap()
                .last_synced_cloud_version,
            0
        );
    }
}
