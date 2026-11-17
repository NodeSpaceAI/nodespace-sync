//! The Sync app's local conflict journal (ADR-068 §6, ADR-026 as amended).
//!
//! Version OCC detects a conflict, last-write-wins by timestamp picks the winner
//! ([`crate::conflict`]), and the **loser** is recorded here as a
//! [`SupersededEdit`] so nothing a person typed disappears silently. The journal is a
//! Sync-owned local store: core's own journal cannot hold sync kinds (ADR-081), and
//! nothing in this file ever reaches a push payload or the cloud.
//!
//! # Storage
//!
//! JSON Lines, append-only, one tagged record per line, in the Sync state root
//! (`~/.nodespace` in production, a scratch `NODESPACE_HOME` in tests), one file per
//! signed-in user: `conflict-journal-{user}.jsonl`. There is no diff-merge; the node is
//! the conflict unit.
//!
//! # Size cap and rotation
//!
//! The file is bounded. Before an append, a current file at or above
//! [`ConflictJournal::DEFAULT_MAX_BYTES`] (8 MiB, tens of thousands of ordinary text
//! edits) is rotated: it becomes `conflict-journal-{user}.jsonl.1`, replacing any
//! previous `.1`. The journal therefore holds at most two generations (about twice the
//! cap) and the OLDEST generation is the one dropped. Rotation never truncates a
//! record: a line is written whole into whichever generation is current, and a single
//! record larger than the cap simply makes the next append rotate. Readers
//! ([`ConflictJournal::read_all`]) return the older generation first, so the order is
//! chronological.
//!
//! Rotation is the only place a record is ever lost, so it says so: before the old
//! generation is replaced, a `warn` names how many records go with it
//! ([`ConflictJournal::dropped_on_rotation`] counts them). Records of an **open
//! held operation** are exempt: a subtree drop or tombstone that was held back (a node
//! changed while it was being deleted) has already deleted some of its journaled
//! nodes, so the journal holds their only copy until the operation completes. Such
//! nodes are registered with [`ConflictJournal::protect`]; rotation carries their
//! records into the new generation instead of dropping them, until
//! [`ConflictJournal::release`].
//!
//! # Duplicates
//!
//! A node that keeps losing the same way (the replace is skipped because the person
//! kept typing, the next push loses again) would append the same full content each
//! time and evict unrelated older records. An append identical to the PREVIOUS record
//! for the same node (cause, losing content and properties, winning version) is
//! skipped while that earlier record is still on disk, and counts as recorded.
//!
//! # Notification
//!
//! Every recorded edit also emits a [`ConflictNotice`] on a `tokio` broadcast channel
//! the daemon streams to the app (`WatchConflicts`). The notice is deliberately thin
//! (node id, cause, time); the Conflicts list that browses full records is a separate
//! deliverable. A failed append still notifies: the person must hear that an edit was
//! superseded. Only a record that was actually written is announced: a failed append
//! sends no notice, and callers treat the failure as "do not destroy the local edit".

use std::collections::{HashMap, HashSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

/// Why an edit lost (ADR-068 §6). Serialised as `occ`, `delete_wins`, `rls`,
/// `unsynced_at_removal`, `pushed_edit_lost`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictCause {
    /// Version OCC detected two diverging edits and the other side's timestamp was
    /// later (last-write-wins).
    Occ,
    /// The node was deleted elsewhere; a delete wins over a concurrent edit (ADR-042).
    DeleteWins,
    /// The database refused the write (row-level security, SQLSTATE `42501` or a
    /// zero-row UPDATE/DELETE). Not a version conflict (ADR-096 §7).
    Rls,
    /// A note the person wrote that the cloud never received was kept on this device
    /// when they were removed from the workspace (ADR-096 §7). Only ever the cause of a
    /// notice; the record itself is an [`UnsyncedNoteAtRemoval`].
    UnsyncedAtRemoval,
    /// This device pushed an edit to a note, and another device's delete removed the
    /// note without having seen it (#793). The record holds the text this device
    /// pushed. Unlike [`ConflictCause::DeleteWins`], nothing was lost from the local
    /// row (it was held exactly as synced): the cloud is where the edit went missing.
    PushedEditLost,
}

impl ConflictCause {
    /// The stable wire/journal spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            ConflictCause::Occ => "occ",
            ConflictCause::DeleteWins => "delete_wins",
            ConflictCause::Rls => "rls",
            ConflictCause::UnsyncedAtRemoval => "unsynced_at_removal",
            ConflictCause::PushedEditLost => "pushed_edit_lost",
        }
    }
}

/// One losing edit. Every field except `node_id`, `cause` and `detected_at` is
/// optional because the cause decides what is still knowable: a rejected DELETE has no
/// losing content (the node is already gone locally), a cache-missed cloud side has no
/// commit time, and so on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SupersededEdit {
    pub node_id: String,
    pub cause: ConflictCause,
    /// The content the local edit carried.
    pub losing_content: Option<String>,
    /// The properties the local edit carried.
    pub losing_properties: Option<Value>,
    /// The losing edit's own `modified_at` (the pushing device's clock).
    pub losing_modified_at: Option<DateTime<Utc>>,
    /// The cloud version that won. `None` when nothing replaced the edit (an `rls`
    /// INSERT drop has no cloud row).
    pub winning_version: Option<i64>,
    /// The winner's time (the Postgres commit time when known, else the replicated
    /// `modified_at`).
    pub winning_modified_at: Option<DateTime<Utc>>,
    /// The cloud version this edit was based on (the OCC expectation).
    pub local_base_version: Option<i64>,
    /// For a move that lost to another move of the same note: the parent this device
    /// moved the note under, and the parent that won (`None` = the root). A record of a
    /// move has at least one of the two (they differ); both are `None` for an edit of
    /// text. The note itself stays as the winner placed it.
    #[serde(default)]
    pub losing_parent_id: Option<String>,
    #[serde(default)]
    pub winning_parent_id: Option<String>,
    pub detected_at: DateTime<Utc>,
}

impl SupersededEdit {
    /// A record for `node_id` with just the cause and the detection time.
    pub fn new(node_id: impl Into<String>, cause: ConflictCause) -> Self {
        Self {
            node_id: node_id.into(),
            cause,
            losing_content: None,
            losing_properties: None,
            losing_modified_at: None,
            winning_version: None,
            winning_modified_at: None,
            local_base_version: None,
            losing_parent_id: None,
            winning_parent_id: None,
            detected_at: Utc::now(),
        }
    }

    /// Attach the losing edit's content, properties and time.
    pub fn losing(
        mut self,
        content: Option<String>,
        properties: Option<Value>,
        modified_at: Option<DateTime<Utc>>,
    ) -> Self {
        self.losing_content = content;
        self.losing_properties = properties;
        self.losing_modified_at = modified_at;
        self
    }

    /// Attach the winner's version and time.
    pub fn winning(mut self, version: Option<i64>, modified_at: Option<DateTime<Utc>>) -> Self {
        self.winning_version = version;
        self.winning_modified_at = modified_at;
        self
    }

    /// Attach the OCC base version the losing edit was written against.
    pub fn base(mut self, local_base_version: Option<i64>) -> Self {
        self.local_base_version = local_base_version;
        self
    }

    /// Mark the loser as a move: the parent it chose and the parent that won.
    pub fn moved(
        mut self,
        losing_parent_id: Option<String>,
        winning_parent_id: Option<String>,
    ) -> Self {
        self.losing_parent_id = losing_parent_id;
        self.winning_parent_id = winning_parent_id;
        self
    }
}

/// Why a note counted as unsynced when the removal wipe reached it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnsyncedReason {
    /// The cloud never confirmed the note: it was created after the bind and no push
    /// of it was ever acknowledged (a rejected insert, a push that was still queued).
    NeverSynced,
    /// The cloud holds an older version: the person edited the note after the last
    /// version that was confirmed.
    EditedSinceLastSync,
}

/// A note the person wrote that the cloud does not hold, saved on this device just
/// before the removal wipe deleted it (ADR-096 §7). It carries what is needed to
/// recover the note by hand: its text, properties, place in the outline and times.
/// It is never replayed into the workspace automatically, and nothing here ever
/// reaches a push payload or the cloud.
///
/// Only the person's OWN unsynced content is journaled: a note the cloud holds
/// (everything the synced-state map records, at the version the cloud confirmed) is
/// wiped without a record, because the person lost access to it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UnsyncedNoteAtRemoval {
    pub node_id: String,
    pub node_type: String,
    pub content: String,
    pub properties: Value,
    /// The note's parent in the local outline when it was saved (`None` for a root).
    pub parent_id: Option<String>,
    /// The notes this note mentioned.
    pub mentions: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub modified_at: DateTime<Utc>,
    /// The local version the snapshot was read at.
    pub local_version: i64,
    /// The sweep mark recorded for this note: a version on the CLOUD's counter, for
    /// information only (`None`: no mark). Whether the note was edited since the cloud
    /// last held it is decided from the separate confirmed local version.
    pub last_synced_version: Option<i64>,
    pub reason: UnsyncedReason,
    /// When the removal was detected on this device.
    pub removed_at: DateTime<Utc>,
    /// The name of the workspace the person was removed from (the journal is shared by
    /// every database of this user).
    #[serde(default)]
    pub workspace: Option<String>,
    /// When this record was written.
    pub saved_at: DateTime<Utc>,
}

impl UnsyncedNoteAtRemoval {
    /// What makes two records "the same note": its text and properties. Not the times,
    /// and not the parent: a retried wipe sees the note after its parent was already
    /// deleted, and that is still the same note.
    fn fingerprint(&self) -> String {
        format!(
            "{}|{}|{}|{:?}|{:?}",
            self.node_id, self.node_type, self.content, self.properties, self.mentions
        )
    }
}

/// Any record the journal holds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JournalRecord {
    SupersededEdit(SupersededEdit),
    UnsyncedNoteAtRemoval(UnsyncedNoteAtRemoval),
}

/// The on-disk line is a [`JournalRecord`]: tagged with its kind so the journal can
/// grow the other Sync kind (`DuplicateReactiveCreate`, ADR-068 §4) without a format
/// change.
type JournalLine = JournalRecord;

/// What the app is told when an edit is superseded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictNotice {
    pub node_id: String,
    pub cause: ConflictCause,
    pub detected_at: DateTime<Utc>,
}

/// Capacity of the notification channel. A lagging subscriber misses old notices
/// (the journal still has the records); it never blocks a writer.
const NOTICE_CHANNEL_CAPACITY: usize = 256;

/// A fresh notification channel. The daemon creates ONE for its lifetime so a
/// `WatchConflicts` stream survives an orchestrator restart (a database switch).
pub fn notice_channel() -> broadcast::Sender<ConflictNotice> {
    broadcast::channel(NOTICE_CHANNEL_CAPACITY).0
}

#[derive(Serialize, Deserialize)]
struct PersistedGroup {
    group: String,
    since: i64,
    ids: Vec<String>,
    /// A held group (see [`ConflictJournal::hold`]) is exempt from expiry and eviction.
    #[serde(default)]
    held: bool,
}

type Protected = (
    Vec<(String, HashSet<String>)>,
    HashMap<String, i64>,
    HashSet<String>,
);

/// Read the persisted protection set, dropping groups older than
/// [`PROTECTION_MAX_AGE_SECS`] (nothing would ever release them) unless they are held
/// (see [`ConflictJournal::hold`]): a held group stays for as long as its removal is
/// held. Absent or unreadable is empty (logged).
fn load_protected(file: &Path, now: i64) -> Protected {
    let Ok(raw) = std::fs::read(file) else {
        return Default::default();
    };
    match serde_json::from_slice::<Vec<PersistedGroup>>(&raw) {
        Ok(groups) => {
            let mut protected = Vec::new();
            let mut at = HashMap::new();
            let mut held = HashSet::new();
            for g in groups {
                if !g.held && now - g.since > PROTECTION_MAX_AGE_SECS {
                    warn!(group = %g.group, "conflict journal: dropping an expired protection (its operation never completed)");
                    continue;
                }
                info!(group = %g.group, nodes = g.ids.len(), held = g.held, "conflict journal: restored a held operation's protection");
                at.insert(g.group.clone(), g.since);
                if g.held {
                    held.insert(g.group.clone());
                }
                protected.push((g.group, g.ids.into_iter().collect()));
            }
            (protected, at, held)
        }
        Err(e) => {
            warn!(error = %e, file = %file.display(), "conflict journal: the protected set is unreadable — starting without it");
            Default::default()
        }
    }
}

/// Flush `file` all the way to the storage device. On macOS `fsync` (what
/// `sync_data` calls) only hands the data to the drive, whose cache can still lose it
/// on power failure; `F_FULLFSYNC` asks the drive to flush too. Falls back to a plain
/// `sync_data` ONLY where the filesystem does not support it (`ENOTSUP`/`ENOTTY`/
/// `EINVAL`); any other failure is an error, because the caller deletes the node
/// right after this returns.
fn flush_to_disk(file: &std::fs::File) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: `fd` is a valid open descriptor owned by `file` for the call.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) } == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if !fs_sync_unsupported(&err) {
            return Err(err);
        }
    }
    file.sync_data()
}

/// Does `err` (from `F_FULLFSYNC` or a directory sync) mean "this filesystem cannot do
/// that" rather than "the flush failed"?
#[cfg(unix)]
fn fs_sync_unsupported(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(e) if e == libc::ENOTSUP || e == libc::ENOTTY || e == libc::EINVAL
    )
}

/// A directory sync that failed only because the filesystem cannot do it is fine.
#[cfg(unix)]
fn tolerate_unsupported(result: std::io::Result<()>) -> std::io::Result<()> {
    match result {
        Err(e) if fs_sync_unsupported(&e) => Ok(()),
        other => other,
    }
}

/// Make a directory-entry change (a rename, a new file) durable. A failure is an
/// error: the entry may not survive power loss. Only "this filesystem cannot sync a
/// directory" (`EINVAL`/`ENOTSUP`/`ENOTTY`) is tolerated, and nothing is attempted off Unix
/// (a directory cannot be opened as a file there).
fn sync_dir(dir: Option<&Path>) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(d) = dir {
        tolerate_unsupported(std::fs::File::open(d).and_then(|f| f.sync_all()))?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// `carried` without the unsynced-note records (`notes`: position and save time) that
/// are older than [`MAX_CARRIED_NOTE_AGE_DAYS`] at `now`, and then without the oldest
/// of the rest beyond [`MAX_CARRIED_UNSYNCED_NOTES`]. Every other line is kept, in order.
///
/// The age bound trusts the clock only so far. A clock that jumped forward makes
/// every note look old, and one that moved back (`now` before the newest save time)
/// makes the ages meaningless; in both cases the notes are the only copy of text that
/// was deleted from the database, so the age bound is skipped when `now` precedes the
/// newest save time or when it alone would discard more than half of the notes. The
/// count bound still applies. A save time in the future counts as `now` when the
/// notes are ordered, so a note stamped ahead of the clock is not the last to go.
fn retain_bounded_notes(
    carried: Vec<String>,
    notes: &[(usize, DateTime<Utc>)],
    now: DateTime<Utc>,
) -> Vec<String> {
    let oldest = now - chrono::Duration::days(MAX_CARRIED_NOTE_AGE_DAYS);
    let clock_went_back = notes.iter().any(|(_, saved)| *saved > now);
    let expired = notes.iter().filter(|(_, saved)| *saved < oldest).count();
    let age_applies = !clock_went_back && expired * 2 <= notes.len();
    let mut live: Vec<(usize, DateTime<Utc>)> = notes
        .iter()
        .filter(|(_, saved)| !age_applies || *saved >= oldest)
        .map(|(pos, saved)| (*pos, (*saved).min(now)))
        .collect();
    live.sort_by_key(|(pos, saved)| (*saved, *pos));
    let excess = live.len().saturating_sub(MAX_CARRIED_UNSYNCED_NOTES);
    let kept: HashSet<usize> = live.iter().skip(excess).map(|(pos, _)| *pos).collect();
    let is_note: HashSet<usize> = notes.iter().map(|(pos, _)| *pos).collect();
    carried
        .into_iter()
        .enumerate()
        .filter(|(pos, _)| !is_note.contains(pos) || kept.contains(pos))
        .map(|(_, line)| line)
        .collect()
}

/// The append-only local journal. Cheap to share behind an `Arc`.
pub struct ConflictJournal {
    path: PathBuf,
    max_bytes: u64,
    /// Serialises rotate-then-append so two writers cannot interleave a rename with
    /// an append.
    io: Mutex<()>,
    notices: broadcast::Sender<ConflictNotice>,
    /// Duplicate suppression, open-operation protection and the rotation count.
    book: Mutex<Book>,
    dropped: AtomicU64,
}

/// A persisted protection older than this is dropped on load: the operation it
/// belonged to was abandoned (node gone, workspace left), and nothing releases it.
const PROTECTION_MAX_AGE_SECS: i64 = 30 * 24 * 3600;
/// Most node ids the open-operation protection holds. Past it the oldest group is
/// released: the journal stays bounded even if operations never complete.
const MAX_PROTECTED_IDS: usize = 10_000;
/// Most unsynced-note records (a removed person's notes) rotation carries forward.
/// Past it the oldest are discarded, so the journal cannot grow without bound. Set
/// high on purpose: these records are the only copy of a note, and the product is in
/// beta. The records of an open held operation are not counted and never evicted.
pub const MAX_CARRIED_UNSYNCED_NOTES: usize = 5_000;
/// Oldest unsynced-note record (by when it was saved) rotation still carries
/// forward, in days: the cloud's tombstone window. Whichever of this and [`MAX_CARRIED_UNSYNCED_NOTES`] is hit
/// first discards a record.
pub const MAX_CARRIED_NOTE_AGE_DAYS: i64 = 90;
/// Most nodes whose last record is remembered for duplicate suppression.
const MAX_REMEMBERED: usize = 4096;

#[derive(Default)]
struct Book {
    /// Number of rotations so far.
    epoch: u64,
    /// node id -> (fingerprint of its last record, the epoch it was written in).
    last: HashMap<String, (String, u64)>,
    /// Open held operations: group key -> node ids whose records must survive
    /// rotation. Insertion order is kept for eviction.
    protected: Vec<(String, HashSet<String>)>,
    /// When each group was first protected (unix seconds), persisted so a group that
    /// is never released expires instead of pinning records forever.
    protected_at: HashMap<String, i64>,
    /// Groups whose operation is HELD by something outside this device (a tombstone
    /// the tenant's access check refuses): exempt from the age limit and from eviction,
    /// because part of the subtree is already deleted and the journal holds its only
    /// copy. Only [`ConflictJournal::release`] (or an emptied group) lifts it.
    held_groups: HashSet<String>,
    /// Fingerprints of the [`UnsyncedNoteAtRemoval`] records on disk, read from the
    /// files on first use and kept current by every append. A retry of an unfinished
    /// wipe consults it so a note is never saved twice.
    unsynced_seen: Option<HashSet<String>>,
}

impl Book {
    fn is_protected(&self, node_id: &str) -> bool {
        self.protected.iter().any(|(_, ids)| ids.contains(node_id))
    }
}

/// What makes two records "the same loss": everything but the timestamps.
fn fingerprint(edit: &SupersededEdit) -> String {
    format!(
        "{}|{:?}|{:?}|{:?}|{:?}|{:?}",
        edit.cause.as_str(),
        edit.losing_content,
        edit.losing_properties,
        edit.winning_version,
        edit.losing_parent_id,
        edit.winning_parent_id
    )
}

impl ConflictJournal {
    /// Cap on the current generation before it rotates (see the module docs).
    pub const DEFAULT_MAX_BYTES: u64 = 8 * 1024 * 1024;

    /// The journal file for `user_id` under `state_root`.
    pub fn path_for(state_root: &Path, user_id: &str) -> PathBuf {
        state_root.join(format!("conflict-journal-{user_id}.jsonl"))
    }

    /// Open (lazily: the file is created on the first append) the journal for
    /// `user_id`. `state_root` is injected, never `$HOME`, exactly like the
    /// sync-state paths, so a test's scratch root is the only place it can write.
    pub fn for_user(
        state_root: &Path,
        user_id: &str,
        notices: broadcast::Sender<ConflictNotice>,
    ) -> Self {
        Self::at(
            Self::path_for(state_root, user_id),
            Self::DEFAULT_MAX_BYTES,
            notices,
        )
    }

    /// A journal at an explicit path with an explicit cap (tests use a tiny cap).
    pub fn at(path: PathBuf, max_bytes: u64, notices: broadcast::Sender<ConflictNotice>) -> Self {
        // A held operation's protection survives a daemon restart: its journaled
        // nodes may already be deleted, so the journal holds their only copy.
        let (protected, protected_at, held_groups) =
            load_protected(&Self::protected_file(&path), Utc::now().timestamp());
        let book = Book {
            protected,
            protected_at,
            held_groups,
            ..Book::default()
        };
        Self {
            path,
            max_bytes,
            io: Mutex::new(()),
            notices,
            book: Mutex::new(book),
            dropped: AtomicU64::new(0),
        }
    }

    /// Where the open-operation protection set is kept (`….jsonl.protected`).
    fn protected_file(path: &Path) -> PathBuf {
        let mut s = path.to_path_buf().into_os_string();
        s.push(".protected");
        PathBuf::from(s)
    }

    /// Write the protection set (atomic replace, flushed).
    fn persist_protected(&self, book: &Book) -> std::io::Result<()> {
        let file = Self::protected_file(&self.path);
        if book.protected.is_empty() {
            match std::fs::remove_file(&file) {
                Ok(()) => sync_dir(file.parent())?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            return Ok(());
        }
        let groups: Vec<PersistedGroup> = book
            .protected
            .iter()
            .map(|(g, ids)| PersistedGroup {
                group: g.clone(),
                since: book.protected_at.get(g).copied().unwrap_or(0),
                ids: ids.iter().cloned().collect(),
                held: book.held_groups.contains(g),
            })
            .collect();
        if let Some(parent) = file.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = file.with_extension("protected.tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(&groups).map_err(std::io::Error::other)?)?;
        flush_to_disk(&f)?;
        std::fs::rename(&tmp, &file)?;
        sync_dir(file.parent())?;
        Ok(())
    }

    /// How many records rotation has dropped since this journal was opened.
    pub fn dropped_on_rotation(&self) -> u64 {
        self.dropped.load(Ordering::SeqCst)
    }

    /// Keep the records of `node_ids` through rotation until [`Self::release`] of the
    /// same `group` (a held operation: some of these nodes are already deleted
    /// locally, so the journal holds their only copy). Protecting a group again ADDS
    /// to it: a retry enumerates only the nodes that are still there, so replacing
    /// the set would unprotect the ones the first attempt already deleted. Only
    /// `release` shrinks a group.
    ///
    /// Fails (`Err`) when the set cannot be made durable: the caller is about to
    /// delete the only copy of the journaled text, so it must not proceed unprotected.
    pub fn protect(
        &self,
        group: &str,
        node_ids: impl IntoIterator<Item = String>,
    ) -> std::io::Result<()> {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        let mut ids: HashSet<String> = node_ids.into_iter().collect();
        if let Some(pos) = b.protected.iter().position(|(g, _)| g == group) {
            ids.extend(b.protected.remove(pos).1);
        }
        b.protected.push((group.to_string(), ids));
        b.protected_at
            .entry(group.to_string())
            .or_insert_with(|| Utc::now().timestamp());
        // Past the cap the oldest group that is not held is released (never the group
        // just protected, which is last, and never a held one: its journaled text is
        // the only copy of what the held removal already deleted).
        while b.protected.iter().map(|(_, i)| i.len()).sum::<usize>() > MAX_PROTECTED_IDS {
            let last = b.protected.len() - 1;
            let Some(pos) = b.protected[..last]
                .iter()
                .position(|(g, _)| !b.held_groups.contains(g))
            else {
                break;
            };
            let (g, _) = b.protected.remove(pos);
            b.protected_at.remove(&g);
        }
        self.persist_protected(&b)
    }

    /// Mark `group` HELD: its operation is waiting on something outside this device (a
    /// tombstone the tenant's access check refuses, with part of the subtree already
    /// deleted and its text only in the journal). A held group is exempt from the age
    /// limit and from eviction, so it lasts as long as the removal is held, and its age is
    /// refreshed on every call (the caller calls it on every refusal, so each retry
    /// renews it). Only [`Self::release`], or emptying the group, lifts it. A group that
    /// is not protected is left alone. Fails (`Err`) when the flag cannot be made durable.
    pub fn hold(&self, group: &str) -> std::io::Result<()> {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        if !b.protected.iter().any(|(g, _)| g == group) {
            return Ok(());
        }
        b.held_groups.insert(group.to_string());
        b.protected_at
            .insert(group.to_string(), Utc::now().timestamp());
        self.persist_protected(&b)
    }

    /// The group that protects the journaled subtree of the held removal of `root_id`.
    pub fn tombstone_group(root_id: &str) -> String {
        format!("tombstone:{root_id}")
    }

    /// Release the held groups of the removals of these `root_ids` (a database's held
    /// removals went with its history, so nothing waits on their journaled text any more).
    /// The held groups of other removals, which the journal file shares across the user's
    /// databases, and the groups that are not held keep their bounds.
    pub fn release_held_removals(&self, root_ids: &[String]) {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        let held: HashSet<String> = root_ids
            .iter()
            .map(|id| Self::tombstone_group(id))
            .filter(|g| b.held_groups.contains(g))
            .collect();
        if held.is_empty() {
            return;
        }
        b.held_groups.retain(|g| !held.contains(g));
        b.protected.retain(|(g, _)| !held.contains(g));
        for g in &held {
            b.protected_at.remove(g);
        }
        if let Err(e) = self.persist_protected(&b) {
            warn!(error = %e, "conflict journal: could not persist the released held groups");
        }
    }

    /// Whether `group` is currently HELD (see [`Self::hold`]).
    pub fn is_held(&self, group: &str) -> bool {
        let b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        b.held_groups.contains(group)
    }

    /// The node ids currently protected under `group`.
    pub fn protected_in(&self, group: &str) -> HashSet<String> {
        let b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        b.protected
            .iter()
            .find(|(g, _)| g == group)
            .map(|(_, ids)| ids.clone())
            .unwrap_or_default()
    }

    /// Lift the protection of these `node_ids` only, leaving the rest of `group` held
    /// (the group goes away once it is empty). For records that are no longer the only
    /// copy of anything. A failure to persist leaves the larger set on disk, which only
    /// over-protects (it expires); the in-memory set is already smaller.
    pub fn unprotect(&self, group: &str, node_ids: impl IntoIterator<Item = String>) {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        let Some(pos) = b.protected.iter().position(|(g, _)| g == group) else {
            return;
        };
        for id in node_ids {
            b.protected[pos].1.remove(&id);
        }
        if b.protected[pos].1.is_empty() {
            b.protected.remove(pos);
            b.protected_at.remove(group);
            b.held_groups.remove(group);
        }
        if let Err(e) = self.persist_protected(&b) {
            warn!(error = %e, "conflict journal: could not persist the narrowed protection set");
        }
    }

    /// The operation completed: its records may rotate out like any other.
    pub fn release(&self, group: &str) {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        let before = b.protected.len();
        b.protected.retain(|(g, _)| g != group);
        b.protected_at.remove(group);
        b.held_groups.remove(group);
        if b.protected.len() != before {
            if let Err(e) = self.persist_protected(&b) {
                // A stale larger set on disk only over-protects (it expires); the
                // operation itself has completed.
                warn!(error = %e, "conflict journal: could not persist the released protection set");
            }
        }
    }

    /// The path of the older generation (`….jsonl.1`).
    pub fn rotated_path(&self) -> PathBuf {
        let mut s = self.path.clone().into_os_string();
        s.push(".1");
        PathBuf::from(s)
    }

    /// Subscribe to conflict notices.
    pub fn subscribe(&self) -> broadcast::Receiver<ConflictNotice> {
        self.notices.subscribe()
    }

    /// Append `edit` and notify. Best-effort by design: a journal failure must never
    /// break sync, so errors are logged and returned for the caller to ignore or test.
    pub fn record(&self, edit: &SupersededEdit) -> std::io::Result<()> {
        let appended = self.append(edit);
        match &appended {
            Ok(true) => info!(
                node_id = %edit.node_id,
                cause = edit.cause.as_str(),
                "conflict journal: recorded superseded edit"
            ),
            Ok(false) => debug!(
                node_id = %edit.node_id,
                cause = edit.cause.as_str(),
                "conflict journal: identical to this node's previous record, still on disk — not repeated"
            ),
            Err(e) => warn!(
                node_id = %edit.node_id,
                cause = edit.cause.as_str(),
                error = %e,
                "conflict journal: append failed (sync unaffected)"
            ),
        }
        // Only a record that was newly written is announced. No receivers is normal
        // (no app attached); ignore the send error.
        if matches!(appended, Ok(true)) {
            let _ = self.notices.send(ConflictNotice {
                node_id: edit.node_id.clone(),
                cause: edit.cause,
                detected_at: edit.detected_at,
            });
        }
        appended.map(|_| ())
    }

    /// `Ok(true)` when a line was written, `Ok(false)` for a skipped exact repeat.
    fn append(&self, edit: &SupersededEdit) -> std::io::Result<bool> {
        let line = serde_json::to_string(&JournalRecord::SupersededEdit(edit.clone()))
            .map_err(std::io::Error::other)?;
        let _guard = self.io.lock().unwrap_or_else(|p| p.into_inner());
        let print = fingerprint(edit);
        {
            // Skip an exact repeat of this node's previous record while that record
            // is still on disk (written in this or the previous generation).
            let b = self.book.lock().unwrap_or_else(|p| p.into_inner());
            if let Some((last, epoch)) = b.last.get(&edit.node_id) {
                if *last == print && b.epoch < epoch + 2 {
                    return Ok(false);
                }
            }
        }
        self.write_line_locked(&line)?;
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        if b.last.len() >= MAX_REMEMBERED {
            b.last.clear();
        }
        let epoch = b.epoch;
        b.last.insert(edit.node_id.clone(), (print, epoch));
        Ok(true)
    }

    /// Open the current file for appending. A crash can leave a torn last line with no
    /// newline; a record appended to it would fuse with the torn text and neither would
    /// parse, so the torn line is ended first (it stays unreadable on its own, as
    /// before, and the new record is a line of its own).
    fn open_for_append(&self) -> std::io::Result<std::fs::File> {
        use std::io::{Read, Seek, SeekFrom};
        let mut tail = [0u8; 1];
        let torn = match std::fs::File::open(&self.path) {
            Ok(mut f) => {
                let len = f.metadata()?.len();
                len > 0 && {
                    f.seek(SeekFrom::Start(len - 1))?;
                    f.read_exact(&mut tail)?;
                    tail[0] != b'\n'
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e),
        };
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        if torn {
            file.write_all(b"\n")?;
        }
        Ok(file)
    }

    /// Rotate if due, then append `line` whole and make it durable. The caller holds
    /// `self.io`.
    fn write_line_locked(&self, line: &str) -> std::io::Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if std::fs::metadata(&self.path).is_ok_and(|m| m.len() >= self.max_bytes) {
            // The generation about to be replaced: say what goes, keep what an open
            // operation still needs.
            let mut total = 0usize;
            let mut carried: Vec<String> = Vec::new();
            // Position in `carried` and save time of each unsynced-note record.
            let mut notes: Vec<(usize, DateTime<Utc>)> = Vec::new();
            // An unreadable old generation stops the rotation: replacing it would destroy
            // records that are the only copy.
            let old = match read_text(&self.rotated_path()) {
                Ok(old) => Some(old),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => return Err(e),
            };
            if let Some(old) = old {
                let b = self.book.lock().unwrap_or_else(|p| p.into_inner());
                for l in old.lines().filter(|l| !l.trim().is_empty()) {
                    total += 1;
                    match serde_json::from_str::<JournalLine>(l) {
                        Ok(JournalRecord::SupersededEdit(e)) if b.is_protected(&e.node_id) => {
                            carried.push(l.to_string())
                        }
                        // A removed person's unsynced note was deleted from the
                        // database right after it was written here: this is its only
                        // copy, so rotation never drops it.
                        // Bounded by age and by count (see below), never by protection.
                        Ok(JournalRecord::UnsyncedNoteAtRemoval(n)) => {
                            notes.push((carried.len(), n.saved_at));
                            carried.push(l.to_string());
                        }
                        _ => {}
                    }
                }
            }
            carried = retain_bounded_notes(carried, &notes, Utc::now());
            // Carried records are made durable in the CURRENT file first; the rename
            // below then moves them into `.1` together with it. Only after that is
            // the old `.1` replaced, so a failed write here leaves it intact.
            if !carried.is_empty() {
                // A record already in the current file (an earlier rotation carried it
                // and its rename then failed) is not written a second time.
                let present: std::collections::HashSet<String> = read_text(&self.path)
                    .map(|t| t.lines().map(str::to_owned).collect())
                    .unwrap_or_default();
                let mut f = self.open_for_append()?;
                for l in carried.iter().filter(|l| !present.contains(l.as_str())) {
                    f.write_all(format!("{l}\n").as_bytes())?;
                }
                flush_to_disk(&f)?;
            }
            let dropped = total - carried.len();
            if dropped > 0 {
                self.dropped.fetch_add(dropped as u64, Ordering::SeqCst);
                warn!(
                    dropped,
                    kept = carried.len(),
                    "conflict journal: rotation is discarding the oldest generation — these superseded edits are no longer recoverable"
                );
            }
            std::fs::rename(&self.path, self.rotated_path())?;
            self.book.lock().unwrap_or_else(|p| p.into_inner()).epoch += 1;
            // Make the rename itself durable.
            sync_dir(self.path.parent())?;
        }
        let created = !self.path.exists();
        let mut file = self.open_for_append()?;
        // One write per record so a crash cannot leave half a line followed by a
        // good one.
        file.write_all(format!("{line}\n").as_bytes())?;
        // Durable before anything is destroyed: the caller deletes or overwrites the
        // local node right after this returns, and the journal line must not still
        // be in the page cache when power fails.
        flush_to_disk(&file)?;
        if created {
            // A new file's directory entry is its own write: without this a power
            // loss can lose the whole file though its data was flushed.
            sync_dir(self.path.parent())?;
        }
        Ok(())
    }

    /// Save a removed person's unsynced note (ADR-096 §7) and notify. Called BEFORE
    /// the removal wipe deletes the note: `Ok` means the line is flushed to disk, so
    /// the caller may delete; any `Err` means the note must be kept. `Ok(false)` is a
    /// note whose identical record is already on disk (a retry of an unfinished
    /// wipe), which counts as saved and is not announced again.
    pub fn record_unsynced_note(&self, note: &UnsyncedNoteAtRemoval) -> std::io::Result<bool> {
        let line = serde_json::to_string(&JournalRecord::UnsyncedNoteAtRemoval(note.clone()))
            .map_err(std::io::Error::other)?;
        let print = note.fingerprint();
        let written = {
            let _guard = self.io.lock().unwrap_or_else(|p| p.into_inner());
            let known = self.unsynced_fingerprints_locked();
            if known.contains(&print) {
                false
            } else {
                self.write_line_locked(&line)?;
                let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
                b.unsynced_seen
                    .get_or_insert_with(HashSet::new)
                    .insert(print);
                true
            }
        };
        if written {
            info!(node_id = %note.node_id, "conflict journal: saved a note that was not synced when its writer was removed");
            let _ = self.notices.send(ConflictNotice {
                node_id: note.node_id.clone(),
                cause: ConflictCause::UnsyncedAtRemoval,
                detected_at: note.saved_at,
            });
        }
        Ok(written)
    }

    /// The fingerprints of the unsynced-note records on disk (read once, then kept
    /// current). The caller holds `self.io`.
    fn unsynced_fingerprints_locked(&self) -> HashSet<String> {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        // A journal file that was removed under a running daemon makes the cache stale.
        if !self.path.exists() && !self.rotated_path().exists() {
            b.unsynced_seen = None;
        }
        if b.unsynced_seen.is_none() {
            let mut seen = HashSet::new();
            for path in [self.rotated_path(), self.path.clone()] {
                let Ok(text) = read_text(&path) else {
                    continue;
                };
                for l in text.lines().filter(|l| !l.trim().is_empty()) {
                    if let Ok(JournalRecord::UnsyncedNoteAtRemoval(n)) = serde_json::from_str(l) {
                        seen.insert(n.fingerprint());
                    }
                }
            }
            b.unsynced_seen = Some(seen);
        }
        b.unsynced_seen.clone().unwrap_or_default()
    }

    /// Every unsynced-note record still on disk, oldest first.
    pub fn read_unsynced_notes(&self) -> Vec<UnsyncedNoteAtRemoval> {
        self.read_records()
            .into_iter()
            .filter_map(|r| match r {
                JournalRecord::UnsyncedNoteAtRemoval(n) => Some(n),
                _ => None,
            })
            .collect()
    }

    /// Remove the record(s) whose [`SavedCopy::entry_id`] is `entry_id` from both
    /// generations. The person's own deletion of a Saved copy: the only way, besides
    /// rotation, a record leaves the journal. Lines that do not parse (a torn tail, a
    /// kind a newer build wrote) are kept.
    ///
    /// A record of an open held operation (see [`Self::protect`]) is refused
    /// ([`EntryRemoval::StillNeeded`]): the operation has already deleted some of its
    /// nodes, so the line is the only copy of their text until it completes.
    ///
    /// Each file is rewritten whole (flushed, then renamed over the old one), so a crash
    /// leaves either the old file or the new, and the text is gone from the file. Holds
    /// the journal's write lock, so an append cannot land in the middle of the rewrite.
    pub fn delete_entry(&self, entry_id: &str) -> std::io::Result<EntryRemoval> {
        let _guard = self.io.lock().unwrap_or_else(|p| p.into_inner());
        let matches = |line: &str| {
            serde_json::from_str::<JournalLine>(line)
                .ok()
                .filter(|r| entry_id_of(r) == entry_id)
        };
        {
            let b = self.book.lock().unwrap_or_else(|p| p.into_inner());
            for file in [self.rotated_path(), self.path.clone()] {
                let Ok(text) = read_text(&file) else {
                    continue;
                };
                let held = text.lines().filter_map(matches).any(|r| match r {
                    JournalRecord::SupersededEdit(e) => b.is_protected(&e.node_id),
                    _ => false,
                });
                if held {
                    return Ok(EntryRemoval::StillNeeded);
                }
            }
        }
        let mut removed = 0;
        for file in [self.rotated_path(), self.path.clone()] {
            removed += rewrite_without(&file, |line| matches(line).is_some())?;
        }
        self.forget_remembered_locked();
        Ok(EntryRemoval::Removed(removed))
    }

    /// Remove every record of both generations; returns how many were removed. Kept:
    /// lines that do not parse, and the records of an open held operation (see
    /// [`Self::delete_entry`]); they can be cleared once the operation completes.
    pub fn clear_all(&self) -> std::io::Result<usize> {
        let _guard = self.io.lock().unwrap_or_else(|p| p.into_inner());
        let mut removed = 0;
        {
            let b = self.book.lock().unwrap_or_else(|p| p.into_inner());
            for file in [self.rotated_path(), self.path.clone()] {
                removed += rewrite_without(&file, |line| {
                    match serde_json::from_str::<JournalLine>(line) {
                        Ok(JournalRecord::SupersededEdit(e)) => !b.is_protected(&e.node_id),
                        Ok(_) => true,
                        Err(_) => false,
                    }
                })?;
            }
        }
        self.forget_remembered_locked();
        Ok(removed)
    }

    /// What the duplicate suppression and the unsynced-note book remember describes
    /// records that may be gone: a record deleted by the person can be written again.
    fn forget_remembered_locked(&self) {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        b.last.clear();
        b.unsynced_seen = None;
    }

    /// The path of the current generation.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Every record still on disk, oldest first (older generation, then current).
    /// Lines that do not parse (a torn tail, a future kind) are skipped.
    pub fn read_all(&self) -> Vec<SupersededEdit> {
        self.read_records()
            .into_iter()
            .filter_map(|r| match r {
                JournalRecord::SupersededEdit(e) => Some(e),
                _ => None,
            })
            .collect()
    }

    /// Every record of every kind still on disk, oldest first.
    pub fn read_records(&self) -> Vec<JournalRecord> {
        let _guard = self.io.lock().unwrap_or_else(|p| p.into_inner());
        read_records_at(&self.path)
    }
}

/// A journal file as text. A torn tail can end inside a multi-byte character, and the
/// next append puts a newline after it, so invalid bytes can sit mid-file; they are
/// replaced rather than failing the whole read, which keeps the damage to its own line
/// (that line then fails to parse and is skipped like any unreadable one).
fn read_text(path: &Path) -> std::io::Result<String> {
    Ok(String::from_utf8_lossy(&std::fs::read(path)?).into_owned())
}

/// Every record in the journal at `path` and its older generation (`….jsonl.1`), oldest
/// first. A missing file is empty; a line that does not parse is skipped (logged) and the
/// rest are kept.
fn read_records_at(path: &Path) -> Vec<JournalRecord> {
    let mut rotated = path.to_path_buf().into_os_string();
    rotated.push(".1");
    let mut out = Vec::new();
    for file in [PathBuf::from(rotated), path.to_path_buf()] {
        let Ok(text) = read_text(&file) else {
            continue;
        };
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            match serde_json::from_str::<JournalLine>(line) {
                Ok(r) => out.push(r),
                Err(e) => {
                    warn!(error = %e, file = %file.display(), "conflict journal: skipping unreadable line")
                }
            }
        }
    }
    out
}

/// The outcome of [`ConflictJournal::delete_entry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryRemoval {
    /// This many records were removed (0: it was already gone).
    Removed(usize),
    /// The record belongs to an unfinished delete and is still the only copy of its text.
    StillNeeded,
}

/// Rewrite the journal file `file` without the lines `drop_line` selects; returns how
/// many were dropped. A missing file or nothing to drop changes nothing; a file left
/// with no lines is removed. Flushed, then renamed over the old file.
fn rewrite_without(file: &Path, drop_line: impl Fn(&str) -> bool) -> std::io::Result<usize> {
    let text = match read_text(file) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let mut kept = String::with_capacity(text.len());
    let mut dropped = 0;
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        if drop_line(line) {
            dropped += 1;
        } else {
            kept.push_str(line);
            kept.push('\n');
        }
    }
    if dropped == 0 {
        return Ok(0);
    }
    if kept.is_empty() {
        std::fs::remove_file(file)?;
    } else {
        let tmp = file.with_extension("rewrite.tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(kept.as_bytes())?;
        flush_to_disk(&f)?;
        std::fs::rename(&tmp, file)?;
    }
    sync_dir(file.parent())?;
    Ok(dropped)
}

/// Records a list returns when the caller names no limit.
pub const SAVED_COPIES_DEFAULT_LIMIT: usize = 100;
/// Most records a list ever returns.
pub const SAVED_COPIES_MAX_LIMIT: usize = 500;
/// Most bytes of one record's text a list carries; a longer text is cut at a character
/// boundary and flagged (the file still holds all of it).
pub const SAVED_COPY_MAX_TEXT_BYTES: usize = 64 * 1024;
/// Most bytes of a pushed text kept for a possible Saved copy (1 MiB: far above an
/// ordinary note, still bounded, as the text is stored a second time on this device).
/// A longer text is cut at a character boundary and ends with [`PUSHED_TEXT_CUT_MARKER`].
/// The list still shows the first [`SAVED_COPY_MAX_TEXT_BYTES`] of a long copy and says
/// the whole of it is in the journal file.
pub const PUSHED_TEXT_MAX_BYTES: usize = 1024 * 1024;
/// The end of a pushed text that was cut at [`PUSHED_TEXT_MAX_BYTES`].
pub const PUSHED_TEXT_CUT_MARKER: &str =
    "\n\n[This text was cut: it was longer than Sync keeps of a pushed edit (1 MiB).]";
/// Most bytes of text a whole list carries, so one reply stays below a gRPC message limit.
/// Records past it are left out of the list (`total` still counts them).
pub const SAVED_COPIES_MAX_TOTAL_TEXT_BYTES: usize = 2 * 1024 * 1024;
/// Longest title, in characters.
const SAVED_COPY_TITLE_CHARS: usize = 80;

/// The `kind` of a [`SupersededEdit`] in a [`SavedCopy`].
pub const KIND_SUPERSEDED_EDIT: &str = "superseded_edit";
/// The `kind` of an [`UnsyncedNoteAtRemoval`] in a [`SavedCopy`].
pub const KIND_UNSYNCED_NOTE_AT_REMOVAL: &str = "unsynced_note_at_removal";

/// One journal record as a list shows it: what the person needs to recognise the text and
/// take it back, none of the version bookkeeping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedCopy {
    /// Names this record for [`ConflictJournal::delete_entry`]: a digest of the record as
    /// stored, so it is the same on every read until the record is removed.
    pub entry_id: String,
    /// [`KIND_SUPERSEDED_EDIT`] or [`KIND_UNSYNCED_NOTE_AT_REMOVAL`].
    pub kind: &'static str,
    /// When the copy was saved (the detection time of a superseded edit).
    pub when: DateTime<Utc>,
    pub node_id: String,
    /// The first non-empty line of the text, cut to a short length; empty when there is no text.
    pub title: String,
    /// The saved text; empty when the record holds none (a refused delete).
    pub text: String,
    /// The text was cut at [`SAVED_COPY_MAX_TEXT_BYTES`].
    pub text_truncated: bool,
    /// `occ`, `delete_wins`, `rls`, `unsynced_at_removal` or `pushed_edit_lost`.
    pub cause: &'static str,
    /// `never_synced` or `edited_since_last_sync` for an unsynced note; empty otherwise.
    pub reason: &'static str,
    /// The workspace the person was removed from; empty when not recorded.
    pub workspace: String,
}

/// The newest records of a journal and how many it holds in all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedCopyList {
    pub copies: Vec<SavedCopy>,
    /// Records on disk, including any the list left out.
    pub total: usize,
}

fn title_of(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    let mut chars = line.chars();
    let head: String = chars.by_ref().take(SAVED_COPY_TITLE_CHARS).collect();
    if chars.next().is_some() {
        format!("{head}...")
    } else {
        head
    }
}

fn cut_text(text: &str) -> (String, bool) {
    if text.len() <= SAVED_COPY_MAX_TEXT_BYTES {
        return (text.to_string(), false);
    }
    let mut end = SAVED_COPY_MAX_TEXT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (text[..end].to_string(), true)
}

/// The id of `record` in a saved-copies list (see [`SavedCopy::entry_id`]).
fn entry_id_of(record: &JournalRecord) -> String {
    use sha2::{Digest, Sha256};
    let line = serde_json::to_string(record).unwrap_or_default();
    Sha256::digest(line.as_bytes())
        .iter()
        .take(12)
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn saved_copy(record: JournalRecord) -> SavedCopy {
    let entry_id = entry_id_of(&record);
    match record {
        JournalRecord::SupersededEdit(e) => {
            let (text, text_truncated) = cut_text(e.losing_content.as_deref().unwrap_or(""));
            SavedCopy {
                entry_id,
                kind: KIND_SUPERSEDED_EDIT,
                when: e.detected_at,
                node_id: e.node_id,
                title: title_of(&text),
                text,
                text_truncated,
                cause: e.cause.as_str(),
                reason: "",
                workspace: String::new(),
            }
        }
        JournalRecord::UnsyncedNoteAtRemoval(n) => {
            let (text, text_truncated) = cut_text(&n.content);
            SavedCopy {
                entry_id,
                kind: KIND_UNSYNCED_NOTE_AT_REMOVAL,
                when: n.saved_at,
                node_id: n.node_id,
                title: title_of(&text),
                text,
                text_truncated,
                cause: ConflictCause::UnsyncedAtRemoval.as_str(),
                reason: match n.reason {
                    UnsyncedReason::NeverSynced => "never_synced",
                    UnsyncedReason::EditedSinceLastSync => "edited_since_last_sync",
                },
                workspace: n.workspace.unwrap_or_default(),
            }
        }
    }
}

/// The newest records (every kind) of `user_id`'s journal under `state_root`, newest first.
///
/// It reads the files directly, with no journal instance and no session: the journal must
/// stay readable after a removal wipe and a sign-out, which is when a person needs it. A
/// missing file is an empty list and an unreadable line is skipped. `limit` of 0 means
/// [`SAVED_COPIES_DEFAULT_LIMIT`]; it is capped at [`SAVED_COPIES_MAX_LIMIT`], and the text
/// of the whole list at [`SAVED_COPIES_MAX_TOTAL_TEXT_BYTES`] (at least one record is
/// always returned when there is one).
///
/// The files are read without the journal's write lock: a rotation landing between the two
/// reads can hide one generation from this call, and the next read shows it again. Accepted.
pub fn list_saved_copies(state_root: &Path, user_id: &str, limit: usize) -> SavedCopyList {
    let all = read_all_saved_copies(state_root, user_id);
    SavedCopyList {
        total: all.total,
        copies: window_saved_copies(all.copies, limit),
    }
}

/// Every record (every kind) of `user_id`'s journal, newest first, with no limit and no
/// byte budget: for a caller that filters the records itself before
/// [`window_saved_copies`] applies the caps, so what it leaves out does not use up the
/// window. [`SavedCopyList::total`] is the record count on disk.
pub fn read_all_saved_copies(state_root: &Path, user_id: &str) -> SavedCopyList {
    let records = read_records_at(&ConflictJournal::path_for(state_root, user_id));
    let total = records.len();
    // Reversed first so that records with the same time list the later-written one first.
    let mut copies: Vec<SavedCopy> = records.into_iter().rev().map(saved_copy).collect();
    copies.sort_by_key(|c| std::cmp::Reverse(c.when));
    SavedCopyList { copies, total }
}

/// The first records of an already ordered `copies` that fit the list caps: `limit`
/// (0 means [`SAVED_COPIES_DEFAULT_LIMIT`], capped at [`SAVED_COPIES_MAX_LIMIT`]) and
/// [`SAVED_COPIES_MAX_TOTAL_TEXT_BYTES`] of text (at least one record is always returned
/// when there is one).
pub fn window_saved_copies(copies: Vec<SavedCopy>, limit: usize) -> Vec<SavedCopy> {
    let limit = match limit {
        0 => SAVED_COPIES_DEFAULT_LIMIT,
        n => n.min(SAVED_COPIES_MAX_LIMIT),
    };
    let mut out = Vec::new();
    let mut bytes = 0usize;
    for copy in copies.into_iter().take(limit) {
        if !out.is_empty() && bytes + copy.text.len() > SAVED_COPIES_MAX_TOTAL_TEXT_BYTES {
            break;
        }
        bytes += copy.text.len();
        out.push(copy);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(id: &str, cause: ConflictCause) -> SupersededEdit {
        SupersededEdit::new(id, cause)
            .losing(
                Some(format!("content of {id}")),
                Some(serde_json::json!({"k": 1})),
                DateTime::from_timestamp(1_000, 0),
            )
            .winning(Some(7), DateTime::from_timestamp(2_000, 0))
            .base(Some(5))
    }

    fn journal(dir: &tempfile::TempDir, max_bytes: u64) -> ConflictJournal {
        ConflictJournal::at(dir.path().join("j.jsonl"), max_bytes, notice_channel())
    }

    #[test]
    fn append_then_read_round_trips_every_field() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        let e = edit("n1", ConflictCause::Occ);
        j.record(&e).unwrap();
        assert_eq!(j.read_all(), vec![e]);
    }

    #[test]
    fn records_survive_reopening_the_journal() {
        // "Journal survives restart": a second instance on the same path (a new
        // daemon process) sees what the first wrote, and appends after it.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let first = ConflictJournal::for_user(root, "alice", notice_channel());
        first.record(&edit("n1", ConflictCause::Rls)).unwrap();
        drop(first);
        let second = ConflictJournal::for_user(root, "alice", notice_channel());
        second
            .record(&edit("n2", ConflictCause::DeleteWins))
            .unwrap();
        let ids: Vec<_> = second.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(ids, vec!["n1", "n2"]);
        // A different user's journal is a different file.
        assert!(ConflictJournal::for_user(root, "bob", notice_channel())
            .read_all()
            .is_empty());
    }

    #[test]
    fn each_line_is_one_tagged_json_object() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.record(&edit("n1", ConflictCause::DeleteWins)).unwrap();
        j.record(&edit("n2", ConflictCause::Rls)).unwrap();
        let text = std::fs::read_to_string(dir.path().join("j.jsonl")).unwrap();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        let v: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(v["kind"], "superseded_edit");
        assert_eq!(v["cause"], "delete_wins");
    }

    #[test]
    fn rotation_keeps_two_generations_and_drops_the_oldest() {
        let dir = tempfile::tempdir().unwrap();
        // Cap of 1 byte: every append after the first finds the file at/over cap.
        let j = journal(&dir, 1);
        for id in ["a", "b", "c"] {
            j.record(&edit(id, ConflictCause::Occ)).unwrap();
        }
        // a was rotated to .1 by b's append, then DROPPED when c's append rotated b.
        let ids: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(ids, vec!["b", "c"]);
        assert!(j.rotated_path().exists());
    }

    #[test]
    fn under_the_cap_nothing_rotates() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        for id in ["a", "b", "c"] {
            j.record(&edit(id, ConflictCause::Occ)).unwrap();
        }
        assert!(!j.rotated_path().exists());
        assert_eq!(j.read_all().len(), 3);
    }

    #[test]
    fn unreadable_lines_are_skipped_not_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.record(&edit("n1", ConflictCause::Occ)).unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join("j.jsonl"))
            .unwrap();
        writeln!(f, "{{\"kind\":\"superseded_edit\",\"node_id\":").unwrap(); // torn
        j.record(&edit("n2", ConflictCause::Occ)).unwrap();
        let ids: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(ids, vec!["n1", "n2"]);
    }

    #[tokio::test]
    async fn recording_emits_a_notice_with_node_cause_and_time() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        let mut rx = j.subscribe();
        let e = edit("n1", ConflictCause::Rls);
        j.record(&e).unwrap();
        let notice = rx.try_recv().expect("a notice per recorded edit");
        assert_eq!(
            notice,
            ConflictNotice {
                node_id: "n1".into(),
                cause: ConflictCause::Rls,
                detected_at: e.detected_at,
            }
        );
        assert!(rx.try_recv().is_err(), "exactly one notice per record");
    }

    #[tokio::test]
    async fn a_failed_append_does_not_notify() {
        // The journal path is a directory, so the append fails.
        let dir = tempfile::tempdir().unwrap();
        let blocked = dir.path().join("j.jsonl");
        std::fs::create_dir(&blocked).unwrap();
        let j = ConflictJournal::at(
            blocked,
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        );
        let mut rx = j.subscribe();
        assert!(j.record(&edit("n1", ConflictCause::Occ)).is_err());
        assert!(
            rx.try_recv().is_err(),
            "no notice for a record that was not written"
        );
    }

    /// The first append creates the file; later ones must not need the directory
    /// sync again. (The sync itself is not observable; this pins that the
    /// creation path runs and the records survive.)
    #[test]
    fn the_first_append_creates_the_file_and_later_ones_extend_it() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        assert!(!dir.path().join("j.jsonl").exists());
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        assert!(dir.path().join("j.jsonl").exists());
        j.record(&edit("b", ConflictCause::Occ)).unwrap();
        assert_eq!(j.read_all().len(), 2);
    }

    /// The full-flush helper works on an ordinary file (on macOS it issues
    /// `F_FULLFSYNC`, falling back to `sync_data` where unsupported).
    #[test]
    fn flush_to_disk_succeeds_on_an_ordinary_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut f = std::fs::File::create(dir.path().join("x")).unwrap();
        f.write_all(b"data").unwrap();
        flush_to_disk(&f).unwrap();
    }

    #[test]
    fn rotation_counts_the_records_it_discards() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        j.record(&edit("b", ConflictCause::Occ)).unwrap();
        assert_eq!(j.dropped_on_rotation(), 0, "nothing was in .1 yet");
        j.record(&edit("c", ConflictCause::Occ)).unwrap();
        assert_eq!(j.dropped_on_rotation(), 1, "a went with the old generation");
        j.record(&edit("d", ConflictCause::Occ)).unwrap();
        assert_eq!(j.dropped_on_rotation(), 2);
    }

    #[test]
    fn rotation_with_an_unreadable_old_generation_reports_the_error_and_leaves_it_alone() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        j.record(&edit("b", ConflictCause::Occ)).unwrap();
        // The old generation cannot be read (a directory, not a file): the error is not
        // NotFound, so the rotation stops instead of replacing it.
        let old = j.rotated_path();
        std::fs::remove_file(&old).unwrap();
        std::fs::create_dir(&old).unwrap();
        let before = std::fs::read_to_string(j.path()).unwrap();
        let err = j.record(&edit("c", ConflictCause::Occ)).unwrap_err();
        assert_ne!(err.kind(), std::io::ErrorKind::NotFound);
        assert!(old.is_dir(), "the old generation was not replaced");
        assert_eq!(
            std::fs::read_to_string(j.path()).unwrap(),
            before,
            "the live file was not rotated or appended to"
        );
    }

    #[tokio::test]
    async fn an_identical_repeat_for_the_same_node_is_not_appended_or_announced() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        let mut rx = j.subscribe();
        j.record(&edit("n1", ConflictCause::Occ)).unwrap();
        // Same loss, later detection time: still a repeat.
        let mut again = edit("n1", ConflictCause::Occ);
        again.detected_at += chrono::Duration::seconds(5);
        j.record(&again).unwrap();
        assert_eq!(j.read_all().len(), 1);
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err(), "a skipped repeat is not announced");
    }

    #[test]
    fn a_different_loss_or_an_alternating_one_is_still_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        let a = edit("n1", ConflictCause::Occ);
        let mut b = edit("n1", ConflictCause::Occ);
        b.losing_content = Some("other text".into());
        let mut c = edit("n1", ConflictCause::Occ);
        c.winning_version = Some(8);
        let d = edit("n1", ConflictCause::Rls);
        for e in [&a, &b, &a, &c, &d] {
            j.record(e).unwrap();
        }
        assert_eq!(
            j.read_all().len(),
            5,
            "A,B,A is not a repeat of the last record"
        );
    }

    /// Once the earlier identical record has rotated out of both generations, the
    /// repeat is written again (it must not be skipped on the strength of a record
    /// that no longer exists).
    #[test]
    fn a_repeat_is_recorded_again_once_the_earlier_one_has_rotated_out() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record(&edit("n1", ConflictCause::Occ)).unwrap();
        j.record(&edit("x1", ConflictCause::Occ)).unwrap(); // rotation 1: n1 in .1
                                                            // n1 is still on disk (in .1): a repeat is skipped.
        j.record(&edit("n1", ConflictCause::Occ)).unwrap();
        let n = |j: &ConflictJournal| {
            j.read_all()
                .into_iter()
                .filter(|e| e.node_id == "n1")
                .count()
        };
        assert_eq!(n(&j), 1);
        j.record(&edit("x2", ConflictCause::Occ)).unwrap(); // rotation 2: n1 gone
        assert_eq!(n(&j), 0);
        j.record(&edit("n1", ConflictCause::Occ)).unwrap();
        assert_eq!(
            n(&j),
            1,
            "written again, not skipped for a record that is gone"
        );
    }

    /// Protected nodes' records are carried through rotation; released ones are not.
    #[test]
    fn protected_records_survive_rotation_until_released() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record(&edit("held", ConflictCause::Rls)).unwrap();
        j.protect("op", ["held".to_string()]).unwrap();
        for i in 0..5 {
            j.record(&edit(&format!("other{i}"), ConflictCause::Occ))
                .unwrap();
        }
        let ids: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert!(ids.contains(&"held".to_string()), "{ids:?}");
        j.release("op");
        for i in 5..10 {
            j.record(&edit(&format!("other{i}"), ConflictCause::Occ))
                .unwrap();
        }
        let ids: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert!(!ids.contains(&"held".to_string()), "released: {ids:?}");
    }

    /// The protection set is bounded: past the cap the oldest group is released.
    #[test]
    fn protection_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.protect("old", (0..MAX_PROTECTED_IDS).map(|i| format!("o{i}")))
            .unwrap();
        j.protect("new", (0..10).map(|i| format!("n{i}"))).unwrap();
        let b = j.book.lock().unwrap();
        assert!(!b.is_protected("o0"), "the oldest group was released");
        assert!(b.is_protected("n0"));
    }

    /// Protecting a group again ADDS to it: a retry only knows the nodes still
    /// there, and must not unprotect the ones the first attempt already deleted.
    #[test]
    fn protecting_a_group_again_keeps_the_earlier_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record(&edit("deleted-by-attempt-1", ConflictCause::Rls))
            .unwrap();
        j.protect("op", ["deleted-by-attempt-1".to_string()])
            .unwrap();
        j.protect("op", ["still-there".to_string()]).unwrap();
        for i in 0..5 {
            j.record(&edit(&format!("other{i}"), ConflictCause::Occ))
                .unwrap();
        }
        let ids: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert!(ids.contains(&"deleted-by-attempt-1".to_string()), "{ids:?}");
    }

    /// Unprotecting lifts only the named nodes; the rest of the group stays held, and
    /// the group goes away with its last node.
    #[test]
    fn unprotect_narrows_a_group_and_drops_it_when_empty() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.protect("op", ["a".to_string(), "b".to_string()]).unwrap();
        j.unprotect("op", ["a".to_string(), "never-there".to_string()]);
        assert_eq!(
            j.protected_in("op"),
            ["b".to_string()].into_iter().collect::<HashSet<_>>()
        );
        j.unprotect("op", ["b".to_string()]);
        assert!(j.protected_in("op").is_empty());
        assert!(!ConflictJournal::protected_file(&dir.path().join("j.jsonl")).exists());
        j.unprotect("op", ["b".to_string()]); // an absent group is a no-op
    }

    /// A carry that cannot be written must leave the old generation untouched (the
    /// protected records are the only copy): the append fails instead.
    #[cfg(unix)]
    #[test]
    fn a_failed_carry_keeps_the_old_generation() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record(&edit("held", ConflictCause::Rls)).unwrap();
        j.record(&edit("x", ConflictCause::Occ)).unwrap(); // held now in .1
        j.protect("op", ["held".to_string()]).unwrap();
        let cur = dir.path().join("j.jsonl");
        std::fs::set_permissions(&cur, std::fs::Permissions::from_mode(0o444)).unwrap();

        // Root may write regardless of mode; only assert where the mode is enforced.
        if std::fs::OpenOptions::new().append(true).open(&cur).is_ok() {
            return;
        }
        assert!(j.record(&edit("y", ConflictCause::Occ)).is_err());
        let old = std::fs::read_to_string(j.rotated_path()).unwrap();
        assert!(old.contains("held"), "the old generation is intact");
        std::fs::set_permissions(&cur, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    /// A held operation's protection survives a restart (a new journal instance on
    /// the same path), and releasing it removes the persisted set.
    #[test]
    fn protection_survives_a_restart_and_release_clears_it() {
        let dir = tempfile::tempdir().unwrap();
        let first = journal(&dir, 1);
        first.record(&edit("held", ConflictCause::Rls)).unwrap();
        first.protect("op", ["held".to_string()]).unwrap();
        drop(first);

        let second = journal(&dir, 1);
        for i in 0..5 {
            second
                .record(&edit(&format!("other{i}"), ConflictCause::Occ))
                .unwrap();
        }
        let ids: Vec<_> = second.read_all().into_iter().map(|e| e.node_id).collect();
        assert!(ids.contains(&"held".to_string()), "{ids:?}");

        second.release("op");
        assert!(!ConflictJournal::protected_file(&dir.path().join("j.jsonl")).exists());
        drop(second);
        let third = journal(&dir, 1);
        assert!(!third.book.lock().unwrap().is_protected("held"));
    }

    /// An unreadable persisted set must not stop the journal from opening.
    #[test]
    fn a_corrupt_protected_file_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            ConflictJournal::protected_file(&dir.path().join("j.jsonl")),
            b"{not json",
        )
        .unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        assert_eq!(j.read_all().len(), 1);
    }

    /// A protection that cannot be made durable is an error, so the caller does not
    /// delete the only copy.
    #[test]
    fn protect_fails_when_the_set_cannot_be_persisted() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        // A directory where the temp file must go.
        let tmp = ConflictJournal::protected_file(&dir.path().join("j.jsonl"))
            .with_extension("protected.tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        assert!(j.protect("op", ["a".to_string()]).is_err());
    }

    /// A persisted protection nothing ever released expires on load.
    #[test]
    fn an_abandoned_protection_expires_on_load() {
        let dir = tempfile::tempdir().unwrap();
        let file = ConflictJournal::protected_file(&dir.path().join("j.jsonl"));
        let old = Utc::now().timestamp() - PROTECTION_MAX_AGE_SECS - 10;
        let fresh = Utc::now().timestamp() - 10;
        std::fs::write(
            &file,
            serde_json::json!([
                {"group": "stale", "since": old, "ids": ["gone"]},
                {"group": "live", "since": fresh, "ids": ["kept"]}
            ])
            .to_string(),
        )
        .unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        let b = j.book.lock().unwrap();
        assert!(!b.is_protected("gone"), "expired");
        assert!(b.is_protected("kept"), "still held");
    }

    /// A HELD group (a removal the tenant refuses) is exempt from the age limit: a held
    /// tombstone's journaled text is the only copy of what the cascade already deleted, so
    /// it must survive a restart however long the removal has been held. A group that is
    /// not held still expires.
    #[test]
    fn a_held_group_older_than_the_age_limit_survives_a_reload() {
        let dir = tempfile::tempdir().unwrap();
        let file = ConflictJournal::protected_file(&dir.path().join("j.jsonl"));
        let first = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        first.protect("held-op", ["a".to_string()]).unwrap();
        first.hold("held-op").unwrap();
        first.protect("plain-op", ["b".to_string()]).unwrap();
        drop(first);
        // Both groups are now older than the limit on disk.
        let old = Utc::now().timestamp() - PROTECTION_MAX_AGE_SECS - 10;
        let mut groups: Vec<serde_json::Value> =
            serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        for g in &mut groups {
            g["since"] = serde_json::json!(old);
        }
        std::fs::write(&file, serde_json::to_vec(&groups).unwrap()).unwrap();

        let second = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        assert!(
            second.book.lock().unwrap().is_protected("a"),
            "the held group survives"
        );
        assert!(second.is_held("held-op"), "and is still held");
        assert!(
            !second.book.lock().unwrap().is_protected("b"),
            "a group that is not held expires"
        );
    }

    /// Holding a group renews its age every time, so a retry that is refused again does
    /// not leave the age at the first protection.
    #[test]
    fn holding_a_group_again_renews_its_age() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.protect("op", ["a".to_string()]).unwrap();
        let old = Utc::now().timestamp() - 1_000_000;
        j.book
            .lock()
            .unwrap()
            .protected_at
            .insert("op".to_string(), old);
        j.hold("op").unwrap();
        let at = j.book.lock().unwrap().protected_at["op"];
        assert!(at > old + 900_000, "the age was renewed, not kept: {at}");
        // A group that is not protected is not created by holding it.
        j.hold("never-protected").unwrap();
        assert!(!j.is_held("never-protected"));
    }

    /// A held group is not evicted when the protected total passes the cap: the oldest
    /// group that is NOT held goes instead, and the group just protected stays.
    #[test]
    fn a_held_group_is_not_evicted_when_the_total_passes_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.protect("held", (0..MAX_PROTECTED_IDS).map(|i| format!("h{i}")))
            .unwrap();
        j.hold("held").unwrap();
        j.protect("plain", (0..10).map(|i| format!("p{i}")))
            .unwrap();
        {
            let b = j.book.lock().unwrap();
            assert!(b.is_protected("h0"), "the held group was not evicted");
            assert!(b.is_protected("p0"), "the group just protected stays");
        }
        // And past the cap with a non-held group older than the new one, that one goes.
        j.protect("newest", (0..10).map(|i| format!("n{i}")))
            .unwrap();
        let b = j.book.lock().unwrap();
        assert!(b.is_protected("h0"), "still held");
        assert!(
            !b.is_protected("p0"),
            "the oldest group that is not held went"
        );
        assert!(b.is_protected("n0"));
    }

    /// Releasing a group lifts the hold (and the protection), durably; releasing every
    /// held group leaves the other groups alone.
    #[test]
    fn release_lifts_the_hold_and_release_held_removals_leaves_other_groups() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.protect("one", ["a".to_string()]).unwrap();
        j.hold("one").unwrap();
        j.protect("tombstone:two", ["b".to_string()]).unwrap();
        j.hold("tombstone:two").unwrap();
        j.protect("tombstone:three", ["d".to_string()]).unwrap();
        j.hold("tombstone:three").unwrap();
        j.protect("tombstone:plain", ["c".to_string()]).unwrap();
        j.release("one");
        assert!(!j.is_held("one") && j.is_held("tombstone:two"));
        assert!(!j.book.lock().unwrap().is_protected("a"));

        // Only the named removals' held groups: another removal's stays held, and a
        // group that is not held keeps its normal bounds.
        j.release_held_removals(&["two".to_string(), "plain".to_string()]);
        assert!(!j.is_held("tombstone:two"));
        assert!(j.is_held("tombstone:three"), "another removal stays held");
        {
            let b = j.book.lock().unwrap();
            assert!(!b.is_protected("b"), "the named held group was released");
            assert!(b.is_protected("d"));
            assert!(b.is_protected("c"), "a group that is not held is kept");
        }
        drop(j);
        let reloaded = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        let b = reloaded.book.lock().unwrap();
        assert!(
            !b.is_protected("b") && b.is_protected("c") && b.is_protected("d"),
            "durable"
        );
    }

    /// A directory whose entry change cannot be made durable is an error, not a
    /// silent success: the record's file may not survive power loss.
    #[cfg(unix)]
    #[test]
    fn a_failed_directory_sync_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert!(sync_dir(Some(dir.path())).is_ok());
        assert!(sync_dir(None).is_ok());
        assert!(sync_dir(Some(&dir.path().join("gone"))).is_err());
    }

    /// Only "this filesystem has no F_FULLFSYNC" may fall back to a plain sync.
    #[test]
    fn only_an_unsupported_fullfsync_falls_back() {
        for code in [libc::ENOTSUP, libc::ENOTTY, libc::EINVAL] {
            assert!(fs_sync_unsupported(&std::io::Error::from_raw_os_error(
                code
            )));
        }
        // The directory sync tolerates exactly the same set.
        #[cfg(unix)]
        {
            for code in [libc::ENOTSUP, libc::ENOTTY, libc::EINVAL] {
                assert!(tolerate_unsupported(Err(std::io::Error::from_raw_os_error(code))).is_ok());
            }
            assert!(
                tolerate_unsupported(Err(std::io::Error::from_raw_os_error(libc::EIO))).is_err()
            );
        }
        for code in [libc::EIO, libc::ENOSPC, libc::EBADF] {
            assert!(!fs_sync_unsupported(&std::io::Error::from_raw_os_error(
                code
            )));
        }
    }

    fn unsynced(id: &str, content: &str) -> UnsyncedNoteAtRemoval {
        UnsyncedNoteAtRemoval {
            node_id: id.into(),
            node_type: "text".into(),
            content: content.into(),
            properties: serde_json::json!({"k": 1}),
            parent_id: Some("parent".into()),
            mentions: vec!["m1".into()],
            created_at: DateTime::from_timestamp(1_000, 0).unwrap(),
            modified_at: DateTime::from_timestamp(2_000, 0).unwrap(),
            local_version: 2,
            last_synced_version: None,
            reason: UnsyncedReason::NeverSynced,
            removed_at: DateTime::from_timestamp(3_000, 0).unwrap(),
            workspace: Some("Acme".into()),
            saved_at: Utc::now(),
        }
    }

    #[test]
    fn an_unsynced_note_round_trips_as_its_own_kind_and_stays_out_of_the_edit_list() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        let n = unsynced("n1", "my note");
        assert!(j.record_unsynced_note(&n).unwrap());
        j.record(&edit("n2", ConflictCause::Occ)).unwrap();
        assert_eq!(j.read_unsynced_notes(), vec![n]);
        assert_eq!(
            j.read_all().len(),
            1,
            "a superseded-edit reader never sees a note"
        );
        let text = std::fs::read_to_string(dir.path().join("j.jsonl")).unwrap();
        let v: Value = serde_json::from_str(text.lines().next().unwrap()).unwrap();
        assert_eq!(v["kind"], "unsynced_note_at_removal");
        assert_eq!(v["reason"], "never_synced");
    }

    #[test]
    fn an_unsynced_note_is_saved_once_even_across_a_restart_and_announced_once() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let first = ConflictJournal::for_user(root, "alice", notice_channel());
        let mut rx = first.subscribe();
        let n = unsynced("n1", "my note");
        assert!(first.record_unsynced_note(&n).unwrap());
        // Same note, different times and parent (the retry saw it after its parent was wiped).
        let mut again = n.clone();
        again.parent_id = None;
        again.saved_at = DateTime::from_timestamp(9_000, 0).unwrap();
        assert!(!first.record_unsynced_note(&again).unwrap());
        drop(first);
        let second = ConflictJournal::for_user(root, "alice", notice_channel());
        assert!(
            !second.record_unsynced_note(&again).unwrap(),
            "read back from disk"
        );
        // The note changed: it is a new record.
        assert!(second
            .record_unsynced_note(&unsynced("n1", "edited"))
            .unwrap());
        assert_eq!(second.read_unsynced_notes().len(), 2);
        let notice = rx.try_recv().unwrap();
        assert_eq!(notice.cause, ConflictCause::UnsyncedAtRemoval);
        assert_eq!(notice.node_id, "n1");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn rotation_never_drops_an_unsynced_note() {
        let dir = tempfile::tempdir().unwrap();
        // Cap of 1 byte: every append after the first rotates.
        let j = journal(&dir, 1);
        j.record_unsynced_note(&unsynced("keep", "only copy"))
            .unwrap();
        for id in ["a", "b", "c", "d"] {
            j.record(&edit(id, ConflictCause::Occ)).unwrap();
        }
        assert_eq!(
            j.read_unsynced_notes()
                .iter()
                .map(|n| n.node_id.as_str())
                .collect::<Vec<_>>(),
            vec!["keep"]
        );
        // The ordinary edits rotated out as before.
        assert!(j.dropped_on_rotation() >= 1);
        assert_eq!(j.read_all().len(), 2);
    }

    fn aged(mut n: UnsyncedNoteAtRemoval, days: i64) -> UnsyncedNoteAtRemoval {
        n.saved_at = Utc::now() - chrono::Duration::days(days);
        n
    }

    /// A carried note older than the age bound is discarded by a real rotation, a
    /// younger one is kept.
    #[test]
    fn rotation_discards_a_note_past_the_age_bound() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record_unsynced_note(&aged(unsynced("old", "x"), MAX_CARRIED_NOTE_AGE_DAYS + 1))
            .unwrap();
        j.record_unsynced_note(&aged(unsynced("young", "y"), MAX_CARRIED_NOTE_AGE_DAYS - 1))
            .unwrap();
        j.record_unsynced_note(&unsynced("fresh", "z")).unwrap();
        for i in 0..6 {
            j.record(&edit(&format!("other{i}"), ConflictCause::Occ))
                .unwrap();
        }
        let mut notes: Vec<_> = j
            .read_unsynced_notes()
            .into_iter()
            .map(|n| n.node_id)
            .collect();
        notes.sort();
        assert_eq!(notes, vec!["fresh".to_string(), "young".to_string()]);
    }

    /// The retention window is the cloud's tombstone window: a note saved 91 days
    /// ago is gone after a real rotation, one saved 89 days ago stays.
    #[test]
    fn rotation_keeps_unsynced_notes_for_ninety_days() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record_unsynced_note(&aged(unsynced("past", "x"), 91))
            .unwrap();
        j.record_unsynced_note(&aged(unsynced("within", "y"), 89))
            .unwrap();
        for i in 0..6 {
            j.record(&edit(&format!("other{i}"), ConflictCause::Occ))
                .unwrap();
        }
        let notes: Vec<_> = j
            .read_unsynced_notes()
            .into_iter()
            .map(|n| n.node_id)
            .collect();
        assert_eq!(notes, vec!["within".to_string()]);
    }

    fn line_notes(saved: &[DateTime<Utc>]) -> (Vec<String>, Vec<(usize, DateTime<Utc>)>) {
        (
            (0..saved.len()).map(|i| format!("n{i}")).collect(),
            saved.iter().copied().enumerate().collect(),
        )
    }

    /// The age bound is `>=`: a note exactly at the limit stays, one second older goes.
    #[test]
    fn the_age_boundary_keeps_a_note_exactly_at_the_limit() {
        let now = Utc::now();
        let limit = now - chrono::Duration::days(MAX_CARRIED_NOTE_AGE_DAYS);
        let (carried, notes) = line_notes(&[limit - chrono::Duration::seconds(1), limit, now, now]);
        assert_eq!(
            retain_bounded_notes(carried, &notes, now),
            vec!["n1", "n2", "n3"]
        );
    }

    /// A clock that jumped forward makes every note look old: nothing is discarded.
    #[test]
    fn a_forward_clock_jump_does_not_discard_the_notes() {
        let saved = Utc::now();
        let (carried, notes) = line_notes(&[saved, saved, saved]);
        let later = saved + chrono::Duration::days(MAX_CARRIED_NOTE_AGE_DAYS * 3);
        assert_eq!(
            retain_bounded_notes(carried.clone(), &notes, later),
            carried
        );
    }

    /// A clock that moved back (a note saved after `now`) makes the ages meaningless:
    /// the age bound is skipped, and a note stamped ahead is ordered as `now`.
    #[test]
    fn a_backward_clock_jump_skips_the_age_bound() {
        let now = Utc::now();
        let ancient = now - chrono::Duration::days(MAX_CARRIED_NOTE_AGE_DAYS + 30);
        let (carried, notes) =
            line_notes(&[ancient, now, now, now, now + chrono::Duration::days(1)]);
        assert_eq!(retain_bounded_notes(carried.clone(), &notes, now), carried);
        // One note over the count bound; line 0 is stamped a day ahead, the rest are
        // at `now`. The future stamp counts as `now`, so it ties with them and the
        // earlier line (0) goes; read as stamped, it would be the newest and line 1
        // would go instead.
        let mut saved = vec![now + chrono::Duration::days(1)];
        saved.extend((1..=MAX_CARRIED_UNSYNCED_NOTES).map(|_| now));
        let (carried, notes) = line_notes(&saved);
        let kept = retain_bounded_notes(carried, &notes, now);
        assert_eq!(kept.len(), MAX_CARRIED_UNSYNCED_NOTES);
        assert!(
            !kept.contains(&"n0".to_string()),
            "the future stamp counts as now"
        );
        assert!(kept.contains(&"n1".to_string()));
    }

    /// Past the count bound the oldest notes go first; the newest bound's worth stay.
    #[test]
    fn the_count_bound_discards_the_oldest_notes() {
        let now = Utc::now();
        let total = MAX_CARRIED_UNSYNCED_NOTES + 3;
        let mut carried = Vec::new();
        let mut notes = Vec::new();
        for i in 0..total {
            // Line `i` was saved `total - i` minutes ago: the first lines are oldest.
            notes.push((i, now - chrono::Duration::minutes((total - i) as i64)));
            carried.push(format!("note{i}"));
        }
        carried.push("an edit".into());
        let kept = retain_bounded_notes(carried, &notes, now);
        assert_eq!(kept.len(), MAX_CARRIED_UNSYNCED_NOTES + 1);
        assert_eq!(kept[0], "note3");
        assert_eq!(kept.last().unwrap(), "an edit");
    }

    /// Whichever bound is hit first applies: old notes go even when the count is low,
    /// and the count cuts young notes when there are too many.
    #[test]
    fn the_age_and_count_bounds_apply_together() {
        let now = Utc::now();
        let total = MAX_CARRIED_UNSYNCED_NOTES + 2;
        let mut notes = vec![(
            0,
            now - chrono::Duration::days(MAX_CARRIED_NOTE_AGE_DAYS + 5),
        )];
        let mut carried = vec!["ancient".to_string()];
        for i in 1..=total {
            notes.push((i, now - chrono::Duration::seconds((total - i) as i64)));
            carried.push(format!("n{i}"));
        }
        let kept = retain_bounded_notes(carried, &notes, now);
        assert_eq!(kept.len(), MAX_CARRIED_UNSYNCED_NOTES);
        assert!(!kept.contains(&"ancient".to_string()));
        assert!(!kept.contains(&"n1".to_string()), "cut by count");
        assert!(kept.contains(&format!("n{total}")));
    }

    /// A crash leaves a torn last line with no newline. Rotation then carries the
    /// protected note onto the end of that file: it must start a line of its own
    /// instead of fusing with the torn text (which would lose the only copy). A plain
    /// record appended after a torn tail is a line of its own too.
    #[test]
    fn a_carried_note_does_not_fuse_with_a_torn_tail() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record_unsynced_note(&unsynced("keep", "only copy"))
            .unwrap();
        j.record(&edit("a", ConflictCause::Occ)).unwrap(); // "keep" now sits in `.1`
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join("j.jsonl"))
            .unwrap();
        write!(f, "{{\"kind\":\"superseded_edit\",\"node_id\":").unwrap(); // torn, no newline
        drop(f);

        // Rotates: carries "keep" onto the torn file, then moves it to `.1`.
        j.record(&edit("b", ConflictCause::Occ)).unwrap();
        j.record(&edit("c", ConflictCause::Occ)).unwrap(); // and again, to prove it lasts

        let notes = j.read_unsynced_notes();
        assert_eq!(
            notes.iter().map(|n| n.node_id.as_str()).collect::<Vec<_>>(),
            vec!["keep"],
            "the only copy survived the rotation after a torn tail"
        );
        assert_eq!(notes[0].content, "only copy");
    }

    /// A torn tail cut inside a multi-byte character costs only its own line: the records
    /// around it still read, and a rotation still carries the only-copy note out of an
    /// older generation that holds such a line.
    #[test]
    fn a_tail_torn_inside_a_character_costs_only_its_own_line() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1_000_000);
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join("j.jsonl"))
            .unwrap();
        // The first byte of a two-byte character, then the daemon dies.
        f.write_all(b"{\"kind\":\"superseded_edit\",\"content\":\"\xC3")
            .unwrap();
        drop(f);
        j.record(&edit("b", ConflictCause::Occ)).unwrap();
        assert_eq!(j.read_all().len(), 2, "both whole records read");

        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record_unsynced_note(&unsynced("keep", "only copy"))
            .unwrap();
        j.record(&edit("a", ConflictCause::Occ)).unwrap(); // "keep" now sits in `.1`
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(j.rotated_path())
            .unwrap();
        f.write_all(b"\n{\"kind\":\"superseded_edit\",\"content\":\"\xC3\n")
            .unwrap();
        drop(f);
        j.record(&edit("b", ConflictCause::Occ)).unwrap(); // rotates over that `.1`
        j.record(&edit("c", ConflictCause::Occ)).unwrap();
        let notes = j.read_unsynced_notes();
        assert_eq!(
            notes.iter().map(|n| n.node_id.as_str()).collect::<Vec<_>>(),
            vec!["keep"],
            "the only copy survived the rotation"
        );
    }

    /// A rotation whose rename failed after the carry write leaves the carried note in
    /// the current file already; the next rotation must not write it a second time.
    #[test]
    fn a_carried_note_already_in_the_current_file_is_not_written_twice() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, 1);
        j.record_unsynced_note(&unsynced("keep", "only copy"))
            .unwrap();
        j.record(&edit("a", ConflictCause::Occ)).unwrap(); // "keep" now sits in `.1`
        let carried = std::fs::read_to_string(j.rotated_path())
            .unwrap()
            .lines()
            .find(|l| l.contains("only copy"))
            .unwrap()
            .to_string();
        // The state a failed rename leaves: the carried line is in the current file too.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join("j.jsonl"))
            .unwrap();
        writeln!(f, "{carried}").unwrap();
        drop(f);

        j.record(&edit("b", ConflictCause::Occ)).unwrap(); // rotates again

        let held = std::fs::read_to_string(j.rotated_path()).unwrap();
        assert_eq!(
            held.lines().filter(|l| l.contains("only copy")).count(),
            1,
            "the note is carried once: {held}"
        );
    }

    #[test]
    fn a_failed_write_is_an_error_and_announces_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, "x").unwrap();
        let j = ConflictJournal::at(
            blocker.join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        );
        let mut rx = j.subscribe();
        assert!(j.record_unsynced_note(&unsynced("n1", "x")).is_err());
        assert!(rx.try_recv().is_err());
        assert!(j.read_unsynced_notes().is_empty());
    }

    fn at_time(mut e: SupersededEdit, secs: i64) -> SupersededEdit {
        e.detected_at = DateTime::from_timestamp(secs, 0).unwrap();
        e
    }

    fn saved_at(mut n: UnsyncedNoteAtRemoval, secs: i64) -> UnsyncedNoteAtRemoval {
        n.saved_at = DateTime::from_timestamp(secs, 0).unwrap();
        n
    }

    #[test]
    fn listing_a_missing_journal_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let list = list_saved_copies(dir.path(), "nobody", 0);
        assert_eq!(list.copies, vec![]);
        assert_eq!(list.total, 0);
    }

    #[test]
    fn listing_shows_both_kinds_newest_first_with_their_words() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        j.record(&at_time(edit("a", ConflictCause::Occ), 100))
            .unwrap();
        j.record_unsynced_note(&saved_at(unsynced("b", "\n  second line first\nrest"), 300))
            .unwrap();
        j.record(&at_time(edit("c", ConflictCause::DeleteWins), 200))
            .unwrap();

        let list = list_saved_copies(dir.path(), "u", 0);
        assert_eq!(list.total, 3);
        let got: Vec<_> = list
            .copies
            .iter()
            .map(|c| (c.node_id.as_str(), c.kind, c.cause, c.reason))
            .collect();
        assert_eq!(
            got,
            vec![
                (
                    "b",
                    KIND_UNSYNCED_NOTE_AT_REMOVAL,
                    "unsynced_at_removal",
                    "never_synced"
                ),
                ("c", KIND_SUPERSEDED_EDIT, "delete_wins", ""),
                ("a", KIND_SUPERSEDED_EDIT, "occ", ""),
            ]
        );
        let note = &list.copies[0];
        assert_eq!(note.text, "\n  second line first\nrest");
        assert_eq!(note.title, "second line first");
        assert_eq!(note.workspace, "Acme");
        assert_eq!(note.when, DateTime::from_timestamp(300, 0).unwrap());
        assert_eq!(list.copies[2].text, "content of a");
        assert_eq!(
            list.copies[2].when,
            DateTime::from_timestamp(100, 0).unwrap()
        );
    }

    #[test]
    fn listing_skips_a_corrupt_line_and_keeps_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        j.record(&at_time(edit("a", ConflictCause::Occ), 100))
            .unwrap();
        let path = ConflictJournal::path_for(dir.path(), "u");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        writeln!(f, "{{not json at all").unwrap();
        writeln!(f, "{{\"kind\":\"a_future_kind\"}}").unwrap();
        drop(f);
        j.record(&at_time(edit("b", ConflictCause::Rls), 200))
            .unwrap();

        let list = list_saved_copies(dir.path(), "u", 0);
        let ids: Vec<_> = list.copies.iter().map(|c| c.node_id.as_str()).collect();
        assert_eq!(ids, vec!["b", "a"]);
        assert_eq!(list.total, 2);
    }

    #[test]
    fn listing_reads_the_older_generation_too() {
        let dir = tempfile::tempdir().unwrap();
        let line = |e: &SupersededEdit| {
            serde_json::to_string(&JournalRecord::SupersededEdit(e.clone())).unwrap()
        };
        let cur = ConflictJournal::path_for(dir.path(), "u");
        let mut old = cur.clone().into_os_string();
        old.push(".1");
        std::fs::write(
            &old,
            line(&at_time(edit("old", ConflictCause::Occ), 10)) + "\n",
        )
        .unwrap();
        std::fs::write(
            &cur,
            line(&at_time(edit("new", ConflictCause::Occ), 20)) + "\n",
        )
        .unwrap();
        let list = list_saved_copies(dir.path(), "u", 0);
        let ids: Vec<_> = list.copies.iter().map(|c| c.node_id.as_str()).collect();
        assert_eq!(ids, vec!["new", "old"]);
    }

    #[test]
    fn listing_ties_put_the_later_written_record_first() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        j.record(&at_time(edit("first", ConflictCause::Occ), 50))
            .unwrap();
        j.record(&at_time(edit("second", ConflictCause::Occ), 50))
            .unwrap();
        let list = list_saved_copies(dir.path(), "u", 0);
        let ids: Vec<_> = list.copies.iter().map(|c| c.node_id.as_str()).collect();
        assert_eq!(ids, vec!["second", "first"]);
    }

    #[test]
    fn listing_caps_the_count_and_reports_the_total() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        for i in 0..7 {
            j.record(&at_time(
                edit(&format!("n{i}"), ConflictCause::Occ),
                100 + i,
            ))
            .unwrap();
        }
        let list = list_saved_copies(dir.path(), "u", 3);
        let ids: Vec<_> = list.copies.iter().map(|c| c.node_id.as_str()).collect();
        assert_eq!(ids, vec!["n6", "n5", "n4"]);
        assert_eq!(list.total, 7);
        // 0 means the default, which holds all seven; a huge limit is clamped.
        assert_eq!(list_saved_copies(dir.path(), "u", 0).copies.len(), 7);
        assert_eq!(
            list_saved_copies(dir.path(), "u", 1_000_000).copies.len(),
            7
        );
    }

    #[test]
    fn listing_clamps_the_limit_to_the_maximum() {
        let dir = tempfile::tempdir().unwrap();
        let path = ConflictJournal::path_for(dir.path(), "u");
        let mut text = String::new();
        for i in 0..(SAVED_COPIES_MAX_LIMIT + 5) {
            let e = at_time(
                SupersededEdit::new(format!("n{i}"), ConflictCause::Rls),
                i as i64,
            );
            text.push_str(&serde_json::to_string(&JournalRecord::SupersededEdit(e)).unwrap());
            text.push('\n');
        }
        std::fs::write(&path, text).unwrap();
        let list = list_saved_copies(dir.path(), "u", usize::MAX);
        assert_eq!(list.copies.len(), SAVED_COPIES_MAX_LIMIT);
        assert_eq!(list.total, SAVED_COPIES_MAX_LIMIT + 5);
    }

    #[test]
    fn listing_cuts_a_long_text_at_a_character_boundary_and_flags_it() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        // 3-byte characters: the cut point falls inside one.
        let long = "\u{20ac}".repeat(SAVED_COPY_MAX_TEXT_BYTES);
        j.record(&SupersededEdit::new("n", ConflictCause::Occ).losing(Some(long), None, None))
            .unwrap();
        let c = &list_saved_copies(dir.path(), "u", 0).copies[0];
        assert!(c.text_truncated);
        assert!(c.text.len() <= SAVED_COPY_MAX_TEXT_BYTES);
        assert!(c.text.len() > SAVED_COPY_MAX_TEXT_BYTES - 3);
        assert!(c.title.ends_with("..."));
        assert_eq!(c.title.chars().count(), SAVED_COPY_TITLE_CHARS + 3);
        // A short text is whole and not flagged.
        j.record(&at_time(edit("s", ConflictCause::Occ), 4_000_000_000))
            .unwrap();
        let c = &list_saved_copies(dir.path(), "u", 0).copies[0];
        assert!(!c.text_truncated);
        assert_eq!(c.text, "content of s");
    }

    #[test]
    fn listing_stops_at_the_total_text_budget_but_always_returns_one() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        let big = "x".repeat(SAVED_COPY_MAX_TEXT_BYTES);
        let n = SAVED_COPIES_MAX_TOTAL_TEXT_BYTES / SAVED_COPY_MAX_TEXT_BYTES + 3;
        for i in 0..n {
            j.record(&at_time(
                SupersededEdit::new(format!("n{i}"), ConflictCause::Occ).losing(
                    Some(format!("{i}{big}")),
                    None,
                    None,
                ),
                i as i64,
            ))
            .unwrap();
        }
        let list = list_saved_copies(dir.path(), "u", 0);
        assert_eq!(list.total, n);
        assert!(list.copies.len() < n);
        assert!(!list.copies.is_empty());
        let bytes: usize = list.copies.iter().map(|c| c.text.len()).sum();
        assert!(bytes <= SAVED_COPIES_MAX_TOTAL_TEXT_BYTES);
        assert_eq!(list.copies[0].node_id, format!("n{}", n - 1));
    }

    /// #750: a caller that filters records itself reads them all (no limit, no byte
    /// budget) and windows what is left, so what it dropped does not use up the caps.
    #[test]
    fn filtering_before_the_window_keeps_dropped_records_from_using_the_caps() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        let big = "x".repeat(SAVED_COPY_MAX_TEXT_BYTES);
        let n = SAVED_COPIES_MAX_TOTAL_TEXT_BYTES / SAVED_COPY_MAX_TEXT_BYTES + 3;
        // Old small records, then newer big ones that alone fill the byte budget.
        for i in 0..3 {
            j.record(&at_time(
                SupersededEdit::new(format!("small{i}"), ConflictCause::Occ).losing(
                    Some("s".into()),
                    None,
                    None,
                ),
                i as i64,
            ))
            .unwrap();
        }
        for i in 0..n {
            j.record(&at_time(
                SupersededEdit::new(format!("big{i}"), ConflictCause::Occ).losing(
                    Some(big.clone()),
                    None,
                    None,
                ),
                100 + i as i64,
            ))
            .unwrap();
        }
        let all = read_all_saved_copies(dir.path(), "u");
        assert_eq!(all.total, n + 3);
        assert_eq!(all.copies.len(), n + 3, "no cap on the read");
        // Windowing the unfiltered list loses the small ones to the budget.
        let unfiltered = window_saved_copies(all.copies.clone(), 0);
        assert!(!unfiltered.iter().any(|c| c.node_id.starts_with("small")));
        // Dropping the big ones first lets the small ones through.
        let kept: Vec<_> = all
            .copies
            .into_iter()
            .filter(|c| c.node_id.starts_with("small"))
            .collect();
        let shown = window_saved_copies(kept, 0);
        assert_eq!(shown.len(), 3);
    }

    #[test]
    fn a_record_without_text_lists_with_an_empty_text_and_title() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "u", notice_channel());
        j.record(&SupersededEdit::new("gone", ConflictCause::Rls))
            .unwrap();
        let c = &list_saved_copies(dir.path(), "u", 0).copies[0];
        assert_eq!((c.text.as_str(), c.title.as_str()), ("", ""));
        assert_eq!(c.cause, "rls");
    }

    #[test]
    fn listing_another_users_journal_shows_nothing_of_this_one() {
        let dir = tempfile::tempdir().unwrap();
        let j = ConflictJournal::for_user(dir.path(), "alice", notice_channel());
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        assert!(list_saved_copies(dir.path(), "bob", 0).copies.is_empty());
        assert_eq!(list_saved_copies(dir.path(), "alice", 0).copies.len(), 1);
    }

    // ── the person deleting Saved copies (#793) ──────────────────────────────

    /// A copy of a pushed edit lists with its own cause and a stable id.
    #[test]
    fn a_pushed_edit_copy_lists_with_its_cause_and_a_stable_id() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let j = ConflictJournal::for_user(root, "alice", notice_channel());
        j.record(&edit("n1", ConflictCause::PushedEditLost))
            .unwrap();
        j.record(&edit("n2", ConflictCause::PushedEditLost))
            .unwrap();
        let first = list_saved_copies(root, "alice", 0);
        let again = list_saved_copies(root, "alice", 0);
        assert_eq!(first.copies[0].cause, "pushed_edit_lost");
        assert!(first.copies.iter().all(|c| !c.entry_id.is_empty()));
        assert_ne!(first.copies[0].entry_id, first.copies[1].entry_id);
        assert_eq!(
            first.copies.iter().map(|c| &c.entry_id).collect::<Vec<_>>(),
            again.copies.iter().map(|c| &c.entry_id).collect::<Vec<_>>()
        );
    }

    /// Deleting one copy removes that record from either generation and leaves every
    /// other record, in order; deleting it again removes nothing; the same loss can be
    /// recorded again afterwards (the duplicate book forgot it).
    #[test]
    fn delete_entry_removes_only_that_record_from_both_generations() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        // A cap of 1 byte rotates on every append: a is in `.1`, b and c in the current file.
        let j = ConflictJournal::at(
            ConflictJournal::path_for(root, "alice"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        );
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        std::fs::rename(j.path(), j.rotated_path()).unwrap();
        j.record(&edit("b", ConflictCause::DeleteWins)).unwrap();
        j.record(&edit("c", ConflictCause::PushedEditLost)).unwrap();

        let listed = list_saved_copies(root, "alice", 0).copies;
        let id_of = |node: &str| {
            listed
                .iter()
                .find(|c| c.node_id == node)
                .unwrap()
                .entry_id
                .clone()
        };
        assert_eq!(
            j.delete_entry(&id_of("a")).unwrap(),
            EntryRemoval::Removed(1),
            "from the older generation"
        );
        assert_eq!(
            j.delete_entry(&id_of("c")).unwrap(),
            EntryRemoval::Removed(1),
            "from the current one"
        );
        assert_eq!(
            j.delete_entry(&id_of("c")).unwrap(),
            EntryRemoval::Removed(0),
            "already gone"
        );
        assert_eq!(
            j.delete_entry("no-such-entry").unwrap(),
            EntryRemoval::Removed(0)
        );
        // The text is gone from the files, not only hidden from the list.
        for f in [j.path().to_path_buf(), j.rotated_path()] {
            let raw = std::fs::read_to_string(&f).unwrap_or_default();
            assert!(
                !raw.contains("content of a") && !raw.contains("content of c"),
                "{raw}"
            );
        }
        let left: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(left, vec!["b"]);

        // The same record can be written again after the person deleted it.
        j.record(&edit("c", ConflictCause::PushedEditLost)).unwrap();
        let left: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(left, vec!["b", "c"]);
    }

    /// Clearing removes every record of both generations, the unsynced notes too.
    #[test]
    fn clear_all_removes_every_record_in_both_generations() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let j = ConflictJournal::for_user(root, "alice", notice_channel());
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        std::fs::rename(j.path(), j.rotated_path()).unwrap();
        j.record(&edit("b", ConflictCause::PushedEditLost)).unwrap();
        j.record_unsynced_note(&UnsyncedNoteAtRemoval {
            node_id: "u".into(),
            node_type: "text".into(),
            content: "kept".into(),
            properties: Value::Null,
            parent_id: None,
            mentions: vec![],
            created_at: Utc::now(),
            modified_at: Utc::now(),
            local_version: 1,
            last_synced_version: None,
            reason: UnsyncedReason::NeverSynced,
            removed_at: Utc::now(),
            workspace: None,
            saved_at: Utc::now(),
        })
        .unwrap();
        assert_eq!(list_saved_copies(root, "alice", 0).total, 3);
        assert_eq!(j.clear_all().unwrap(), 3);
        assert_eq!(list_saved_copies(root, "alice", 0).total, 0);
        assert!(j.read_records().is_empty());
        // Clearing an empty journal is not an error.
        assert_eq!(j.clear_all().unwrap(), 0);
        // And the journal still works afterwards, the same unsynced note included.
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        assert_eq!(j.read_all().len(), 1);
    }

    /// A held operation's records are the only copy of nodes it already deleted: neither
    /// the single delete nor the bulk clear removes them while it is open; both do once
    /// it completes.
    #[test]
    fn a_held_operations_records_survive_delete_and_clear_until_it_completes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let j = ConflictJournal::for_user(root, "alice", notice_channel());
        j.record(&edit("held", ConflictCause::DeleteWins)).unwrap();
        j.record(&edit("other", ConflictCause::Occ)).unwrap();
        j.protect("tombstone:r", ["held".to_string()]).unwrap();
        let id_of = |node: &str| {
            list_saved_copies(root, "alice", 0)
                .copies
                .into_iter()
                .find(|c| c.node_id == node)
                .unwrap()
                .entry_id
        };

        assert_eq!(
            j.delete_entry(&id_of("held")).unwrap(),
            EntryRemoval::StillNeeded
        );
        assert_eq!(j.clear_all().unwrap(), 1, "only the unprotected record");
        let left: Vec<_> = j.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(left, vec!["held"]);
        assert_eq!(list_saved_copies(root, "alice", 0).total, 1);

        j.release("tombstone:r");
        assert_eq!(
            j.delete_entry(&id_of("held")).unwrap(),
            EntryRemoval::Removed(1)
        );
        j.record(&edit("held", ConflictCause::DeleteWins)).unwrap();
        assert_eq!(j.clear_all().unwrap(), 1);
        assert!(j.read_records().is_empty());
    }

    /// Lines this build cannot read (a kind a newer build wrote) are kept by both the
    /// single delete and the bulk clear.
    #[test]
    fn unreadable_lines_are_kept_by_delete_and_clear() {
        let dir = tempfile::tempdir().unwrap();
        let j = journal(&dir, ConflictJournal::DEFAULT_MAX_BYTES);
        j.record(&edit("a", ConflictCause::Occ)).unwrap();
        let future = r#"{"kind":"from_the_future","x":1}"#;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(j.path())
            .unwrap();
        writeln!(f, "{future}").unwrap();
        drop(f);
        assert_eq!(j.clear_all().unwrap(), 1);
        let raw = std::fs::read_to_string(j.path()).unwrap();
        assert_eq!(raw.trim(), future);
        j.record(&edit("b", ConflictCause::Occ)).unwrap();
        let id = entry_id_of(&JournalRecord::SupersededEdit(j.read_all().remove(0)));
        assert_eq!(j.delete_entry(&id).unwrap(), EntryRemoval::Removed(1));
        assert!(std::fs::read_to_string(j.path()).unwrap().contains(future));
    }
}
