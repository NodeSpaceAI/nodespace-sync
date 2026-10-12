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

/// Why an edit lost (ADR-068 §6). Serialised as `occ`, `delete_wins`, `rls`, `unsynced_at_removal`.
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
}

impl ConflictCause {
    /// The stable wire/journal spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            ConflictCause::Occ => "occ",
            ConflictCause::DeleteWins => "delete_wins",
            ConflictCause::Rls => "rls",
            ConflictCause::UnsyncedAtRemoval => "unsynced_at_removal",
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
}

type Protected = (Vec<(String, HashSet<String>)>, HashMap<String, i64>);

/// Read the persisted protection set, dropping groups older than
/// [`PROTECTION_MAX_AGE_SECS`] (nothing would ever release them). Absent or
/// unreadable is empty (logged).
fn load_protected(file: &Path, now: i64) -> Protected {
    let Ok(raw) = std::fs::read(file) else {
        return Default::default();
    };
    match serde_json::from_slice::<Vec<PersistedGroup>>(&raw) {
        Ok(groups) => {
            let mut protected = Vec::new();
            let mut at = HashMap::new();
            for g in groups {
                if now - g.since > PROTECTION_MAX_AGE_SECS {
                    warn!(group = %g.group, "conflict journal: dropping an expired protection (its operation never completed)");
                    continue;
                }
                info!(group = %g.group, nodes = g.ids.len(), "conflict journal: restored a held operation's protection");
                at.insert(g.group.clone(), g.since);
                protected.push((g.group, g.ids.into_iter().collect()));
            }
            (protected, at)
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
        "{}|{:?}|{:?}|{:?}",
        edit.cause.as_str(),
        edit.losing_content,
        edit.losing_properties,
        edit.winning_version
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
        let (protected, protected_at) =
            load_protected(&Self::protected_file(&path), Utc::now().timestamp());
        let book = Book {
            protected,
            protected_at,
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
        while b.protected.iter().map(|(_, i)| i.len()).sum::<usize>() > MAX_PROTECTED_IDS
            && b.protected.len() > 1
        {
            let (g, _) = b.protected.remove(0);
            b.protected_at.remove(&g);
        }
        self.persist_protected(&b)
    }

    /// The operation completed: its records may rotate out like any other.
    pub fn release(&self, group: &str) {
        let mut b = self.book.lock().unwrap_or_else(|p| p.into_inner());
        let before = b.protected.len();
        b.protected.retain(|(g, _)| g != group);
        b.protected_at.remove(group);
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
            if let Ok(old) = std::fs::read_to_string(self.rotated_path()) {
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
                        Ok(JournalRecord::UnsyncedNoteAtRemoval(_)) => carried.push(l.to_string()),
                        _ => {}
                    }
                }
            }
            // Carried records are made durable in the CURRENT file first; the rename
            // below then moves them into `.1` together with it. Only after that is
            // the old `.1` replaced, so a failed write here leaves it intact.
            if !carried.is_empty() {
                let mut f = self.open_for_append()?;
                for l in &carried {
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
                let Ok(text) = std::fs::read_to_string(&path) else {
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
        let mut out = Vec::new();
        for path in [self.rotated_path(), self.path.clone()] {
            let Ok(text) = std::fs::read_to_string(&path) else {
                continue;
            };
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                match serde_json::from_str::<JournalLine>(line) {
                    Ok(r) => out.push(r),
                    Err(e) => {
                        warn!(error = %e, file = %path.display(), "conflict journal: skipping unreadable line")
                    }
                }
            }
        }
        out
    }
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
            saved_at: DateTime::from_timestamp(3_001, 0).unwrap(),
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
}
