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
//! # Notification
//!
//! Every recorded edit also emits a [`ConflictNotice`] on a `tokio` broadcast channel
//! the daemon streams to the app (`WatchConflicts`). The notice is deliberately thin
//! (node id, cause, time); the Conflicts list that browses full records is a separate
//! deliverable. A failed append still notifies: the person must hear that an edit was
//! superseded. Only a record that was actually written is announced: a failed append
//! sends no notice, and callers treat the failure as "do not destroy the local edit".

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use tracing::{info, warn};

/// Why an edit lost (ADR-068 §6). Serialised as `occ`, `delete_wins`, `rls`.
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
}

impl ConflictCause {
    /// The stable wire/journal spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            ConflictCause::Occ => "occ",
            ConflictCause::DeleteWins => "delete_wins",
            ConflictCause::Rls => "rls",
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

/// The on-disk line: a record tagged with its kind so the journal can grow the other
/// Sync kind (`DuplicateReactiveCreate`, ADR-068 §4) without a format change.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum JournalLine {
    SupersededEdit(SupersededEdit),
}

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

/// Flush `file` all the way to the storage device. On macOS `fsync` (what
/// `sync_data` calls) only hands the data to the drive, whose cache can still lose it
/// on power failure; `F_FULLFSYNC` asks the drive to flush too. Falls back to a plain
/// `sync_data` where the filesystem does not support it.
fn flush_to_disk(file: &std::fs::File) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: `fd` is a valid open descriptor owned by `file` for the call.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) } == 0 {
            return Ok(());
        }
    }
    file.sync_data()
}

/// Make a directory-entry change (a rename, a new file) durable. Best effort: not
/// every filesystem supports syncing a directory handle.
fn sync_dir(dir: Option<&Path>) {
    if let Some(d) = dir.and_then(|d| std::fs::File::open(d).ok()) {
        let _ = d.sync_all();
    }
}

/// The append-only local journal. Cheap to share behind an `Arc`.
pub struct ConflictJournal {
    path: PathBuf,
    max_bytes: u64,
    /// Serialises rotate-then-append so two writers cannot interleave a rename with
    /// an append.
    io: Mutex<()>,
    notices: broadcast::Sender<ConflictNotice>,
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
        Self {
            path,
            max_bytes,
            io: Mutex::new(()),
            notices,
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
            Ok(()) => info!(
                node_id = %edit.node_id,
                cause = edit.cause.as_str(),
                "conflict journal: recorded superseded edit"
            ),
            Err(e) => warn!(
                node_id = %edit.node_id,
                cause = edit.cause.as_str(),
                error = %e,
                "conflict journal: append failed (sync unaffected)"
            ),
        }
        // Only a record that exists is announced. No receivers is normal (no app
        // attached); ignore the send error.
        if appended.is_ok() {
            let _ = self.notices.send(ConflictNotice {
                node_id: edit.node_id.clone(),
                cause: edit.cause,
                detected_at: edit.detected_at,
            });
        }
        appended
    }

    fn append(&self, edit: &SupersededEdit) -> std::io::Result<()> {
        let line = serde_json::to_string(&JournalLine::SupersededEdit(edit.clone()))
            .map_err(std::io::Error::other)?;
        let _guard = self.io.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if std::fs::metadata(&self.path).is_ok_and(|m| m.len() >= self.max_bytes) {
            // Replaces any existing `.1`: the oldest generation is what is dropped.
            std::fs::rename(&self.path, self.rotated_path())?;
            // Make the rename itself durable.
            sync_dir(self.path.parent());
        }
        let created = !self.path.exists();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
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
            sync_dir(self.path.parent());
        }
        Ok(())
    }

    /// Every record still on disk, oldest first (older generation, then current).
    /// Lines that do not parse (a torn tail, a future kind) are skipped.
    pub fn read_all(&self) -> Vec<SupersededEdit> {
        let _guard = self.io.lock().unwrap_or_else(|p| p.into_inner());
        let mut out = Vec::new();
        for path in [self.rotated_path(), self.path.clone()] {
            let Ok(text) = std::fs::read_to_string(&path) else {
                continue;
            };
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                match serde_json::from_str::<JournalLine>(line) {
                    Ok(JournalLine::SupersededEdit(e)) => out.push(e),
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
}
