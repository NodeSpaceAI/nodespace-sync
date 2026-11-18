//! The Sync daemon's durable store of queued workspace-membership intents.
//!
//! An intent records what an admin asked for (add a person, remove a person, change a
//! role). It is **not** a grant: it confers nothing until the cloud accepts it, and nothing
//! in this module is ever read as authority. The store is a Sync-owned, device-local file,
//! like the conflict journal: it is not a node, is never synced and never reaches the
//! cloud. This module only keeps and transitions records; replay, the gRPC surface and
//! the UI build on it.
//!
//! # File
//!
//! `membership-intents-{user}-{database}.json` in the Sync state root, one per signed-in
//! user and database (the scheme of the sync-state file). It holds a format version, the
//! next sequence number and the records. It is written atomically (temp file in the same
//! directory, fsync, rename, fsync of the directory) with mode `0600` on unix.
//!
//! A file that cannot be read back (invalid JSON, over [`MAX_FILE_BYTES`], duplicate ids,
//! a sequence number at or beyond `next_seq`) is moved aside to `<file>.corrupt` (replacing
//! an earlier one) and the queue starts empty; [`OpenOutcome::Quarantined`] says so, so the
//! caller can show a notice. A file written by a NEWER format is refused and left
//! untouched: renaming it would destroy data an upgraded daemon could read.
//!
//! # Caps and retention
//!
//! At most [`MAX_OPEN_INTENTS`] intents that are not finished; an enqueue beyond that is
//! refused with [`IntentError::QueueFull`]. Finished intents are kept for
//! [`RETENTION`] (30 days) and at most [`MAX_FINISHED_INTENTS`] of them (oldest dropped).
//! The third party's address is dropped from a finished intent as soon as its result has
//! been shown ([`IntentStore::mark_result_shown`]), together with the cloud's message
//! text (which can echo the address); it is otherwise dropped with the record.
//!
//! # Logging
//!
//! [`Intent`]'s `Debug` omits the address. Callers must not log addresses either.

use std::collections::HashSet;
use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::membership_answer::MembershipAnswer;

/// The format version this code writes and reads.
pub const FORMAT_VERSION: u32 = 1;
/// Intents that are not finished, at most, per (user, database).
pub const MAX_OPEN_INTENTS: usize = 50;
/// Finished intents kept for the history, at most.
pub const MAX_FINISHED_INTENTS: usize = 100;
/// How long a finished intent is kept.
pub const RETENTION: Duration = Duration::days(30);
/// A file larger than this is not read (it is quarantined).
pub const MAX_FILE_BYTES: u64 = 1024 * 1024;
/// Longest accepted address (RFC 5321 path limit).
pub const MAX_ADDRESS_LEN: usize = 320;
/// Longest accepted id, role or person id.
pub const MAX_FIELD_LEN: usize = 128;
/// Longest stored cloud message.
pub const MAX_MESSAGE_LEN: usize = 500;

/// What the intent asks the cloud to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentKind {
    AddPerson,
    RemovePerson,
    RemovePersonById,
    SetTenantRole,
    RemoveFromTenant,
    LeaveTenant,
}

/// Where an intent is in its life. Only `Pending` and `Sending` are open; the rest are
/// finished. "Already in effect" is `Applied` with [`IntentResult::outcome`] set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentState {
    /// Recorded, not yet sent.
    Pending,
    /// Persisted just before a send; after a restart the outcome is unknown.
    Sending,
    /// The cloud accepted it (or it was already in effect).
    Applied,
    /// The cloud refused it.
    Refused,
    /// The author withdrew it before it was sent.
    Cancelled,
    /// Stopped for age and not confirmed.
    Expired,
}

impl IntentState {
    /// A finished state: no further transition.
    pub fn is_finished(self) -> bool {
        !matches!(self, Self::Pending | Self::Sending)
    }

    /// Whether `self -> to` is a legal move. Moving to the state an intent is already in
    /// is not a transition (see [`IntentStore::transition`]).
    pub fn can_move_to(self, to: Self) -> bool {
        use IntentState::*;
        match self {
            Pending => matches!(to, Sending | Applied | Refused | Cancelled | Expired),
            // No cancel while it is being sent; an unknown outcome returns to Pending.
            Sending => matches!(to, Pending | Applied | Refused),
            Applied | Refused | Cancelled | Expired => false,
        }
    }
}

/// What the author saw when asking: the target's row in the last cloud read. Used by the
/// replay's stale-state compare.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntentBase {
    pub status: String,
    pub role: Option<String>,
    pub claimed: bool,
    pub read_at: DateTime<Utc>,
}

impl fmt::Debug for IntentBase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IntentBase")
            .field("status", &self.status)
            .field("role", &self.role)
            .field("claimed", &self.claimed)
            .field("read_at", &self.read_at)
            .finish()
    }
}

/// The cloud's answer to the last attempt, as recorded.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntentResult {
    /// The cloud's outcome word (`added`, `reactivated`, `removed`, `already_removed`,
    /// `already_in_effect`, ...), when there is one.
    pub outcome: Option<String>,
    pub http_status: Option<u16>,
    pub code: Option<String>,
    pub hint: Option<String>,
    /// The cloud's text. May echo an address; dropped with the address.
    pub message: Option<String>,
    pub at: DateTime<Utc>,
}

impl IntentResult {
    /// A result recording a classified answer.
    pub fn from_answer(
        answer: &MembershipAnswer,
        outcome: Option<&str>,
        at: DateTime<Utc>,
    ) -> Self {
        Self {
            outcome: outcome.map(str::to_string),
            http_status: answer.http_status,
            code: answer.code.clone(),
            hint: answer.hint.clone(),
            message: answer.message.clone(),
            at,
        }
    }
}

impl fmt::Debug for IntentResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The message is omitted: it can carry an address.
        f.debug_struct("IntentResult")
            .field("outcome", &self.outcome)
            .field("http_status", &self.http_status)
            .field("code", &self.code)
            .field("hint", &self.hint)
            .field("at", &self.at)
            .finish_non_exhaustive()
    }
}

/// One queued intent.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Intent {
    /// Client-generated id; enqueue with the same id returns the same intent.
    pub intent_id: String,
    /// Monotonic order of enqueue (never reused, never clock-based).
    pub seq: u64,
    pub kind: IntentKind,
    /// The third party's address (add, remove by address). Dropped once the result of a
    /// finished intent has been shown.
    pub target_address: Option<String>,
    /// The target person's id (remove or role change by id).
    pub target_person_id: Option<String>,
    /// The role asked for (add, role change).
    pub role: Option<String>,
    /// The account that queued it. Replay only runs for this account.
    pub author_uid: String,
    /// The tenant schema it was queued for. Replay only targets this schema.
    pub schema: String,
    pub base: Option<IntentBase>,
    /// Display only; never used for ordering.
    pub created_at: DateTime<Utc>,
    pub state: IntentState,
    /// Sends started (incremented on each move to `Sending`).
    pub attempts: u32,
    pub sent_at: Option<DateTime<Utc>>,
    pub result: Option<IntentResult>,
    pub finished_at: Option<DateTime<Utc>>,
    /// When the person was shown the result (the address is blanked then).
    pub result_shown_at: Option<DateTime<Utc>>,
}

impl fmt::Debug for Intent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No address, no person id: both are third-party data.
        f.debug_struct("Intent")
            .field("intent_id", &self.intent_id)
            .field("seq", &self.seq)
            .field("kind", &self.kind)
            .field("state", &self.state)
            .field("attempts", &self.attempts)
            .finish_non_exhaustive()
    }
}

/// What the caller supplies to record an intent.
#[derive(Clone)]
pub struct NewIntent {
    pub intent_id: String,
    pub kind: IntentKind,
    pub target_address: Option<String>,
    pub target_person_id: Option<String>,
    pub role: Option<String>,
    pub author_uid: String,
    pub schema: String,
    pub base: Option<IntentBase>,
}

impl fmt::Debug for NewIntent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewIntent")
            .field("intent_id", &self.intent_id)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum IntentError {
    #[error(
        "{cap} changes are already waiting to be sent; wait for some to finish or cancel some"
    )]
    QueueFull { cap: usize },
    #[error("invalid intent: {0}")]
    Invalid(String),
    #[error("no such intent")]
    NotFound,
    #[error("an intent cannot move from {from:?} to {to:?}")]
    IllegalTransition { from: IntentState, to: IntentState },
    #[error("the intent file is format version {found}, newer than this daemon reads ({FORMAT_VERSION})")]
    UnsupportedVersion { found: u32 },
    #[error("intent store I/O: {0}")]
    Io(String),
}

/// How [`IntentStore::open`] found the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenOutcome {
    /// No file: an empty queue.
    Fresh,
    /// The file was read.
    Loaded,
    /// The file could not be read back; it was moved to the path and the queue is empty.
    Quarantined(PathBuf),
}

#[derive(Serialize, Deserialize)]
struct FileBody {
    version: u32,
    next_seq: u64,
    intents: Vec<Intent>,
}

/// Path of the intent file for a user and database under `state_root`.
pub fn intents_path(state_root: &Path, user_id: &str, db_id: &str) -> Result<PathBuf, IntentError> {
    for (what, v) in [("user id", user_id), ("database id", db_id)] {
        if v.is_empty() || v.contains(['/', '\\', '\0']) || v == "." || v == ".." {
            return Err(IntentError::Invalid(format!(
                "{what} is not a safe file name part"
            )));
        }
    }
    Ok(state_root.join(format!("membership-intents-{user_id}-{db_id}.json")))
}

/// Delete the intent file (unbind, removal, sign-out-and-unbind). Absent is success.
pub fn discard_file(state_root: &Path, user_id: &str, db_id: &str) -> Result<(), IntentError> {
    let path = intents_path(state_root, user_id, db_id)?;
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io(&e)),
    }
    // A quarantined copy holds the same third-party data.
    let corrupt = corrupt_path(&path);
    match std::fs::remove_file(&corrupt) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io(&e)),
    }
}

fn corrupt_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".corrupt");
    PathBuf::from(name)
}

fn io(e: &std::io::Error) -> IntentError {
    IntentError::Io(e.to_string())
}

/// The durable queue. Every mutating method persists before it returns and leaves the
/// in-memory state unchanged when the write fails.
#[derive(Debug)]
pub struct IntentStore {
    path: PathBuf,
    next_seq: u64,
    intents: Vec<Intent>,
}

impl IntentStore {
    /// Open (or start) the store for a user and database. Finished intents past their
    /// retention are purged (and the purge persisted) on open.
    pub fn open(
        state_root: &Path,
        user_id: &str,
        db_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(Self, OpenOutcome), IntentError> {
        let path = intents_path(state_root, user_id, db_id)?;
        let (mut store, outcome) = match read_file(&path) {
            Ok(None) => (Self::empty(path), OpenOutcome::Fresh),
            Ok(Some(body)) => (
                Self {
                    path,
                    next_seq: body.next_seq,
                    intents: body.intents,
                },
                OpenOutcome::Loaded,
            ),
            Err(ReadError::Newer(found)) => return Err(IntentError::UnsupportedVersion { found }),
            Err(ReadError::Io(e)) => return Err(e),
            Err(ReadError::Corrupt) => {
                let aside = corrupt_path(&path);
                std::fs::rename(&path, &aside).map_err(|e| io(&e))?;
                (Self::empty(path), OpenOutcome::Quarantined(aside))
            }
        };
        store.purge(now)?;
        Ok((store, outcome))
    }

    fn empty(path: PathBuf) -> Self {
        Self {
            path,
            next_seq: 1,
            intents: Vec::new(),
        }
    }

    /// All intents in enqueue order.
    pub fn list(&self) -> &[Intent] {
        &self.intents
    }

    pub fn get(&self, intent_id: &str) -> Option<&Intent> {
        self.intents.iter().find(|i| i.intent_id == intent_id)
    }

    /// Intents that are not finished.
    pub fn open_count(&self) -> usize {
        self.intents
            .iter()
            .filter(|i| !i.state.is_finished())
            .count()
    }

    /// Record an intent. Idempotent by `intent_id`: a second call with an id already in
    /// the store (open or finished) returns the existing intent and changes nothing. The
    /// returned flag is true when a record was created.
    pub fn enqueue(
        &mut self,
        new: NewIntent,
        now: DateTime<Utc>,
    ) -> Result<(Intent, bool), IntentError> {
        if let Some(existing) = self.get(&new.intent_id) {
            return Ok((existing.clone(), false));
        }
        validate(&new)?;
        if self.open_count() >= MAX_OPEN_INTENTS {
            return Err(IntentError::QueueFull {
                cap: MAX_OPEN_INTENTS,
            });
        }
        let intent = Intent {
            intent_id: new.intent_id,
            seq: self.next_seq,
            kind: new.kind,
            target_address: new.target_address.map(|a| a.trim().to_string()),
            target_person_id: new.target_person_id,
            role: new.role,
            author_uid: new.author_uid,
            schema: new.schema,
            base: new.base,
            created_at: now,
            state: IntentState::Pending,
            attempts: 0,
            sent_at: None,
            result: None,
            finished_at: None,
            result_shown_at: None,
        };
        let mut next = self.snapshot();
        next.next_seq += 1;
        next.intents.push(intent.clone());
        self.commit(next)?;
        Ok((intent, true))
    }

    /// Move an intent to `to`, persisting before returning.
    ///
    /// - Moving to the state it is already in is a no-op returning the intent, never
    ///   overwriting the recorded result (a repeated report of the same outcome).
    /// - `Pending -> Sending` counts an attempt and stamps `sent_at`.
    /// - A move to a finished state stamps `finished_at` and records `result`.
    /// - `Sending -> Pending` (the outcome is unknown or transient) records `result` when
    ///   given, so the last answer stays visible.
    pub fn transition(
        &mut self,
        intent_id: &str,
        to: IntentState,
        result: Option<IntentResult>,
        now: DateTime<Utc>,
    ) -> Result<Intent, IntentError> {
        let from = self.get(intent_id).ok_or(IntentError::NotFound)?.state;
        if from == to {
            return self.get(intent_id).cloned().ok_or(IntentError::NotFound);
        }
        if !from.can_move_to(to) {
            return Err(IntentError::IllegalTransition { from, to });
        }
        let mut next = self.snapshot();
        let rec = next
            .intents
            .iter_mut()
            .find(|i| i.intent_id == intent_id)
            .ok_or(IntentError::NotFound)?;
        rec.state = to;
        if to == IntentState::Sending {
            rec.attempts = rec.attempts.saturating_add(1);
            rec.sent_at = Some(now);
        }
        if result.is_some() {
            rec.result = result.map(truncate_result);
        }
        if to.is_finished() {
            rec.finished_at = Some(now);
        }
        let out = rec.clone();
        self.commit(next)?;
        Ok(out)
    }

    /// The person has been shown the result of a finished intent: record when, and drop
    /// the address (and the cloud's message text, which can echo it). Idempotent.
    pub fn mark_result_shown(
        &mut self,
        intent_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Intent, IntentError> {
        let cur = self.get(intent_id).ok_or(IntentError::NotFound)?;
        if !cur.state.is_finished() {
            return Err(IntentError::Invalid(
                "the result of an unfinished intent cannot be shown".into(),
            ));
        }
        if cur.result_shown_at.is_some() {
            return Ok(cur.clone());
        }
        let mut next = self.snapshot();
        let rec = next
            .intents
            .iter_mut()
            .find(|i| i.intent_id == intent_id)
            .ok_or(IntentError::NotFound)?;
        rec.result_shown_at = Some(now);
        rec.target_address = None;
        if let Some(r) = rec.result.as_mut() {
            r.message = None;
        }
        let out = rec.clone();
        self.commit(next)?;
        Ok(out)
    }

    /// Drop finished intents older than [`RETENTION`], then the oldest finished beyond
    /// [`MAX_FINISHED_INTENTS`]. Open intents are never purged. Persists only on change.
    /// Returns how many records were dropped.
    pub fn purge(&mut self, now: DateTime<Utc>) -> Result<usize, IntentError> {
        let cutoff = now - RETENTION;
        let mut keep: Vec<Intent> = self
            .intents
            .iter()
            .filter(|i| match (i.state.is_finished(), i.finished_at) {
                (false, _) => true,
                (true, Some(at)) => at > cutoff,
                // A finished record with no stamp cannot be aged: keep it for the cap.
                (true, None) => true,
            })
            .cloned()
            .collect();
        let finished = keep.iter().filter(|i| i.state.is_finished()).count();
        if finished > MAX_FINISHED_INTENTS {
            // Intents are in seq order, so the oldest finished come first.
            let mut drop_n = finished - MAX_FINISHED_INTENTS;
            keep.retain(|i| {
                if drop_n > 0 && i.state.is_finished() {
                    drop_n -= 1;
                    false
                } else {
                    true
                }
            });
        }
        let dropped = self.intents.len() - keep.len();
        if dropped > 0 {
            let mut next = self.snapshot();
            next.intents = keep;
            self.commit(next)?;
        }
        Ok(dropped)
    }

    fn snapshot(&self) -> Self {
        Self {
            path: self.path.clone(),
            next_seq: self.next_seq,
            intents: self.intents.clone(),
        }
    }

    /// Persist `next`, and only then adopt it.
    fn commit(&mut self, next: Self) -> Result<(), IntentError> {
        let body = FileBody {
            version: FORMAT_VERSION,
            next_seq: next.next_seq,
            intents: next.intents.clone(),
        };
        let bytes = serde_json::to_vec(&body).map_err(|e| IntentError::Io(e.to_string()))?;
        write_private_atomic(&self.path, &bytes).map_err(|e| io(&e))?;
        self.next_seq = next.next_seq;
        self.intents = next.intents;
        Ok(())
    }
}

fn truncate_result(mut r: IntentResult) -> IntentResult {
    if let Some(m) = r.message.as_mut() {
        if m.chars().count() > MAX_MESSAGE_LEN {
            *m = m.chars().take(MAX_MESSAGE_LEN).collect();
        }
    }
    r
}

fn validate(new: &NewIntent) -> Result<(), IntentError> {
    let bad = |m: &str| Err(IntentError::Invalid(m.to_string()));
    let field_ok = |v: &str| !v.trim().is_empty() && v.len() <= MAX_FIELD_LEN;
    if !field_ok(&new.intent_id) {
        return bad("intent id is empty or too long");
    }
    if !field_ok(&new.author_uid) || !field_ok(&new.schema) {
        return bad("author and schema are required");
    }
    for v in [&new.role, &new.target_person_id].into_iter().flatten() {
        if !field_ok(v) {
            return bad("role or person id is empty or too long");
        }
    }
    if let Some(a) = &new.target_address {
        let a = a.trim();
        if a.is_empty() || a.len() > MAX_ADDRESS_LEN {
            return bad("address is empty or too long");
        }
    }
    let has_addr = new.target_address.is_some();
    let has_pid = new.target_person_id.is_some();
    let has_role = new.role.is_some();
    let ok = match new.kind {
        IntentKind::AddPerson => has_addr && !has_pid && has_role,
        IntentKind::RemovePerson => has_addr && !has_pid && !has_role,
        IntentKind::RemovePersonById | IntentKind::RemoveFromTenant => {
            has_pid && !has_addr && !has_role
        }
        IntentKind::SetTenantRole => has_pid && !has_addr && has_role,
        IntentKind::LeaveTenant => !has_pid && !has_addr && !has_role,
    };
    if !ok {
        return bad("the target fields do not fit the kind of intent");
    }
    Ok(())
}

enum ReadError {
    Corrupt,
    Newer(u32),
    Io(IntentError),
}

fn read_file(path: &Path) -> Result<Option<FileBody>, ReadError> {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(ReadError::Io(io(&e))),
    };
    if meta.len() > MAX_FILE_BYTES {
        return Err(ReadError::Corrupt);
    }
    let bytes = std::fs::read(path).map_err(|e| ReadError::Io(io(&e)))?;
    // Read the version alone first, so a newer format is refused rather than quarantined.
    #[derive(Deserialize)]
    struct Probe {
        version: u32,
    }
    let probe: Probe = serde_json::from_slice(&bytes).map_err(|_| ReadError::Corrupt)?;
    if probe.version > FORMAT_VERSION {
        return Err(ReadError::Newer(probe.version));
    }
    if probe.version != FORMAT_VERSION {
        return Err(ReadError::Corrupt);
    }
    let body: FileBody = serde_json::from_slice(&bytes).map_err(|_| ReadError::Corrupt)?;
    let mut ids = HashSet::new();
    let mut last_seq = 0u64;
    for i in &body.intents {
        if !ids.insert(i.intent_id.as_str()) || i.seq <= last_seq || i.seq >= body.next_seq {
            return Err(ReadError::Corrupt);
        }
        last_seq = i.seq;
    }
    Ok(Some(body))
}

/// Write `data` to `path` atomically: temp file in the same directory (mode 0600),
/// fsync, rename over the target, fsync the directory.
fn write_private_atomic(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "no parent directory")
    })?;
    let mut tmp = NamedTempFile::new_in(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tmp.as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    tmp.write_all(data)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    std::fs::File::open(parent).and_then(|f| f.sync_all())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn t(day: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + Duration::days(day)
    }

    fn add(id: &str, addr: &str) -> NewIntent {
        NewIntent {
            intent_id: id.into(),
            kind: IntentKind::AddPerson,
            target_address: Some(addr.into()),
            target_person_id: None,
            role: Some("member".into()),
            author_uid: "uid-1".into(),
            schema: "tenant_a".into(),
            base: None,
        }
    }

    fn open(dir: &Path, now: DateTime<Utc>) -> (IntentStore, OpenOutcome) {
        IntentStore::open(dir, "uid-1", "db-1", now).unwrap()
    }

    fn refused(at: DateTime<Utc>) -> IntentResult {
        IntentResult {
            outcome: None,
            http_status: Some(403),
            code: Some("42501".into()),
            hint: Some("access_refused".into()),
            message: Some("not allowed to add bob@example.com".into()),
            at,
        }
    }

    #[test]
    fn a_new_store_is_empty_and_fresh() {
        let dir = tempdir().unwrap();
        let (s, outcome) = open(dir.path(), t(0));
        assert_eq!(outcome, OpenOutcome::Fresh);
        assert!(s.list().is_empty());
        assert!(!intents_path(dir.path(), "uid-1", "db-1").unwrap().exists());
    }

    #[test]
    fn an_enqueued_intent_survives_a_reopen_with_every_field() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let mut n = add("i1", "  Bob@Example.com ");
        n.base = Some(IntentBase {
            status: "active".into(),
            role: Some("member".into()),
            claimed: true,
            read_at: t(0),
        });
        let (i, created) = s.enqueue(n, t(0)).unwrap();
        assert!(created);
        assert_eq!(i.state, IntentState::Pending);
        assert_eq!(i.seq, 1);
        assert_eq!(i.target_address.as_deref(), Some("Bob@Example.com"));
        // The in-memory store adopts the persisted record too.
        assert_eq!(s.list(), std::slice::from_ref(&i));
        drop(s);
        let (s2, outcome) = open(dir.path(), t(0));
        assert_eq!(outcome, OpenOutcome::Loaded);
        assert_eq!(s2.list(), &[i]);
    }

    #[test]
    fn enqueue_is_idempotent_by_intent_id() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let (a, created_a) = s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        // Same id, different content: the original is returned, nothing is added.
        let (b, created_b) = s.enqueue(add("i1", "other@x.com"), t(1)).unwrap();
        assert!(created_a && !created_b);
        assert_eq!(a, b);
        assert_eq!(s.list().len(), 1);
        // Also after the intent has finished.
        s.transition("i1", IntentState::Cancelled, None, t(1))
            .unwrap();
        let (c, created_c) = s.enqueue(add("i1", "a@x.com"), t(2)).unwrap();
        assert!(!created_c);
        assert_eq!(c.state, IntentState::Cancelled);
    }

    #[test]
    fn sequence_numbers_are_monotonic_and_never_reused_after_a_purge() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Cancelled, None, t(0))
            .unwrap();
        s.purge(t(40)).unwrap();
        assert!(s.list().is_empty());
        let (i2, _) = s.enqueue(add("i2", "b@x.com"), t(40)).unwrap();
        assert_eq!(i2.seq, 2);
        drop(s);
        let (mut s2, _) = open(dir.path(), t(40));
        let (i3, _) = s2.enqueue(add("i3", "c@x.com"), t(40)).unwrap();
        assert_eq!(i3.seq, 3);
    }

    #[test]
    fn the_open_cap_is_enforced_and_finished_intents_do_not_count() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        for n in 0..MAX_OPEN_INTENTS {
            s.enqueue(add(&format!("i{n}"), &format!("p{n}@x.com")), t(0))
                .unwrap();
        }
        let err = s.enqueue(add("extra", "e@x.com"), t(0)).unwrap_err();
        assert_eq!(
            err,
            IntentError::QueueFull {
                cap: MAX_OPEN_INTENTS
            }
        );
        assert_eq!(s.list().len(), MAX_OPEN_INTENTS);
        // Re-sending an existing id at the cap still answers idempotently.
        assert!(!s.enqueue(add("i0", "p0@x.com"), t(0)).unwrap().1);
        // A finished intent frees a slot.
        s.transition("i0", IntentState::Cancelled, None, t(0))
            .unwrap();
        s.enqueue(add("extra", "e@x.com"), t(0)).unwrap();
    }

    #[test]
    fn the_file_is_written_owner_only() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir = tempdir().unwrap();
            let (mut s, _) = open(dir.path(), t(0));
            s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
            let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            // And it stays owner-only through a later rewrite.
            s.transition("i1", IntentState::Sending, None, t(0))
                .unwrap();
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn no_temp_file_is_left_behind() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Sending, None, t(0))
            .unwrap();
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            vec!["membership-intents-uid-1-db-1.json".to_string()]
        );
    }

    #[test]
    fn a_failed_write_leaves_memory_and_disk_unchanged() {
        let dir = tempdir().unwrap();
        let sub = dir.path().join("gone");
        std::fs::create_dir(&sub).unwrap();
        let (mut s, _) = IntentStore::open(&sub, "uid-1", "db-1", t(0)).unwrap();
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        // The directory vanishes: the next write fails.
        std::fs::remove_dir_all(&sub).unwrap();
        let err = s.enqueue(add("i2", "b@x.com"), t(0)).unwrap_err();
        assert!(matches!(err, IntentError::Io(_)), "{err:?}");
        assert_eq!(s.list().len(), 1);
        let err = s
            .transition("i1", IntentState::Sending, None, t(0))
            .unwrap_err();
        assert!(matches!(err, IntentError::Io(_)));
        assert_eq!(s.get("i1").unwrap().state, IntentState::Pending);
        assert_eq!(s.get("i1").unwrap().attempts, 0);
    }

    #[test]
    fn a_crash_while_sending_reopens_as_sending() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let sending = s
            .transition("i1", IntentState::Sending, None, t(1))
            .unwrap();
        assert_eq!(sending.attempts, 1);
        assert_eq!(sending.sent_at, Some(t(1)));
        drop(s); // the process dies here
        let (s2, _) = open(dir.path(), t(1));
        assert_eq!(s2.get("i1").unwrap().state, IntentState::Sending);
        assert_eq!(s2.get("i1").unwrap().attempts, 1);
    }

    #[test]
    fn legal_and_illegal_transitions() {
        use IntentState::*;
        let all = [Pending, Sending, Applied, Refused, Cancelled, Expired];
        let legal: &[(IntentState, IntentState)] = &[
            (Pending, Sending),
            (Pending, Applied),
            (Pending, Refused),
            (Pending, Cancelled),
            (Pending, Expired),
            (Sending, Pending),
            (Sending, Applied),
            (Sending, Refused),
        ];
        for from in all {
            for to in all {
                assert_eq!(
                    from.can_move_to(to),
                    legal.contains(&(from, to)),
                    "{from:?} -> {to:?}"
                );
            }
        }
    }

    #[test]
    fn an_illegal_transition_is_refused_and_changes_nothing() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Sending, None, t(0))
            .unwrap();
        // No cancel while it is being sent.
        let err = s
            .transition("i1", IntentState::Cancelled, None, t(0))
            .unwrap_err();
        assert_eq!(
            err,
            IntentError::IllegalTransition {
                from: IntentState::Sending,
                to: IntentState::Cancelled
            }
        );
        assert_eq!(s.get("i1").unwrap().state, IntentState::Sending);
        assert_eq!(
            s.transition("nope", IntentState::Applied, None, t(0))
                .unwrap_err(),
            IntentError::NotFound
        );
    }

    #[test]
    fn a_finished_intent_records_its_result_and_time_and_cannot_move_again() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Sending, None, t(1))
            .unwrap();
        let done = s
            .transition("i1", IntentState::Refused, Some(refused(t(2))), t(2))
            .unwrap();
        assert_eq!(done.finished_at, Some(t(2)));
        assert_eq!(done.result.as_ref().unwrap().code.as_deref(), Some("42501"));
        // Reporting the same state again changes nothing (exactly-once on disk).
        let again = s
            .transition("i1", IntentState::Refused, Some(refused(t(9))), t(9))
            .unwrap();
        assert_eq!(again.finished_at, Some(t(2)));
        assert_eq!(again.result.unwrap().at, t(2));
        // A different finished state is refused.
        assert!(s
            .transition("i1", IntentState::Applied, None, t(3))
            .is_err());
        drop(s);
        let (s2, _) = open(dir.path(), t(3));
        assert_eq!(s2.get("i1").unwrap().finished_at, Some(t(2)));
    }

    #[test]
    fn a_transient_return_to_pending_keeps_the_last_answer() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Sending, None, t(1))
            .unwrap();
        let r = IntentResult {
            outcome: None,
            http_status: Some(429),
            code: None,
            hint: None,
            message: None,
            at: t(1),
        };
        let back = s
            .transition("i1", IntentState::Pending, Some(r), t(1))
            .unwrap();
        assert_eq!(back.state, IntentState::Pending);
        assert_eq!(back.finished_at, None);
        assert_eq!(back.result.unwrap().http_status, Some(429));
        assert_eq!(back.attempts, 1);
    }

    #[test]
    fn showing_a_result_blanks_the_address_and_message_and_is_idempotent() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "bob@example.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Refused, Some(refused(t(1))), t(1))
            .unwrap();
        // Until shown, the address is kept.
        assert!(s.get("i1").unwrap().target_address.is_some());
        let shown = s.mark_result_shown("i1", t(2)).unwrap();
        assert_eq!(shown.target_address, None);
        assert_eq!(shown.result.as_ref().unwrap().message, None);
        assert_eq!(
            shown.result.as_ref().unwrap().code.as_deref(),
            Some("42501")
        );
        assert_eq!(shown.result_shown_at, Some(t(2)));
        assert_eq!(
            s.mark_result_shown("i1", t(5)).unwrap().result_shown_at,
            Some(t(2))
        );
        // The address is gone from the file itself.
        let raw =
            std::fs::read_to_string(intents_path(dir.path(), "uid-1", "db-1").unwrap()).unwrap();
        assert!(!raw.contains("bob@example.com"), "{raw}");
    }

    #[test]
    fn the_result_of_an_open_intent_cannot_be_marked_shown() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        assert!(matches!(
            s.mark_result_shown("i1", t(1)),
            Err(IntentError::Invalid(_))
        ));
        assert!(s.get("i1").unwrap().target_address.is_some());
        assert_eq!(
            s.mark_result_shown("nope", t(1)).unwrap_err(),
            IntentError::NotFound
        );
    }

    #[test]
    fn finished_intents_are_purged_after_thirty_days_and_open_ones_never() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("done", "a@x.com"), t(0)).unwrap();
        s.enqueue(add("open", "b@x.com"), t(0)).unwrap();
        s.transition("done", IntentState::Applied, None, t(0))
            .unwrap();
        // One second short of 30 days: kept. At 30 days: dropped.
        assert_eq!(s.purge(t(30) - Duration::seconds(1)).unwrap(), 0);
        assert_eq!(s.purge(t(30)).unwrap(), 1);
        assert!(s.get("done").is_none());
        // The open intent is untouched however old.
        assert_eq!(s.purge(t(1000)).unwrap(), 0);
        assert!(s.get("open").is_some());
    }

    #[test]
    fn open_purges_and_persists_what_has_aged_out() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("done", "a@x.com"), t(0)).unwrap();
        s.transition("done", IntentState::Applied, None, t(0))
            .unwrap();
        drop(s);
        let (s2, _) = open(dir.path(), t(31));
        assert!(s2.list().is_empty());
        let raw =
            std::fs::read_to_string(intents_path(dir.path(), "uid-1", "db-1").unwrap()).unwrap();
        assert!(!raw.contains("a@x.com"), "purge must reach the file: {raw}");
    }

    #[test]
    fn the_finished_history_is_capped_dropping_the_oldest() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let total = MAX_FINISHED_INTENTS + 5;
        for n in 0..total {
            let id = format!("i{n}");
            s.enqueue(add(&id, &format!("p{n}@x.com")), t(0)).unwrap();
            s.transition(&id, IntentState::Applied, None, t(0)).unwrap();
        }
        s.enqueue(add("open", "o@x.com"), t(0)).unwrap();
        assert_eq!(s.purge(t(1)).unwrap(), 5);
        assert_eq!(s.list().len(), MAX_FINISHED_INTENTS + 1);
        // The five oldest went; the open one stayed.
        assert!(s.get("i4").is_none());
        assert!(s.get("i5").is_some());
        assert!(s.get("open").is_some());
        // Exactly at the cap nothing more is dropped; one over drops exactly one.
        assert_eq!(s.purge(t(1)).unwrap(), 0);
        s.enqueue(add("one-more", "m@x.com"), t(1)).unwrap();
        s.transition("one-more", IntentState::Applied, None, t(1))
            .unwrap();
        assert_eq!(s.purge(t(1)).unwrap(), 1);
        assert!(s.get("i5").is_none() && s.get("i6").is_some());
    }

    #[test]
    fn a_corrupt_file_is_quarantined_and_the_queue_starts_empty() {
        for junk in [
            b"{not json".to_vec(),
            br#"{"version":1,"next_seq":1,"intents":"x"}"#.to_vec(),
            br#"{"version":0,"next_seq":1,"intents":[]}"#.to_vec(),
        ] {
            let dir = tempdir().unwrap();
            let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
            std::fs::write(&path, &junk).unwrap();
            let (s, outcome) = open(dir.path(), t(0));
            let aside = corrupt_path(&path);
            assert_eq!(outcome, OpenOutcome::Quarantined(aside.clone()));
            assert!(s.list().is_empty());
            assert_eq!(std::fs::read(&aside).unwrap(), junk);
            assert!(!path.exists());
        }
    }

    #[test]
    fn a_file_with_duplicate_ids_or_bad_sequence_is_corrupt() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.enqueue(add("i2", "b@x.com"), t(0)).unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        let good = std::fs::read_to_string(&path).unwrap();
        for bad in [
            good.replace("\"i2\"", "\"i1\""),
            good.replace("\"next_seq\":3", "\"next_seq\":2"),
        ] {
            assert_ne!(bad, good);
            std::fs::write(&path, &bad).unwrap();
            let (s, outcome) = open(dir.path(), t(0));
            assert!(matches!(outcome, OpenOutcome::Quarantined(_)), "{bad}");
            assert!(s.list().is_empty());
            std::fs::write(&path, &good).unwrap();
        }
    }

    #[test]
    fn a_file_whose_sequence_numbers_are_out_of_order_is_corrupt() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.enqueue(add("i2", "b@x.com"), t(0)).unwrap();
        s.enqueue(add("i3", "c@x.com"), t(0)).unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        let good = std::fs::read_to_string(&path).unwrap();
        // Swap i1 and i3's sequence numbers: ids unique, all below next_seq, not ascending.
        let bad = good
            .replacen("\"seq\":1,", "\"seq\":9,", 1)
            .replacen("\"seq\":3,", "\"seq\":1,", 1)
            .replacen("\"seq\":9,", "\"seq\":3,", 1);
        assert_ne!(bad, good);
        std::fs::write(&path, &bad).unwrap();
        let (_, outcome) = open(dir.path(), t(0));
        assert!(matches!(outcome, OpenOutcome::Quarantined(_)));
    }

    #[test]
    fn an_oversize_file_is_quarantined_without_being_parsed() {
        let dir = tempdir().unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        // Valid JSON, padded past the cap: refused on size alone.
        let mut big = br#"{"version":1,"next_seq":1,"intents":[]}"#.to_vec();
        big.resize((MAX_FILE_BYTES + 1) as usize, b' ');
        std::fs::write(&path, &big).unwrap();
        let (_, outcome) = open(dir.path(), t(0));
        assert!(matches!(outcome, OpenOutcome::Quarantined(_)));
        // The same file exactly at the cap is read.
        big.truncate(MAX_FILE_BYTES as usize);
        std::fs::write(&path, &big).unwrap();
        let (_, outcome) = open(dir.path(), t(0));
        assert_eq!(outcome, OpenOutcome::Loaded);
    }

    #[test]
    fn a_newer_format_is_refused_and_left_untouched() {
        let dir = tempdir().unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        let newer = br#"{"version":2,"anything":true}"#;
        std::fs::write(&path, newer).unwrap();
        let err = IntentStore::open(dir.path(), "uid-1", "db-1", t(0)).unwrap_err();
        assert_eq!(err, IntentError::UnsupportedVersion { found: 2 });
        assert_eq!(std::fs::read(&path).unwrap(), newer);
        assert!(!corrupt_path(&path).exists());
    }

    #[test]
    fn a_second_quarantine_replaces_the_first() {
        let dir = tempdir().unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        std::fs::write(&path, b"first").unwrap();
        open(dir.path(), t(0));
        std::fs::write(&path, b"second").unwrap();
        open(dir.path(), t(0));
        assert_eq!(std::fs::read(corrupt_path(&path)).unwrap(), b"second");
    }

    #[test]
    fn each_user_and_database_has_its_own_file() {
        let dir = tempdir().unwrap();
        let (mut a, _) = IntentStore::open(dir.path(), "uid-1", "db-1", t(0)).unwrap();
        let (b, _) = IntentStore::open(dir.path(), "uid-2", "db-1", t(0)).unwrap();
        let (c, _) = IntentStore::open(dir.path(), "uid-1", "db-2", t(0)).unwrap();
        a.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        assert!(b.list().is_empty() && c.list().is_empty());
        let (b2, _) = IntentStore::open(dir.path(), "uid-2", "db-1", t(0)).unwrap();
        assert!(b2.list().is_empty());
    }

    #[test]
    fn unsafe_path_parts_are_refused() {
        let dir = tempdir().unwrap();
        for (u, d) in [
            ("", "db"),
            ("u", ""),
            ("../x", "db"),
            ("u", "a/b"),
            ("u", "a\\b"),
            (".", "db"),
            ("u", ".."),
        ] {
            assert!(
                matches!(
                    IntentStore::open(dir.path(), u, d, t(0)),
                    Err(IntentError::Invalid(_))
                ),
                "{u:?} {d:?}"
            );
        }
    }

    #[test]
    fn discard_removes_the_file_and_any_quarantined_copy() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        std::fs::write(corrupt_path(&path), b"old").unwrap();
        discard_file(dir.path(), "uid-1", "db-1").unwrap();
        assert!(!path.exists() && !corrupt_path(&path).exists());
        // Absent is success, and another user's file is untouched.
        discard_file(dir.path(), "uid-1", "db-1").unwrap();
        let (mut other, _) = IntentStore::open(dir.path(), "uid-2", "db-1", t(0)).unwrap();
        other.enqueue(add("i9", "z@x.com"), t(0)).unwrap();
        discard_file(dir.path(), "uid-1", "db-1").unwrap();
        assert!(intents_path(dir.path(), "uid-2", "db-1").unwrap().exists());
    }

    #[test]
    fn the_target_fields_must_fit_the_kind() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let mk = |kind, addr: Option<&str>, pid: Option<&str>, role: Option<&str>| NewIntent {
            intent_id: "x".into(),
            kind,
            target_address: addr.map(Into::into),
            target_person_id: pid.map(Into::into),
            role: role.map(Into::into),
            author_uid: "uid-1".into(),
            schema: "tenant_a".into(),
            base: None,
        };
        use IntentKind::*;
        let bad = [
            mk(AddPerson, None, None, Some("member")),
            mk(AddPerson, Some("a@x.com"), None, None),
            mk(RemovePerson, Some("a@x.com"), None, Some("admin")),
            mk(RemovePersonById, Some("a@x.com"), Some("p1"), None),
            mk(RemovePersonById, None, None, None),
            mk(SetTenantRole, None, Some("p1"), None),
            mk(RemoveFromTenant, None, None, None),
            mk(LeaveTenant, None, Some("p1"), None),
            mk(AddPerson, Some("  "), None, Some("member")),
            mk(
                AddPerson,
                Some(&"a".repeat(MAX_ADDRESS_LEN + 1)),
                None,
                Some("member"),
            ),
        ];
        for n in bad {
            assert!(
                matches!(s.enqueue(n.clone(), t(0)), Err(IntentError::Invalid(_))),
                "{n:?}"
            );
        }
        let good = [
            mk(AddPerson, Some("a@x.com"), None, Some("member")),
            mk(SetTenantRole, None, Some("p1"), Some("admin")),
        ];
        for (k, mut n) in good.into_iter().enumerate() {
            n.intent_id = format!("g{k}");
            s.enqueue(n, t(0)).unwrap();
        }
        let mut blank_id = mk(LeaveTenant, None, None, None);
        blank_id.intent_id = " ".into();
        assert!(s.enqueue(blank_id, t(0)).is_err());
        let mut no_author = mk(LeaveTenant, None, None, None);
        no_author.author_uid = String::new();
        assert!(s.enqueue(no_author, t(0)).is_err());
        let mut no_schema = mk(LeaveTenant, None, None, None);
        no_schema.schema = String::new();
        assert!(s.enqueue(no_schema, t(0)).is_err());
    }

    #[test]
    fn a_long_cloud_message_is_truncated() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let mut r = refused(t(1));
        r.message = Some("é".repeat(MAX_MESSAGE_LEN + 50));
        let done = s
            .transition("i1", IntentState::Refused, Some(r), t(1))
            .unwrap();
        assert_eq!(
            done.result.unwrap().message.unwrap().chars().count(),
            MAX_MESSAGE_LEN
        );
    }

    #[test]
    fn debug_output_never_carries_an_address_or_message() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let (i, _) = s.enqueue(add("i1", "secret@example.com"), t(0)).unwrap();
        let done = s
            .transition("i1", IntentState::Refused, Some(refused(t(1))), t(1))
            .unwrap();
        let mut shown = format!("{i:?} {done:?} {s:?} {:?}", add("i2", "secret@example.com"));
        shown.push_str(&format!("{:?}", done.result));
        assert!(!shown.contains("secret@example.com"), "{shown}");
        assert!(!shown.contains("bob@example.com"), "{shown}");
    }
}
