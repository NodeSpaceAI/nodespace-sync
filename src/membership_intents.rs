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
//! `membership-intents-{user}.{database}.json` in the Sync state root, one per signed-in
//! user and database. `user` and `database` are restricted to `[A-Za-z0-9_-]`, at most 64
//! bytes each (they are UUID-like ids), so the `.` between them cannot occur inside either
//! and two (user, database) pairs never share a name. The body repeats both ids; a file
//! whose ids differ from the ones it was opened for (renamed or copied) is quarantined.
//! It holds a format version, the ids, the next sequence number and the records, and is
//! written atomically (temp file `membership-intents-tmp-{user}.{database}.*.tmp` in the same
//! directory, fsync, rename, fsync of the directory) with mode `0600` on unix.
//!
//! The file is never larger than [`MAX_FILE_BYTES`]: a write that would exceed it is
//! refused before anything is written, so the store never produces a file it would
//! itself quarantine on the next open.
//!
//! On open, the store (a) removes stale temp files of its own name (left by a crash
//! between create and rename), (b) tightens an existing file to `0600` (unix), (c) removes
//! a quarantined `.corrupt` copy older than [`RETENTION`] (the quarantine stamps the copy's
//! modification time with the time of the quarantine), and (d) purges finished intents.
//!
//! A file that cannot be read back (invalid JSON, over [`MAX_FILE_BYTES`], ids that do not
//! match, duplicate intent ids, a sequence number out of order or at or beyond `next_seq`,
//! a record that fails validation) is moved aside to `<file>.corrupt` (replacing an
//! earlier one) and the queue starts empty; [`OpenOutcome::Quarantined`] says so, so the
//! caller can show a notice. A file written by a NEWER format is refused and left
//! untouched: renaming it would destroy data an upgraded daemon could read.
//!
//! If the rename succeeded but only the directory fsync failed, the new state IS on disk
//! (the rename is atomic and visible), so the store adopts it and logs a warning without
//! any address. Any failure before the rename leaves memory and disk unchanged.
//!
//! # Caps and retention
//!
//! At most [`MAX_OPEN_INTENTS`] intents that are not finished (`Pending`, `Sending`,
//! `NeedsConfirmation`); an enqueue beyond that is refused with
//! [`IntentError::QueueFull`]. Finished intents are kept for [`RETENTION`] (30 days) and
//! at most [`MAX_FINISHED_INTENTS`] of them (the earliest finished dropped first). Both
//! rules run on open and on every move to a finished state. The third party's address is
//! dropped from a finished intent as soon as its result has been shown
//! ([`IntentStore::mark_result_shown`]), together with the cloud's message text (which can
//! echo the address); it is otherwise dropped with the record.
//!
//! A single writer per (user, database) is assumed: the daemon holds one store per pair.
//! A second process opening the same store would sweep a live temp file of the first.
//!
//! # Logging
//!
//! [`Intent`]'s `Debug` omits the address. Callers must not log addresses either.
//!
//! # Requirements this store leaves to the replay stage
//!
//! - `call_membership_rpc` returns `(u16, String)`: it swallows a body-read error and
//!   does not expose `Retry-After`. Replay needs a variant that returns the header and
//!   treats a failed body read as transient.
//! - `membership_call_for_schema` must call
//!   [`crate::membership_answer::classify_membership_answer`] (it still folds every
//!   unnamed answer into INTERNAL).
//! - "only the owner may add a tenant admin" carries the `access_refused` hint, so it
//!   classifies as a standing refusal although it refuses only that intent (spec 2.6).
//!   Replay must therefore NOT pause the whole queue on a standing refusal by itself: it
//!   re-reads the workspace status first and pauses only if that shows the account lost
//!   its standing.
//! - `attempts` counts sends started; `retries` counts recorded failed attempts
//!   ([`IntentStore::record_attempt_result`]) and is what the 24-attempt cap uses.

use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::membership_answer::MembershipAnswer;
use crate::private_file::{path_part_ok, WriteOutcome};

/// The format version this code writes and reads.
pub const FORMAT_VERSION: u32 = 1;
/// Intents that are not finished, at most, per (user, database).
pub const MAX_OPEN_INTENTS: usize = 50;
/// Finished intents kept for the history, at most.
pub const MAX_FINISHED_INTENTS: usize = 100;
/// How long a finished intent (and a quarantined copy) is kept.
pub const RETENTION: Duration = Duration::days(30);
/// A file larger than this is not read (it is quarantined) and is never written.
pub const MAX_FILE_BYTES: u64 = 1024 * 1024;
/// Longest accepted address (RFC 5321 path limit).
pub const MAX_ADDRESS_LEN: usize = 320;
/// Longest accepted id, role, person id, code, hint, outcome or error kind.
pub const MAX_FIELD_LEN: usize = 128;
/// Longest user or database id in a file name.
pub use crate::private_file::MAX_PATH_PART_LEN;
/// The error kind recorded for an answer the classifier did not recognise.
pub const ERROR_KIND_UNCLASSIFIED: &str = "unclassified";
/// Longest stored cloud message (characters).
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

/// Where an intent is in its life. `Pending`, `Sending` and `NeedsConfirmation` are open;
/// the rest are finished. "Already in effect" is `Applied` with
/// [`IntentResult::outcome`] set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentState {
    /// Recorded, not yet sent.
    Pending,
    /// Persisted just before a send; after a restart the outcome is unknown.
    Sending,
    /// Held until the author confirms or discards: older than the age limit, the target
    /// changed since it was asked, an earlier intent on the same subject was refused, or
    /// the attempts ran out on an unrecognised answer. Not sent while in this state.
    NeedsConfirmation,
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
        !matches!(
            self,
            Self::Pending | Self::Sending | Self::NeedsConfirmation
        )
    }

    /// Whether `self -> to` is a legal move. Moving to the state an intent is already in
    /// is not a transition (see [`IntentStore::transition`]).
    pub fn can_move_to(self, to: Self) -> bool {
        use IntentState::*;
        match self {
            Pending => matches!(
                to,
                Sending | NeedsConfirmation | Applied | Refused | Cancelled | Expired
            ),
            // No cancel while it is being sent; an unknown outcome returns to Pending;
            // attempts spent on an unrecognised answer hold it for the author.
            Sending => matches!(to, Pending | NeedsConfirmation | Applied | Refused),
            // Confirm returns it to Pending; the author may discard it; a refusal found
            // while it waited, or the age gate, finishes it.
            NeedsConfirmation => matches!(to, Pending | Cancelled | Expired | Refused),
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
    /// The author's person id in the workspace, when known.
    #[serde(default)]
    pub author_person_id: Option<String>,
    /// The target's person id when it was known as the change was recorded (an add or a
    /// removal by address for someone the cached list already showed). It lets two changes
    /// about the same person be recognised as such although one names the address and the
    /// other the person id.
    #[serde(default)]
    pub subject_person_id: Option<String>,
    /// The tenant schema it was queued for. Replay only targets this schema.
    pub schema: String,
    pub base: Option<IntentBase>,
    /// Display only; never used for ordering.
    pub created_at: DateTime<Utc>,
    pub state: IntentState,
    /// Sends started (incremented on each move to `Sending`).
    pub attempts: u32,
    /// Failed attempts recorded by [`IntentStore::record_attempt_result`]; the replay's
    /// attempt cap counts these.
    #[serde(default)]
    pub retries: u32,
    /// How many of those answers were not recognised ([`ERROR_KIND_UNCLASSIFIED`]); the cap
    /// before the author is asked counts these alone.
    #[serde(default)]
    pub unclassified: u32,
    pub sent_at: Option<DateTime<Utc>>,
    /// Earliest time the next attempt may start (backoff), when one is set.
    #[serde(default)]
    pub next_attempt_at: Option<DateTime<Utc>>,
    /// A short token naming why the last attempt did not finish it (for example
    /// `transient`, `auth_expired`, `unclassified`).
    #[serde(default)]
    pub last_error_kind: Option<String>,
    /// When the author confirmed an intent that was held for confirmation. A confirmed
    /// intent skips the age gate and the stale-state compare: the author has seen them.
    #[serde(default)]
    pub confirmed_at: Option<DateTime<Utc>>,
    pub result: Option<IntentResult>,
    pub finished_at: Option<DateTime<Utc>>,
    /// When the person was shown the result (the address is blanked then).
    pub result_shown_at: Option<DateTime<Utc>>,
    /// The address as the cloud normalised it, when it answered an add or a removal. Dropped
    /// with the address once the result has been shown.
    #[serde(default)]
    pub cloud_email: Option<String>,
    /// The person node id the cloud answered with.
    #[serde(default)]
    pub cloud_person_id: Option<String>,
}

impl Intent {
    /// What this intent is about: the address (lowercased) and the person id, whichever it
    /// has (a person id is `target_person_id`, else the `subject_person_id` known when it
    /// was recorded). Two intents with a key in common concern the same person, which the
    /// dependency, wait and collapse logic of replay needs. Empty for an intent with no
    /// subject (leave) or whose address was blanked and that never had a person id.
    pub fn subject_keys(&self) -> Vec<String> {
        subject_keys_of(
            self.target_address.as_deref(),
            self.target_person_id
                .as_deref()
                .or(self.subject_person_id.as_deref()),
        )
    }
}

/// The keys for a target: its address (trimmed, lowercased) and its person id.
pub(crate) fn subject_keys_of(address: Option<&str>, person_id: Option<&str>) -> Vec<String> {
    let mut keys = Vec::new();
    if let Some(a) = address {
        keys.push(format!("address:{}", a.trim().to_lowercase()));
    }
    if let Some(p) = person_id {
        keys.push(format!("person:{p}"));
    }
    keys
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
            .field("retries", &self.retries)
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
    pub author_person_id: Option<String>,
    /// See [`Intent::subject_person_id`].
    pub subject_person_id: Option<String>,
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
    user_id: String,
    database_id: String,
    next_seq: u64,
    intents: Vec<Intent>,
}

fn check_parts(user_id: &str, db_id: &str) -> Result<(), IntentError> {
    for (what, v) in [("user id", user_id), ("database id", db_id)] {
        if !path_part_ok(v) {
            return Err(IntentError::Invalid(format!(
                "{what} is not a safe file name part"
            )));
        }
    }
    Ok(())
}

/// Path of the intent file for a user and database under `state_root`.
pub fn intents_path(state_root: &Path, user_id: &str, db_id: &str) -> Result<PathBuf, IntentError> {
    check_parts(user_id, db_id)?;
    Ok(state_root.join(format!("membership-intents-{user_id}.{db_id}.json")))
}

/// The prefix of this store's temp files. It ends in `.` and the database id cannot
/// contain one. It can still be a prefix of another store's MAIN file name (see
/// [`sweep_temp_files`]), so a name is a temp file only if it also ends in `.tmp`.
fn temp_prefix(user_id: &str, db_id: &str) -> String {
    format!("membership-intents-tmp-{user_id}.{db_id}.")
}

/// Remove this store's stale temp files (a crash between create and rename leaves one).
fn sweep_temp_files(state_root: &Path, user_id: &str, db_id: &str) -> Result<(), IntentError> {
    crate::private_file::sweep_temp(state_root, &temp_prefix(user_id, db_id)).map_err(|e| io(&e))
}

/// Delete the intent file, its quarantined copy and its stale temp files (unbind, removal,
/// sign-out-and-unbind). Absent is success.
pub fn discard_file(state_root: &Path, user_id: &str, db_id: &str) -> Result<(), IntentError> {
    let path = intents_path(state_root, user_id, db_id)?;
    for p in [path.clone(), corrupt_path(&path)] {
        match std::fs::remove_file(&p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(&e)),
        }
    }
    sweep_temp_files(state_root, user_id, db_id)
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
/// in-memory state unchanged when the write fails before the rename.
#[derive(Debug)]
pub struct IntentStore {
    path: PathBuf,
    user_id: String,
    database_id: String,
    next_seq: u64,
    intents: Vec<Intent>,
}

impl IntentStore {
    /// Open (or start) the store for a user and database (see the module doc for what open
    /// does besides reading the file). Finished intents past their retention are purged
    /// and the purge persisted.
    pub fn open(
        state_root: &Path,
        user_id: &str,
        db_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(Self, OpenOutcome), IntentError> {
        let path = intents_path(state_root, user_id, db_id)?;
        sweep_temp_files(state_root, user_id, db_id)?;
        drop_old_quarantine(&path, now)?;
        let empty = |path: PathBuf| Self {
            path,
            user_id: user_id.to_string(),
            database_id: db_id.to_string(),
            next_seq: 1,
            intents: Vec::new(),
        };
        let (mut store, outcome) = match read_file(&path, user_id, db_id) {
            Ok(None) => (empty(path), OpenOutcome::Fresh),
            Ok(Some(body)) => (
                Self {
                    path,
                    user_id: body.user_id,
                    database_id: body.database_id,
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
                stamp_modified(&aside, now);
                (empty(path), OpenOutcome::Quarantined(aside))
            }
        };
        store.purge(now)?;
        Ok((store, outcome))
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
    /// the store (open or finished) and the SAME change returns the existing intent and
    /// changes nothing; the same id for a DIFFERENT change (kind, role, person id, author,
    /// schema, or the address while it is still held) is refused. The returned flag is
    /// true when a record was created.
    pub fn enqueue(
        &mut self,
        new: NewIntent,
        now: DateTime<Utc>,
    ) -> Result<(Intent, bool), IntentError> {
        if let Some(existing) = self.get(&new.intent_id) {
            return if same_change(existing, &new) {
                Ok((existing.clone(), false))
            } else {
                Err(IntentError::Invalid(
                    "intent id already used for a different change".into(),
                ))
            };
        }
        let mut next = self.snapshot();
        let intent = next.add_intent(new, now, IntentState::Pending)?;
        self.commit(next)?;
        Ok((intent, true))
    }

    /// A later change replaces an unsent earlier one, in ONE write: the earlier change is
    /// cancelled and `new` recorded, or neither happens (a `new` that is invalid, or that the
    /// queue cannot hold, leaves the earlier change as it was). Returns the new intent.
    pub fn replace_unsent(
        &mut self,
        cancel_id: &str,
        new: NewIntent,
        now: DateTime<Utc>,
    ) -> Result<Intent, IntentError> {
        let mut next = self.snapshot();
        cancel_in(&mut next, cancel_id, now)?;
        let intent = next.add_intent(new, now, IntentState::Pending)?;
        self.commit(next)?;
        Ok(intent)
    }

    /// "Add X" then "remove X" before the add was sent: nothing ever reaches the cloud. In ONE
    /// write the add is cancelled and the removal is recorded as already cancelled, so a
    /// retry of the removal's own key finds it. Returns the cancelled removal.
    pub fn cancel_pair(
        &mut self,
        cancel_id: &str,
        new: NewIntent,
        now: DateTime<Utc>,
    ) -> Result<Intent, IntentError> {
        let mut next = self.snapshot();
        cancel_in(&mut next, cancel_id, now)?;
        let intent = next.add_intent(new, now, IntentState::Cancelled)?;
        self.commit(next)?;
        Ok(intent)
    }

    /// Record what the cloud answered with for an add or a removal: the address it
    /// normalised and the person node id. Refused for a finished intent whose result was seen.
    pub fn record_cloud_identity(
        &mut self,
        intent_id: &str,
        email: Option<&str>,
        person_id: Option<&str>,
    ) -> Result<(), IntentError> {
        let cur = self.get(intent_id).ok_or(IntentError::NotFound)?;
        if cur.result_shown_at.is_some() {
            return Ok(());
        }
        let mut next = self.snapshot();
        let rec = next
            .intents
            .iter_mut()
            .find(|i| i.intent_id == intent_id)
            .ok_or(IntentError::NotFound)?;
        let keep = |v: Option<&str>| {
            v.filter(|t| field_ok(t) || address_ok(t))
                .map(|t| t.chars().take(MAX_ADDRESS_LEN).collect::<String>())
        };
        rec.cloud_email = keep(email);
        rec.cloud_person_id = keep(person_id).filter(|t| t.len() <= MAX_FIELD_LEN);
        self.commit(next)
    }

    /// Move an intent to `to`, persisting before returning.
    ///
    /// - Moving to the state it is already in is a no-op returning the intent, never
    ///   overwriting the recorded result (a repeated report of the same outcome).
    /// - `Pending -> Sending` counts an attempt and stamps `sent_at`.
    /// - A move to a finished state stamps `finished_at`, records `result`, and applies
    ///   the retention rules in the same write.
    /// - A move that leaves the intent open records `result` when given, so the last
    ///   answer stays visible.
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
            rec.result = result.map(clamp_result);
        }
        if to.is_finished() {
            rec.finished_at = Some(now);
            rec.next_attempt_at = None;
        }
        let out = rec.clone();
        if to.is_finished() {
            apply_retention(&mut next.intents, now, Some(intent_id));
        }
        self.commit(next)?;
        Ok(out)
    }

    /// Take back a send that never went out: `Sending` returns to `Pending` and the attempt
    /// that was counted when it started is not counted. Refused for any other state.
    pub fn unsend(&mut self, intent_id: &str) -> Result<Intent, IntentError> {
        let cur = self.get(intent_id).ok_or(IntentError::NotFound)?;
        if cur.state != IntentState::Sending {
            return Err(IntentError::IllegalTransition {
                from: cur.state,
                to: IntentState::Pending,
            });
        }
        let mut next = self.snapshot();
        let rec = next
            .intents
            .iter_mut()
            .find(|i| i.intent_id == intent_id)
            .ok_or(IntentError::NotFound)?;
        rec.state = IntentState::Pending;
        rec.attempts = rec.attempts.saturating_sub(1);
        rec.sent_at = None;
        let out = rec.clone();
        self.commit(next)?;
        Ok(out)
    }

    /// Drop every record (open and finished) made by `author_uid` for `schema`, and persist.
    /// Used when the account is removed from the workspace: its queued changes can never be
    /// sent and are not shown again. Returns how many records were dropped.
    pub fn discard_for(&mut self, schema: &str, author_uid: &str) -> Result<usize, IntentError> {
        let before = self.intents.len();
        let mut next = self.snapshot();
        next.intents
            .retain(|i| !(i.schema == schema && i.author_uid == author_uid));
        let dropped = before - next.intents.len();
        if dropped > 0 {
            self.commit(next)?;
        }
        Ok(dropped)
    }

    /// Hold an open intent for the author's confirmation, recording why (a short token such
    /// as `too_old`). Unlike a failed attempt this does not count as a retry. A held intent
    /// stays held (a repeated hold is a no-op that keeps the first reason).
    pub fn hold(&mut self, intent_id: &str, reason: &str) -> Result<Intent, IntentError> {
        if !field_ok(reason) {
            return Err(IntentError::Invalid(
                "hold reason is empty or too long".into(),
            ));
        }
        let cur = self.get(intent_id).ok_or(IntentError::NotFound)?;
        if cur.state == IntentState::NeedsConfirmation {
            return Ok(cur.clone());
        }
        if !cur.state.can_move_to(IntentState::NeedsConfirmation) {
            return Err(IntentError::IllegalTransition {
                from: cur.state,
                to: IntentState::NeedsConfirmation,
            });
        }
        let mut next = self.snapshot();
        let rec = next
            .intents
            .iter_mut()
            .find(|i| i.intent_id == intent_id)
            .ok_or(IntentError::NotFound)?;
        rec.state = IntentState::NeedsConfirmation;
        rec.last_error_kind = Some(reason.to_string());
        rec.next_attempt_at = None;
        let out = rec.clone();
        self.commit(next)?;
        Ok(out)
    }

    /// The author confirms an intent held in `NeedsConfirmation` ("send anyway"): it
    /// returns to `Pending` with `confirmed_at` set. Refused for any other state.
    pub fn confirm(&mut self, intent_id: &str, now: DateTime<Utc>) -> Result<Intent, IntentError> {
        let cur = self.get(intent_id).ok_or(IntentError::NotFound)?;
        if cur.state != IntentState::NeedsConfirmation {
            return Err(IntentError::Invalid(
                "only a change that is waiting for confirmation can be confirmed".into(),
            ));
        }
        let mut next = self.snapshot();
        let rec = next
            .intents
            .iter_mut()
            .find(|i| i.intent_id == intent_id)
            .ok_or(IntentError::NotFound)?;
        rec.state = IntentState::Pending;
        rec.confirmed_at = Some(now);
        // The author gets a full allowance of retries again.
        rec.retries = 0;
        rec.unclassified = 0;
        rec.next_attempt_at = None;
        let out = rec.clone();
        self.commit(next)?;
        Ok(out)
    }

    /// Record a failed attempt on an OPEN intent without changing its state: the answer
    /// (`result`), one more retry, the earliest time the next attempt may start and a
    /// short error-kind token. Refused for a finished intent.
    pub fn record_attempt_result(
        &mut self,
        intent_id: &str,
        result: IntentResult,
        next_attempt_at: Option<DateTime<Utc>>,
        last_error_kind: Option<&str>,
    ) -> Result<Intent, IntentError> {
        let cur = self.get(intent_id).ok_or(IntentError::NotFound)?;
        if cur.state.is_finished() {
            return Err(IntentError::Invalid(
                "an attempt cannot be recorded on a finished intent".into(),
            ));
        }
        if let Some(k) = last_error_kind {
            if !field_ok(k) {
                return Err(IntentError::Invalid(
                    "error kind is empty or too long".into(),
                ));
            }
        }
        let mut next = self.snapshot();
        let rec = next
            .intents
            .iter_mut()
            .find(|i| i.intent_id == intent_id)
            .ok_or(IntentError::NotFound)?;
        rec.result = Some(clamp_result(result));
        rec.retries = rec.retries.saturating_add(1);
        if last_error_kind == Some(ERROR_KIND_UNCLASSIFIED) {
            rec.unclassified = rec.unclassified.saturating_add(1);
        }
        rec.next_attempt_at = next_attempt_at;
        rec.last_error_kind = last_error_kind.map(str::to_string);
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
        rec.cloud_email = None;
        if let Some(r) = rec.result.as_mut() {
            r.message = None;
        }
        let out = rec.clone();
        self.commit(next)?;
        Ok(out)
    }

    /// Drop finished intents older than [`RETENTION`], then the earliest finished beyond
    /// [`MAX_FINISHED_INTENTS`]. Open intents are never purged. Persists only on change.
    /// Returns how many records were dropped.
    pub fn purge(&mut self, now: DateTime<Utc>) -> Result<usize, IntentError> {
        let mut next = self.snapshot();
        let dropped = apply_retention(&mut next.intents, now, None);
        if dropped > 0 {
            self.commit(next)?;
        }
        Ok(dropped)
    }

    fn snapshot(&self) -> Self {
        Self {
            path: self.path.clone(),
            user_id: self.user_id.clone(),
            database_id: self.database_id.clone(),
            next_seq: self.next_seq,
            intents: self.intents.clone(),
        }
    }

    /// Persist `next`, and only then adopt it.
    fn commit(&mut self, next: Self) -> Result<(), IntentError> {
        self.commit_via(next, write_private_atomic)
    }

    fn commit_via(
        &mut self,
        next: Self,
        write: impl FnOnce(&Path, &[u8], &str, &str) -> std::io::Result<WriteOutcome>,
    ) -> Result<(), IntentError> {
        let body = FileBody {
            version: FORMAT_VERSION,
            user_id: next.user_id.clone(),
            database_id: next.database_id.clone(),
            next_seq: next.next_seq,
            intents: next.intents.clone(),
        };
        let bytes = serde_json::to_vec(&body).map_err(|e| IntentError::Io(e.to_string()))?;
        if bytes.len() as u64 > MAX_FILE_BYTES {
            return Err(IntentError::Invalid(
                "the queue is too large to store; finish or cancel some changes".into(),
            ));
        }
        match write(&self.path, &bytes, &next.user_id, &next.database_id) {
            Ok(WriteOutcome::Durable) => {}
            Ok(WriteOutcome::DirectorySyncFailed) => {
                // The rename happened: disk now holds the new state, so memory must too.
                tracing::warn!("membership intent store: directory fsync failed after rename");
            }
            Err(e) => return Err(io(&e)),
        }
        self.next_seq = next.next_seq;
        self.intents = next.intents;
        Ok(())
    }
}

/// Drop finished intents past retention, then the earliest-finished beyond the cap.
/// Returns how many were dropped.
fn apply_retention(intents: &mut Vec<Intent>, now: DateTime<Utc>, keep: Option<&str>) -> usize {
    let before = intents.len();
    let cutoff = now - RETENTION;
    intents.retain(|i| match (i.state.is_finished(), i.finished_at) {
        (false, _) => true,
        (true, Some(at)) => at > cutoff,
        // A finished record with no stamp cannot be aged: keep it for the cap.
        (true, None) => true,
    });
    let finished = intents.iter().filter(|i| i.state.is_finished()).count();
    if finished > MAX_FINISHED_INTENTS {
        let mut order: Vec<(DateTime<Utc>, u64)> = intents
            .iter()
            .filter(|i| i.state.is_finished() && Some(i.intent_id.as_str()) != keep)
            .map(|i| (i.finished_at.unwrap_or(DateTime::<Utc>::MIN_UTC), i.seq))
            .collect();
        order.sort();
        let doomed: HashSet<u64> = order
            .into_iter()
            .take(finished - MAX_FINISHED_INTENTS)
            .map(|(_, seq)| seq)
            .collect();
        intents.retain(|i| !doomed.contains(&i.seq));
    }
    before - intents.len()
}

/// Whether `new` asks for the very change `existing` records. The address is compared
/// only while the record still holds it (it is blanked after its result was shown).
fn same_change(existing: &Intent, new: &NewIntent) -> bool {
    let address_same = match &existing.target_address {
        Some(a) => new.target_address.as_deref().map(str::trim) == Some(a.as_str()),
        None => true,
    };
    existing.kind == new.kind
        && existing.role == new.role
        && existing.target_person_id == new.target_person_id
        && existing.author_uid == new.author_uid
        && existing.schema == new.schema
        && address_same
}

/// Cancel the open, never-attempted intent `id` inside `next` (the caller commits).
fn cancel_in(next: &mut IntentStore, id: &str, now: DateTime<Utc>) -> Result<(), IntentError> {
    let rec = next
        .intents
        .iter_mut()
        .find(|i| i.intent_id == id)
        .ok_or(IntentError::NotFound)?;
    if !rec.state.can_move_to(IntentState::Cancelled) {
        return Err(IntentError::IllegalTransition {
            from: rec.state,
            to: IntentState::Cancelled,
        });
    }
    rec.state = IntentState::Cancelled;
    rec.finished_at = Some(now);
    rec.next_attempt_at = None;
    Ok(())
}

impl IntentStore {
    /// Build `new` as a record in `state` and add it to this (snapshot) store: validation, the
    /// open-intent cap and the sequence number, nothing written.
    fn add_intent(
        &mut self,
        new: NewIntent,
        now: DateTime<Utc>,
        state: IntentState,
    ) -> Result<Intent, IntentError> {
        if self.get(&new.intent_id).is_some() {
            return Err(IntentError::Invalid(
                "intent id already used for a different change".into(),
            ));
        }
        validate_new(&new)?;
        if !state.is_finished() && self.open_count() >= MAX_OPEN_INTENTS {
            return Err(IntentError::QueueFull {
                cap: MAX_OPEN_INTENTS,
            });
        }
        let seq = self.next_seq;
        self.next_seq = seq
            .checked_add(1)
            .ok_or_else(|| IntentError::Invalid("sequence numbers are exhausted".into()))?;
        let intent = Intent {
            intent_id: new.intent_id,
            seq,
            kind: new.kind,
            target_address: new.target_address.map(|a| a.trim().to_string()),
            target_person_id: new.target_person_id,
            role: new.role,
            author_uid: new.author_uid,
            author_person_id: new.author_person_id,
            subject_person_id: new.subject_person_id,
            schema: new.schema,
            base: new.base,
            created_at: now,
            state,
            attempts: 0,
            retries: 0,
            unclassified: 0,
            sent_at: None,
            next_attempt_at: None,
            last_error_kind: None,
            confirmed_at: None,
            result: None,
            finished_at: state.is_finished().then_some(now),
            result_shown_at: None,
            cloud_email: None,
            cloud_person_id: None,
        };
        self.intents.push(intent.clone());
        Ok(intent)
    }
}

fn clamp_chars(s: &mut String, max: usize) {
    if s.chars().count() > max {
        *s = s.chars().take(max).collect();
    }
}

fn clamp_result(mut r: IntentResult) -> IntentResult {
    for f in [&mut r.outcome, &mut r.code, &mut r.hint]
        .into_iter()
        .flatten()
    {
        clamp_chars(f, MAX_FIELD_LEN);
    }
    if let Some(m) = r.message.as_mut() {
        clamp_chars(m, MAX_MESSAGE_LEN);
    }
    r
}

fn clean(v: &str) -> bool {
    !v.chars().any(char::is_control)
}

/// A non-empty, bounded, control-free text field.
fn field_ok(v: &str) -> bool {
    !v.trim().is_empty() && v.len() <= MAX_FIELD_LEN && clean(v)
}

fn address_ok(a: &str) -> bool {
    let a = a.trim();
    !a.is_empty() && a.len() <= MAX_ADDRESS_LEN && clean(a)
}

fn validate_base(base: &Option<IntentBase>) -> Result<(), IntentError> {
    if let Some(b) = base {
        if !field_ok(&b.status) || b.role.as_deref().is_some_and(|r| !field_ok(r)) {
            return Err(IntentError::Invalid(
                "base status or role is empty, too long or has control characters".into(),
            ));
        }
    }
    Ok(())
}

/// The identifying fields of an intent, borrowed, for validation.
struct Parts<'a> {
    intent_id: &'a str,
    author_uid: &'a str,
    author_person_id: Option<&'a str>,
    subject_person_id: Option<&'a str>,
    schema: &'a str,
    role: Option<&'a str>,
    person_id: Option<&'a str>,
    address: Option<&'a str>,
    base: &'a Option<IntentBase>,
}

/// Syntax of the identifying fields (not the kind's shape).
fn validate_fields(p: &Parts<'_>) -> Result<(), IntentError> {
    let bad = |m: &str| Err(IntentError::Invalid(m.to_string()));
    if !field_ok(p.intent_id) {
        return bad("intent id is empty, too long or has control characters");
    }
    if !field_ok(p.author_uid) || !field_ok(p.schema) {
        return bad("author and schema are required");
    }
    for v in [p.role, p.person_id, p.author_person_id, p.subject_person_id]
        .into_iter()
        .flatten()
    {
        if !field_ok(v) {
            return bad("role or person id is empty, too long or has control characters");
        }
    }
    if p.address.is_some_and(|a| !address_ok(a)) {
        return bad("address is empty, too long or has control characters");
    }
    validate_base(p.base)
}

/// Which target fields the kind takes.
fn shape_ok(kind: IntentKind, has_addr: bool, has_pid: bool, has_role: bool) -> bool {
    match kind {
        IntentKind::AddPerson => has_addr && !has_pid && has_role,
        IntentKind::RemovePerson => has_addr && !has_pid && !has_role,
        IntentKind::RemovePersonById | IntentKind::RemoveFromTenant => {
            has_pid && !has_addr && !has_role
        }
        IntentKind::SetTenantRole => has_pid && !has_addr && has_role,
        IntentKind::LeaveTenant => !has_pid && !has_addr && !has_role,
    }
}

fn validate_new(new: &NewIntent) -> Result<(), IntentError> {
    validate_fields(&Parts {
        intent_id: &new.intent_id,
        author_uid: &new.author_uid,
        author_person_id: new.author_person_id.as_deref(),
        subject_person_id: new.subject_person_id.as_deref(),
        schema: &new.schema,
        role: new.role.as_deref(),
        person_id: new.target_person_id.as_deref(),
        address: new.target_address.as_deref(),
        base: &new.base,
    })?;
    if !shape_ok(
        new.kind,
        new.target_address.is_some(),
        new.target_person_id.is_some(),
        new.role.is_some(),
    ) {
        return Err(IntentError::Invalid(
            "the target fields do not fit the kind of intent".into(),
        ));
    }
    Ok(())
}

/// Validate a record read back from disk. A finished intent whose address was blanked
/// legitimately lacks the address its kind takes, so the shape is checked only while the
/// address is held.
fn validate_loaded(i: &Intent) -> Result<(), IntentError> {
    validate_fields(&Parts {
        intent_id: &i.intent_id,
        author_uid: &i.author_uid,
        author_person_id: i.author_person_id.as_deref(),
        subject_person_id: i.subject_person_id.as_deref(),
        schema: &i.schema,
        role: i.role.as_deref(),
        person_id: i.target_person_id.as_deref(),
        address: i.target_address.as_deref(),
        base: &i.base,
    })?;
    if i.result_shown_at.is_none()
        && !shape_ok(
            i.kind,
            i.target_address.is_some(),
            i.target_person_id.is_some(),
            i.role.is_some(),
        )
    {
        return Err(IntentError::Invalid("shape".into()));
    }
    if i.cloud_email
        .as_deref()
        .is_some_and(|e| e.len() > MAX_ADDRESS_LEN)
        || i.cloud_person_id
            .as_deref()
            .is_some_and(|p| p.len() > MAX_FIELD_LEN)
    {
        return Err(IntentError::Invalid("cloud identity".into()));
    }
    if i.last_error_kind.as_deref().is_some_and(|k| !field_ok(k)) {
        return Err(IntentError::Invalid("error kind".into()));
    }
    if let Some(r) = &i.result {
        let long = |v: &Option<String>| {
            v.as_deref()
                .is_some_and(|s| s.chars().count() > MAX_FIELD_LEN)
        };
        if long(&r.outcome)
            || long(&r.code)
            || long(&r.hint)
            || r.message
                .as_deref()
                .is_some_and(|m| m.chars().count() > MAX_MESSAGE_LEN)
        {
            return Err(IntentError::Invalid("result".into()));
        }
    }
    Ok(())
}

enum ReadError {
    Corrupt,
    Newer(u32),
    Io(IntentError),
}

/// Read and validate the file. Reads at most [`MAX_FILE_BYTES`] + 1 bytes from the open
/// handle (no separate size check that could race the read) and tightens the file to
/// `0600` on unix.
fn read_file(path: &Path, user_id: &str, db_id: &str) -> Result<Option<FileBody>, ReadError> {
    let bytes = match crate::private_file::read_bounded(path, MAX_FILE_BYTES) {
        Ok(None) => return Ok(None),
        Ok(Some(b)) => b,
        Err(crate::private_file::BoundedRead::TooLarge) => return Err(ReadError::Corrupt),
        Err(crate::private_file::BoundedRead::Io(e)) => return Err(ReadError::Io(io(&e))),
    };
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
    if body.user_id != user_id || body.database_id != db_id {
        return Err(ReadError::Corrupt);
    }
    let mut ids = HashSet::new();
    let mut last_seq = 0u64;
    for i in &body.intents {
        if !ids.insert(i.intent_id.as_str())
            || i.seq <= last_seq
            || i.seq >= body.next_seq
            || validate_loaded(i).is_err()
        {
            return Err(ReadError::Corrupt);
        }
        last_seq = i.seq;
    }
    Ok(Some(body))
}

/// Stamp a file's modification time (the quarantine's age is measured from it).
fn stamp_modified(path: &Path, at: DateTime<Utc>) {
    let t: std::time::SystemTime = at.into();
    if let Ok(f) = std::fs::OpenOptions::new().write(true).open(path) {
        // Best effort: without a stamp the copy keeps its old mtime and goes sooner.
        let _ = f.set_modified(t);
    }
}

/// Remove a quarantined copy older than [`RETENTION`] (by its modification time).
fn drop_old_quarantine(path: &Path, now: DateTime<Utc>) -> Result<(), IntentError> {
    let corrupt = corrupt_path(path);
    let modified = match std::fs::metadata(&corrupt).and_then(|m| m.modified()) {
        Ok(m) => DateTime::<Utc>::from(m),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io(&e)),
    };
    if modified <= now - RETENTION {
        match std::fs::remove_file(&corrupt) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(&e)),
        }
    }
    Ok(())
}

/// Write `data` to `path` atomically: temp file in the same directory (mode 0600),
/// fsync, rename over the target, then fsync the directory (unix only; a directory cannot
/// be opened for sync elsewhere). A failure before the rename is an error and changes
/// nothing; a failure of the directory sync alone is reported as
/// [`WriteOutcome::DirectorySyncFailed`].
fn write_private_atomic(
    path: &Path,
    data: &[u8],
    user_id: &str,
    db_id: &str,
) -> std::io::Result<WriteOutcome> {
    write_private_atomic_with(path, data, user_id, db_id, crate::private_file::sync_dir)
}

fn write_private_atomic_with(
    path: &Path,
    data: &[u8],
    user_id: &str,
    db_id: &str,
    sync_directory: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<WriteOutcome> {
    crate::private_file::write_atomic(path, data, &temp_prefix(user_id, db_id), sync_directory)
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
            author_person_id: None,
            subject_person_id: None,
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
    fn enqueue_is_idempotent_by_intent_id_for_the_same_change() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let (a, created_a) = s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        // Same id, same change (the address compared trimmed): the original comes back.
        let (b, created_b) = s.enqueue(add("i1", " a@x.com "), t(1)).unwrap();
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
    fn the_same_intent_id_for_a_different_change_is_refused() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let (first, _) = s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let want = IntentError::Invalid("intent id already used for a different change".into());
        let variants: Vec<NewIntent> = vec![
            add("i1", "other@x.com"),
            NewIntent {
                role: Some("tenant_admin".into()),
                ..add("i1", "a@x.com")
            },
            NewIntent {
                kind: IntentKind::RemovePerson,
                role: None,
                ..add("i1", "a@x.com")
            },
            NewIntent {
                author_uid: "uid-2".into(),
                ..add("i1", "a@x.com")
            },
            NewIntent {
                schema: "tenant_b".into(),
                ..add("i1", "a@x.com")
            },
            NewIntent {
                kind: IntentKind::SetTenantRole,
                target_address: None,
                target_person_id: Some("p1".into()),
                ..add("i1", "a@x.com")
            },
        ];
        for v in variants {
            assert_eq!(s.enqueue(v.clone(), t(1)).unwrap_err(), want, "{v:?}");
        }
        assert_eq!(s.list(), &[first]);
        // Once the address is blanked, only the other fields are compared.
        s.transition("i1", IntentState::Cancelled, None, t(1))
            .unwrap();
        s.mark_result_shown("i1", t(2)).unwrap();
        assert!(!s.enqueue(add("i1", "other@x.com"), t(3)).unwrap().1);
        assert!(s
            .enqueue(
                NewIntent {
                    schema: "tenant_b".into(),
                    ..add("i1", "x@x.com")
                },
                t(3)
            )
            .is_err());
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
            vec!["membership-intents-uid-1.db-1.json".to_string()]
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
        let all = [
            Pending,
            Sending,
            NeedsConfirmation,
            Applied,
            Refused,
            Cancelled,
            Expired,
        ];
        let legal: &[(IntentState, IntentState)] = &[
            (Pending, Sending),
            (Pending, Applied),
            (Pending, Refused),
            (Pending, Cancelled),
            (Pending, Expired),
            (Pending, NeedsConfirmation),
            (Sending, Pending),
            (Sending, NeedsConfirmation),
            (Sending, Applied),
            (Sending, Refused),
            (NeedsConfirmation, Pending),
            (NeedsConfirmation, Cancelled),
            (NeedsConfirmation, Expired),
            (NeedsConfirmation, Refused),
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
        for n in 0..MAX_FINISHED_INTENTS {
            let id = format!("i{n}");
            s.enqueue(add(&id, &format!("p{n}@x.com")), t(0)).unwrap();
            s.transition(&id, IntentState::Applied, None, t(0)).unwrap();
        }
        s.enqueue(add("open", "o@x.com"), t(0)).unwrap();
        // Five finished records beyond the cap (injected: transitions already trim).
        let template = s.get("i0").unwrap().clone();
        for n in 0..5u64 {
            let mut r = template.clone();
            r.intent_id = format!("x{n}");
            r.seq = 1000 + n;
            s.intents.push(r);
        }
        s.next_seq = 2000;
        assert_eq!(s.purge(t(1)).unwrap(), 5);
        assert_eq!(s.list().len(), MAX_FINISHED_INTENTS + 1);
        // The five earliest finished went (ties by seq); the open one stayed.
        assert!(s.get("i4").is_none());
        assert!(s.get("i5").is_some());
        assert!(s.get("open").is_some());
        // Exactly at the cap nothing more is dropped; one over drops exactly one.
        assert_eq!(s.purge(t(1)).unwrap(), 0);
        s.enqueue(add("one-more", "m@x.com"), t(1)).unwrap();
        s.transition("one-more", IntentState::Applied, None, t(1))
            .unwrap();
        assert!(s.get("i5").is_none() && s.get("i6").is_some());
        assert_eq!(s.list().len(), MAX_FINISHED_INTENTS + 1);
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
        let mut big =
            br#"{"version":1,"user_id":"uid-1","database_id":"db-1","next_seq":1,"intents":[]}"#
                .to_vec();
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
            author_person_id: None,
            subject_person_id: None,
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

    fn raw(dir: &Path) -> String {
        std::fs::read_to_string(intents_path(dir, "uid-1", "db-1").unwrap()).unwrap()
    }

    #[test]
    fn a_write_that_would_exceed_the_file_cap_is_refused_before_anything_is_written() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let (first, _) = s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let before = raw(dir.path());
        // Inflate the in-memory history past the cap (finished records are not capped here).
        let mut fat = first.clone();
        fat.state = IntentState::Applied;
        fat.finished_at = Some(t(0));
        fat.target_address = Some("a".repeat(MAX_ADDRESS_LEN));
        for n in 0..4000u64 {
            let mut r = fat.clone();
            r.intent_id = format!("fat{n}");
            r.seq = 1000 + n;
            s.intents.push(r);
        }
        s.next_seq = 10_000;
        let err = s.enqueue(add("i2", "b@x.com"), t(0)).unwrap_err();
        assert!(matches!(err, IntentError::Invalid(_)), "{err:?}");
        assert!(s.get("i2").is_none());
        assert_eq!(raw(dir.path()), before, "the file was not touched");
        assert!(before.len() as u64 <= MAX_FILE_BYTES);
    }

    #[test]
    fn a_move_to_a_finished_state_applies_the_retention_rules() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("old-seq", "o@x.com"), t(0)).unwrap();
        for n in 0..MAX_FINISHED_INTENTS {
            let id = format!("i{n}");
            s.enqueue(add(&id, &format!("p{n}@x.com")), t(0)).unwrap();
            s.transition(&id, IntentState::Applied, None, t(0)).unwrap();
        }
        assert_eq!(s.list().len(), MAX_FINISHED_INTENTS + 1);
        // Finishing the lowest-seq intent makes 101 finished: the earliest finished goes,
        // never the one just finished.
        let done = s
            .transition("old-seq", IntentState::Applied, None, t(1))
            .unwrap();
        assert_eq!(done.state, IntentState::Applied);
        assert!(s.get("old-seq").is_some());
        assert!(s.get("i0").is_none() && s.get("i1").is_some());
        assert_eq!(s.list().len(), MAX_FINISHED_INTENTS);
        // Aged-out records go on a finishing move too, in the same write.
        s.enqueue(add("late", "l@x.com"), t(40)).unwrap();
        s.transition("late", IntentState::Cancelled, None, t(40))
            .unwrap();
        assert_eq!(s.list().len(), 1);
        assert!(!raw(dir.path()).contains("p5@x.com"));
    }

    #[test]
    fn result_fields_are_clamped_and_text_fields_are_validated() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let long = "z".repeat(MAX_FIELD_LEN + 40);
        let r = IntentResult {
            outcome: Some(long.clone()),
            http_status: Some(400),
            code: Some(long.clone()),
            hint: Some(long.clone()),
            message: None,
            at: t(1),
        };
        let done = s
            .transition("i1", IntentState::Refused, Some(r), t(1))
            .unwrap()
            .result
            .unwrap();
        for f in [done.outcome, done.code, done.hint] {
            assert_eq!(f.unwrap().chars().count(), MAX_FIELD_LEN);
        }
        // Reopening accepts what the store itself wrote.
        drop(s);
        assert_eq!(open(dir.path(), t(1)).1, OpenOutcome::Loaded);

        let (mut s, _) = IntentStore::open(dir.path(), "uid-2", "db-1", t(0)).unwrap();
        let bad_base = |status: &str, role: Option<&str>| IntentBase {
            status: status.into(),
            role: role.map(Into::into),
            claimed: false,
            read_at: t(0),
        };
        for base in [
            bad_base(&"s".repeat(MAX_FIELD_LEN + 1), None),
            bad_base("", None),
            bad_base("active", Some(&"r".repeat(MAX_FIELD_LEN + 1))),
            bad_base("act\u{7}ive", None),
        ] {
            let n = NewIntent {
                base: Some(base),
                ..add("b1", "a@x.com")
            };
            assert!(matches!(s.enqueue(n, t(0)), Err(IntentError::Invalid(_))));
        }
        let ok = NewIntent {
            base: Some(bad_base("active", Some("member"))),
            ..add("b1", "a@x.com")
        };
        s.enqueue(ok, t(0)).unwrap();
    }

    #[test]
    fn control_characters_are_rejected_in_every_text_field() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        for n in [
            add("i1", "a@x\n.com"),
            add("i1", "a\u{0}@x.com"),
            add("i\r1", "a@x.com"),
            NewIntent {
                role: Some("mem\tber".into()),
                ..add("i1", "a@x.com")
            },
            NewIntent {
                author_uid: "u\u{1b}".into(),
                ..add("i1", "a@x.com")
            },
            NewIntent {
                schema: "t\u{7f}".into(),
                ..add("i1", "a@x.com")
            },
            NewIntent {
                author_person_id: Some("p\n".into()),
                ..add("i1", "a@x.com")
            },
            NewIntent {
                kind: IntentKind::SetTenantRole,
                target_address: None,
                target_person_id: Some("p\u{0}1".into()),
                ..add("i1", "a@x.com")
            },
        ] {
            assert!(
                matches!(s.enqueue(n.clone(), t(0)), Err(IntentError::Invalid(_))),
                "{n:?}"
            );
        }
        assert!(s.list().is_empty());
    }

    #[test]
    fn a_directory_sync_failure_after_the_rename_keeps_the_new_state() {
        let dir = tempdir().unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        // The primitive: the file is in place and the outcome says the sync failed.
        let out = write_private_atomic_with(&path, b"{}", "uid-1", "db-1", |_| {
            Err(std::io::Error::other("no dir sync"))
        })
        .unwrap();
        assert_eq!(out, WriteOutcome::DirectorySyncFailed);
        assert_eq!(std::fs::read(&path).unwrap(), b"{}");
        std::fs::remove_file(&path).unwrap();

        // Through the store: memory adopts what the rename put on disk.
        let (mut s, _) = open(dir.path(), t(0));
        let mut next = s.snapshot();
        next.next_seq = 2;
        let mut rec = add_record(&mut next);
        rec.seq = 1;
        next.intents.push(rec);
        s.commit_via(next, |p, d, u, db| {
            write_private_atomic_with(p, d, u, db, |_| Err(std::io::Error::other("no dir sync")))
        })
        .unwrap();
        assert_eq!(s.list().len(), 1);
        drop(s);
        assert_eq!(open(dir.path(), t(0)).0.list().len(), 1);
    }

    /// A pending record built without going through enqueue.
    fn add_record(next: &mut IntentStore) -> Intent {
        let mut tmp = IntentStore {
            path: next.path.clone(),
            user_id: "uid-1".into(),
            database_id: "db-1".into(),
            next_seq: 1,
            intents: Vec::new(),
        };
        let dir = tempdir().unwrap();
        tmp.path = dir.path().join("x.json");
        tmp.enqueue(add("direct", "d@x.com"), t(0)).unwrap().0
    }

    #[test]
    fn a_failure_before_the_rename_changes_nothing() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let before = raw(dir.path());
        let mut next = s.snapshot();
        next.next_seq = 9;
        let err = s
            .commit_via(next, |_, _, _, _| Err(std::io::Error::other("disk full")))
            .unwrap_err();
        assert!(matches!(err, IntentError::Io(_)));
        assert_eq!(s.next_seq, 2);
        assert_eq!(raw(dir.path()), before);
    }

    #[test]
    fn path_parts_are_an_allow_list_and_names_never_collide() {
        let dir = tempdir().unwrap();
        for bad in [
            "a b", "a.b", "é", "a:b", "a/b", "a\\b", "", ".", "..", "a\nb", "a\u{0}b",
        ] {
            assert!(intents_path(dir.path(), bad, "db").is_err(), "{bad:?}");
            assert!(intents_path(dir.path(), "u", bad).is_err(), "{bad:?}");
        }
        let max = "a".repeat(MAX_PATH_PART_LEN);
        assert!(intents_path(dir.path(), &max, "db").is_ok());
        assert!(intents_path(dir.path(), &format!("{max}a"), "db").is_err());
        assert!(intents_path(dir.path(), "AZaz09_-", "db").is_ok());
        // ("a-b","c") and ("a","b-c") collided under a '-' separator.
        assert_ne!(
            intents_path(dir.path(), "a-b", "c").unwrap(),
            intents_path(dir.path(), "a", "b-c").unwrap()
        );
    }

    #[test]
    fn a_file_for_another_user_or_database_is_quarantined() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        drop(s);
        let src = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        for (u, d) in [("uid-1", "db-2"), ("uid-2", "db-1")] {
            let dst = intents_path(dir.path(), u, d).unwrap();
            std::fs::copy(&src, &dst).unwrap();
            let (s2, outcome) = IntentStore::open(dir.path(), u, d, t(0)).unwrap();
            assert!(matches!(outcome, OpenOutcome::Quarantined(_)), "{u} {d}");
            assert!(s2.list().is_empty());
        }
        // The original is untouched.
        assert_eq!(open(dir.path(), t(0)).1, OpenOutcome::Loaded);
    }

    #[cfg(unix)]
    #[test]
    fn open_tightens_a_loose_file_to_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        drop(s);
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let (_, outcome) = open(dir.path(), t(0));
        assert_eq!(outcome, OpenOutcome::Loaded);
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn a_quarantined_copy_is_removed_once_it_is_older_than_the_retention() {
        let dir = tempdir().unwrap();
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        std::fs::write(&path, b"junk").unwrap();
        let (_, outcome) = open(dir.path(), t(0));
        let aside = corrupt_path(&path);
        assert_eq!(outcome, OpenOutcome::Quarantined(aside.clone()));
        // Stamped at the quarantine time: kept just under the retention, gone at it.
        open(dir.path(), t(30) - Duration::seconds(1));
        assert!(aside.exists());
        open(dir.path(), t(30));
        assert!(!aside.exists());
    }

    #[test]
    fn stale_temp_files_are_swept_on_open_and_discard_only_for_this_store() {
        let dir = tempdir().unwrap();
        let mine = dir
            .path()
            .join("membership-intents-tmp-uid-1.db-1.abc123.tmp");
        // Another store whose database id starts with ours must not be touched.
        let other = dir
            .path()
            .join("membership-intents-tmp-uid-1.db-1-x.abc123.tmp");
        let unrelated = dir.path().join("sync-state-uid-1-db-1.json");
        for p in [&mine, &other, &unrelated] {
            std::fs::write(p, b"x").unwrap();
        }
        open(dir.path(), t(0));
        assert!(!mine.exists() && other.exists() && unrelated.exists());
        std::fs::write(&mine, b"x").unwrap();
        discard_file(dir.path(), "uid-1", "db-1").unwrap();
        assert!(!mine.exists() && other.exists() && unrelated.exists());
    }

    #[test]
    fn writes_leave_no_temp_file_and_use_the_store_prefix() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        // Fail between create and rename: the temp file carries the store prefix, so the
        // next open sweeps it.
        let r = write_private_atomic_with(
            &dir.path().join("no-such-dir").join("f.json"),
            b"x",
            "uid-1",
            "db-1",
            |_| Ok(()),
        );
        assert!(r.is_err());
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            vec!["membership-intents-uid-1.db-1.json".to_string()]
        );
        assert!(temp_prefix("uid-1", "db-1").starts_with("membership-intents-tmp-"));
    }

    #[test]
    fn sequence_exhaustion_is_an_error_not_a_wrap() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.next_seq = u64::MAX;
        let err = s.enqueue(add("i1", "a@x.com"), t(0)).unwrap_err();
        assert!(matches!(err, IntentError::Invalid(_)));
        assert!(s.list().is_empty());
    }

    #[test]
    fn a_loaded_record_that_fails_validation_quarantines_the_file() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        drop(s);
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        let good = std::fs::read_to_string(&path).unwrap();
        for bad in [
            good.replace("a@x.com", "a\\u0000@x.com"),
            good.replace("\"role\":\"member\"", "\"role\":null"),
            good.replace("\"role\":\"member\"", &format!("\"role\":\"{}\"", "r".repeat(200))),
            good.replace("\"result\":null", "\"result\":{\"outcome\":null,\"http_status\":null,\"code\":\"ccc\",\"hint\":null,\"message\":null,\"at\":\"2026-11-01T00:00:00Z\"}")
                .replace("\"code\":\"ccc\"", &format!("\"code\":\"{}\"", "c".repeat(200))),
        ] {
            assert_ne!(bad, good);
            std::fs::write(&path, &bad).unwrap();
            let (s, outcome) = open(dir.path(), t(0));
            assert!(matches!(outcome, OpenOutcome::Quarantined(_)), "{bad}");
            assert!(s.list().is_empty());
        }
    }

    #[test]
    fn a_finished_record_with_its_address_blanked_still_loads() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Refused, Some(refused(t(1))), t(1))
            .unwrap();
        s.mark_result_shown("i1", t(2)).unwrap();
        drop(s);
        let (s2, outcome) = open(dir.path(), t(2));
        assert_eq!(outcome, OpenOutcome::Loaded);
        assert_eq!(s2.get("i1").unwrap().target_address, None);
    }

    #[test]
    fn needs_confirmation_is_open_counts_toward_the_cap_and_round_trips() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        for n in 0..MAX_OPEN_INTENTS {
            let id = format!("i{n}");
            s.enqueue(add(&id, &format!("p{n}@x.com")), t(0)).unwrap();
        }
        s.transition("i0", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        assert_eq!(s.open_count(), MAX_OPEN_INTENTS);
        assert!(matches!(
            s.enqueue(add("extra", "e@x.com"), t(1)),
            Err(IntentError::QueueFull { .. })
        ));
        // Not purged however old, and no finished stamp.
        assert_eq!(s.purge(t(1000)).unwrap(), 0);
        assert_eq!(s.get("i0").unwrap().finished_at, None);
        drop(s);
        let (mut s2, _) = open(dir.path(), t(1000));
        assert_eq!(s2.get("i0").unwrap().state, IntentState::NeedsConfirmation);
        // Confirm sends it back to Pending; Applied is not reachable from here.
        assert!(s2
            .transition("i0", IntentState::Applied, None, t(1))
            .is_err());
        s2.transition("i0", IntentState::Pending, None, t(1))
            .unwrap();
        s2.transition("i0", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        let done = s2
            .transition("i0", IntentState::Cancelled, None, t(2))
            .unwrap();
        assert_eq!(done.finished_at, Some(t(2)));
    }

    #[test]
    fn subject_keys_name_the_person_not_the_request() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        let (a, _) = s.enqueue(add("i1", "Bob@Example.com"), t(0)).unwrap();
        let (b, _) = s
            .enqueue(
                NewIntent {
                    kind: IntentKind::RemovePerson,
                    role: None,
                    ..add("i2", "bob@example.COM")
                },
                t(0),
            )
            .unwrap();
        assert_eq!(a.subject_keys(), b.subject_keys());
        assert_eq!(
            a.subject_keys(),
            vec!["address:bob@example.com".to_string()]
        );
        let (c, _) = s
            .enqueue(
                NewIntent {
                    kind: IntentKind::RemovePersonById,
                    target_address: None,
                    target_person_id: Some("p1".into()),
                    role: None,
                    ..add("i3", "x")
                },
                t(0),
            )
            .unwrap();
        assert_eq!(c.subject_keys(), vec!["person:p1".to_string()]);
        let (d, _) = s
            .enqueue(
                NewIntent {
                    kind: IntentKind::LeaveTenant,
                    target_address: None,
                    role: None,
                    ..add("i4", "x")
                },
                t(0),
            )
            .unwrap();
        assert!(d.subject_keys().is_empty());
        // An address change that knew the person id carries both keys, so it matches a
        // later change that names only the id.
        let (e, _) = s
            .enqueue(
                NewIntent {
                    subject_person_id: Some("p9".into()),
                    ..add("i5", "carol@x.com")
                },
                t(0),
            )
            .unwrap();
        assert_eq!(
            e.subject_keys(),
            vec!["address:carol@x.com".to_string(), "person:p9".to_string()]
        );
        // Blanking the address leaves the person key.
        s.transition("i5", IntentState::Cancelled, None, t(1))
            .unwrap();
        assert_eq!(
            s.mark_result_shown("i5", t(1)).unwrap().subject_keys(),
            vec!["person:p9".to_string()]
        );
        // A blanked address with no person id has no key.
        s.transition("i1", IntentState::Cancelled, None, t(1))
            .unwrap();
        assert!(s
            .mark_result_shown("i1", t(1))
            .unwrap()
            .subject_keys()
            .is_empty());
    }

    #[test]
    fn holding_records_the_reason_without_counting_a_retry() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let h = s.hold("i1", "too_old").unwrap();
        assert_eq!(h.state, IntentState::NeedsConfirmation);
        assert_eq!(h.last_error_kind.as_deref(), Some("too_old"));
        assert_eq!((h.retries, h.attempts), (0, 0));
        // Repeating keeps the first reason.
        assert_eq!(
            s.hold("i1", "other").unwrap().last_error_kind.as_deref(),
            Some("too_old")
        );
        // A finished intent cannot be held; bad input is refused.
        s.enqueue(add("i2", "b@x.com"), t(0)).unwrap();
        s.transition("i2", IntentState::Cancelled, None, t(1))
            .unwrap();
        assert!(matches!(
            s.hold("i2", "x"),
            Err(IntentError::IllegalTransition { .. })
        ));
        assert!(s.hold("i1", "").is_err());
        assert_eq!(s.hold("nope", "x").unwrap_err(), IntentError::NotFound);
        drop(s);
        let (s2, _) = open(dir.path(), t(1));
        assert_eq!(s2.get("i1").unwrap().state, IntentState::NeedsConfirmation);
    }

    #[test]
    fn recording_an_attempt_keeps_the_state_and_counts_a_retry() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        s.transition("i1", IntentState::Sending, None, t(1))
            .unwrap();
        let r = IntentResult {
            outcome: None,
            http_status: Some(503),
            code: None,
            hint: None,
            message: None,
            at: t(1),
        };
        let rec = s
            .record_attempt_result("i1", r.clone(), Some(t(2)), Some("transient"))
            .unwrap();
        assert_eq!(rec.state, IntentState::Sending);
        assert_eq!((rec.attempts, rec.retries), (1, 1));
        assert_eq!(rec.next_attempt_at, Some(t(2)));
        assert_eq!(rec.last_error_kind.as_deref(), Some("transient"));
        assert_eq!(rec.result.as_ref().unwrap().http_status, Some(503));
        let rec = s
            .record_attempt_result("i1", r.clone(), None, None)
            .unwrap();
        assert_eq!(rec.retries, 2);
        assert_eq!((rec.next_attempt_at, rec.last_error_kind), (None, None));
        // Survives a reopen.
        drop(s);
        let (mut s2, _) = open(dir.path(), t(1));
        assert_eq!(s2.get("i1").unwrap().retries, 2);
        // Bad kind, unknown id and a finished intent are refused.
        assert!(s2
            .record_attempt_result("i1", r.clone(), None, Some(""))
            .is_err());
        assert_eq!(
            s2.record_attempt_result("nope", r.clone(), None, None)
                .unwrap_err(),
            IntentError::NotFound
        );
        s2.transition("i1", IntentState::Applied, None, t(3))
            .unwrap();
        assert!(s2.record_attempt_result("i1", r, None, None).is_err());
        // Finishing clears the backoff time (set it on a fresh open intent first).
        s2.enqueue(add("i2", "b@x.com"), t(3)).unwrap();
        let r2 = IntentResult {
            outcome: None,
            http_status: Some(503),
            code: None,
            hint: None,
            message: None,
            at: t(3),
        };
        s2.record_attempt_result("i2", r2, Some(t(9)), Some("transient"))
            .unwrap();
        assert_eq!(s2.get("i2").unwrap().next_attempt_at, Some(t(9)));
        let fin = s2
            .transition("i2", IntentState::Refused, None, t(4))
            .unwrap();
        assert_eq!(fin.next_attempt_at, None);
    }

    #[test]
    fn a_file_without_the_optional_fields_still_loads() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        drop(s);
        let path = intents_path(dir.path(), "uid-1", "db-1").unwrap();
        let mut v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let rec = v["intents"][0].as_object_mut().unwrap();
        for k in [
            "author_person_id",
            "retries",
            "next_attempt_at",
            "last_error_kind",
            "confirmed_at",
            "unclassified",
        ] {
            assert!(rec.remove(k).is_some(), "{k}");
        }
        std::fs::write(&path, serde_json::to_vec(&v).unwrap()).unwrap();
        let (s2, outcome) = open(dir.path(), t(0));
        assert_eq!(outcome, OpenOutcome::Loaded);
        assert_eq!(s2.get("i1").unwrap().retries, 0);
    }

    #[test]
    fn a_sweep_never_touches_another_stores_main_or_quarantined_file() {
        // User `tmp-u` legally starts with "tmp-": its main file is named
        // `membership-intents-tmp-u.d.json`, which begins with the temp prefix of user `u`.
        let dir = tempdir().unwrap();
        let (mut other, _) = IntentStore::open(dir.path(), "tmp-u", "d", t(0)).unwrap();
        other.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let main = intents_path(dir.path(), "tmp-u", "d").unwrap();
        let aside = corrupt_path(&main);
        std::fs::write(&aside, b"old copy").unwrap();
        assert!(main.exists());
        IntentStore::open(dir.path(), "u", "d", t(0)).unwrap();
        assert!(main.exists() && aside.exists(), "open swept another store");
        discard_file(dir.path(), "u", "d").unwrap();
        assert!(
            main.exists() && aside.exists(),
            "discard swept another store"
        );
        // And the reverse: discarding tmp-u leaves u's files alone.
        let (mut mine, _) = IntentStore::open(dir.path(), "u", "d", t(0)).unwrap();
        mine.enqueue(add("i2", "b@x.com"), t(0)).unwrap();
        let mine_path = intents_path(dir.path(), "u", "d").unwrap();
        discard_file(dir.path(), "tmp-u", "d").unwrap();
        assert!(mine_path.exists() && !main.exists() && !aside.exists());
        assert_eq!(
            IntentStore::open(dir.path(), "u", "d", t(0))
                .unwrap()
                .0
                .list()
                .len(),
            1
        );
    }

    #[test]
    fn the_sweep_removes_only_regular_files_ending_in_tmp() {
        let dir = tempdir().unwrap();
        let prefix = temp_prefix("uid-1", "db-1");
        let stale = dir.path().join(format!("{prefix}abc.tmp"));
        let no_suffix = dir.path().join(format!("{prefix}abc"));
        let a_dir = dir.path().join(format!("{prefix}dir.tmp"));
        let a_dir_plain = dir.path().join(format!("{prefix}dir2"));
        std::fs::write(&stale, b"x").unwrap();
        std::fs::write(&no_suffix, b"x").unwrap();
        std::fs::create_dir(&a_dir).unwrap();
        std::fs::write(a_dir.join("inside"), b"x").unwrap();
        std::fs::create_dir(&a_dir_plain).unwrap();
        #[cfg(unix)]
        let (target, link) = {
            let target = dir.path().join("elsewhere.txt");
            std::fs::write(&target, b"keep").unwrap();
            let link = dir.path().join(format!("{prefix}link.tmp"));
            std::os::unix::fs::symlink(&target, &link).unwrap();
            (target, link)
        };
        // A directory with the prefix must not make open (or discard) fail.
        let (_, outcome) = open(dir.path(), t(0));
        assert_eq!(outcome, OpenOutcome::Fresh);
        discard_file(dir.path(), "uid-1", "db-1").unwrap();
        assert!(!stale.exists(), "a stale temp file goes");
        assert!(no_suffix.exists(), "no .tmp suffix: not a temp file");
        assert!(a_dir.join("inside").exists() && a_dir_plain.exists());
        #[cfg(unix)]
        {
            assert!(std::fs::symlink_metadata(&link).is_ok(), "a symlink stays");
            assert_eq!(std::fs::read(&target).unwrap(), b"keep");
        }
    }

    #[test]
    fn retention_never_drops_the_intent_just_finished() {
        // Cap reached with 100 finished at t5; `low` has the lowest seq.
        for (finish_at, label) in [(t(5), "equal timestamp"), (t(4), "clock stepped back")] {
            let dir = tempdir().unwrap();
            let (mut s, _) = open(dir.path(), t(5));
            s.enqueue(add("low", "l@x.com"), t(5)).unwrap();
            for n in 0..MAX_FINISHED_INTENTS {
                let id = format!("i{n}");
                s.enqueue(add(&id, &format!("p{n}@x.com")), t(5)).unwrap();
                s.transition(&id, IntentState::Applied, None, t(5)).unwrap();
            }
            assert_eq!(s.list().len(), MAX_FINISHED_INTENTS + 1);
            let done = s
                .transition("low", IntentState::Applied, None, finish_at)
                .unwrap();
            assert_eq!(done.state, IntentState::Applied, "{label}");
            assert!(
                s.get("low").is_some(),
                "{label}: the just-finished one was dropped"
            );
            // An older one was dropped instead, and the history is at the cap.
            assert!(s.get("i0").is_none(), "{label}");
            assert_eq!(s.list().len(), MAX_FINISHED_INTENTS, "{label}");
            // The persisted file agrees.
            drop(s);
            assert!(open(dir.path(), t(5)).0.get("low").is_some(), "{label}");
        }
    }

    #[test]
    fn retention_drops_the_earliest_finished_not_the_lowest_seq() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(9));
        for n in 0..MAX_FINISHED_INTENTS {
            let id = format!("i{n}");
            s.enqueue(add(&id, &format!("p{n}@x.com")), t(0)).unwrap();
            // i0 finished late, i1 finished earliest, the rest in between.
            let at = match n {
                0 => t(9),
                1 => t(1),
                _ => t(5),
            };
            s.transition(&id, IntentState::Applied, None, at).unwrap();
        }
        s.enqueue(add("extra", "e@x.com"), t(9)).unwrap();
        s.transition("extra", IntentState::Applied, None, t(9))
            .unwrap();
        assert!(s.get("i1").is_none(), "the earliest finished goes");
        assert!(s.get("i0").is_some() && s.get("i2").is_some());
        assert_eq!(s.list().len(), MAX_FINISHED_INTENTS);
    }

    #[test]
    fn confirming_returns_a_held_intent_to_pending_with_the_stamp() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        // Only a held intent can be confirmed.
        assert!(matches!(
            s.confirm("i1", t(1)),
            Err(IntentError::Invalid(_))
        ));
        assert_eq!(s.confirm("nope", t(1)).unwrap_err(), IntentError::NotFound);
        s.transition("i1", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        s.record_attempt_result(
            "i1",
            IntentResult {
                outcome: None,
                http_status: Some(503),
                code: None,
                hint: None,
                message: None,
                at: t(1),
            },
            Some(t(9)),
            Some("transient"),
        )
        .unwrap();
        let c = s.confirm("i1", t(2)).unwrap();
        assert_eq!(c.state, IntentState::Pending);
        assert_eq!(c.confirmed_at, Some(t(2)));
        assert_eq!(
            c.next_attempt_at, None,
            "a confirmed intent is not held by an old backoff"
        );
        drop(s);
        let (s2, _) = open(dir.path(), t(2));
        assert_eq!(s2.get("i1").unwrap().confirmed_at, Some(t(2)));
        // A finished intent cannot be confirmed.
        let (mut s2, _) = open(dir.path(), t(2));
        s2.transition("i1", IntentState::Cancelled, None, t(3))
            .unwrap();
        assert!(s2.confirm("i1", t(4)).is_err());
    }

    #[test]
    fn only_unrecognised_answers_count_toward_the_unclassified_cap_and_confirm_resets_both() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        let r = |code: u16| IntentResult {
            outcome: None,
            http_status: Some(code),
            code: None,
            hint: None,
            message: None,
            at: t(1),
        };
        s.record_attempt_result("i1", r(503), None, Some("transient"))
            .unwrap();
        s.record_attempt_result("i1", r(503), None, None).unwrap();
        let a = s
            .record_attempt_result("i1", r(400), None, Some(ERROR_KIND_UNCLASSIFIED))
            .unwrap();
        assert_eq!((a.retries, a.unclassified), (3, 1));
        let b = s
            .record_attempt_result("i1", r(400), None, Some(ERROR_KIND_UNCLASSIFIED))
            .unwrap();
        assert_eq!((b.retries, b.unclassified), (4, 2));
        s.transition("i1", IntentState::NeedsConfirmation, None, t(2))
            .unwrap();
        let c = s.confirm("i1", t(3)).unwrap();
        assert_eq!((c.retries, c.unclassified), (0, 0));
        drop(s);
        let (s2, _) = open(dir.path(), t(3));
        assert_eq!(
            (
                s2.get("i1").unwrap().retries,
                s2.get("i1").unwrap().unclassified
            ),
            (0, 0)
        );
    }

    #[test]
    fn unsend_takes_back_a_send_that_never_went_out_without_counting_it() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "a@x.com"), t(0)).unwrap();
        // Only a sending intent can be taken back.
        assert!(matches!(
            s.unsend("i1"),
            Err(IntentError::IllegalTransition { .. })
        ));
        assert_eq!(s.unsend("nope").unwrap_err(), IntentError::NotFound);
        let sending = s
            .transition("i1", IntentState::Sending, None, t(1))
            .unwrap();
        assert_eq!((sending.attempts, sending.sent_at), (1, Some(t(1))));
        let back = s.unsend("i1").unwrap();
        assert_eq!(back.state, IntentState::Pending);
        assert_eq!((back.attempts, back.retries, back.sent_at), (0, 0, None));
        drop(s);
        let (s2, _) = open(dir.path(), t(1));
        assert_eq!(s2.get("i1").unwrap().attempts, 0);
        // A send that was counted before stays counted.
        let (mut s2, _) = open(dir.path(), t(1));
        s2.transition("i1", IntentState::Sending, None, t(2))
            .unwrap();
        s2.transition("i1", IntentState::Pending, None, t(2))
            .unwrap();
        s2.transition("i1", IntentState::Sending, None, t(3))
            .unwrap();
        assert_eq!(s2.unsend("i1").unwrap().attempts, 1);
    }

    #[test]
    fn replacing_an_unsent_change_is_one_write_that_cannot_lose_the_earlier_one() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("old", "a@x.com"), t(0)).unwrap();
        // A new change that is invalid: the earlier one stays, untouched.
        let bad = NewIntent {
            role: None,
            ..add("new", "a@x.com")
        };
        assert!(matches!(
            s.replace_unsent("old", bad, t(1)),
            Err(IntentError::Invalid(_))
        ));
        assert_eq!(s.get("old").unwrap().state, IntentState::Pending);
        assert!(s.get("new").is_none());
        // The id of the earlier change cannot be replaced by itself.
        assert!(s
            .replace_unsent("old", add("old", "a@x.com"), t(1))
            .is_err());
        assert_eq!(s.get("old").unwrap().state, IntentState::Pending);
        // A missing or sending earlier change cannot be replaced.
        assert_eq!(
            s.replace_unsent("nope", add("n", "b@x.com"), t(1))
                .unwrap_err(),
            IntentError::NotFound
        );
        s.transition("old", IntentState::Sending, None, t(1))
            .unwrap();
        assert!(s.replace_unsent("old", add("n", "b@x.com"), t(1)).is_err());
        assert_eq!(s.get("old").unwrap().state, IntentState::Sending);
        s.transition("old", IntentState::Pending, None, t(1))
            .unwrap();
        // The good case: both effects together, and persisted.
        let n = s
            .replace_unsent("old", add("new", "a@x.com"), t(2))
            .unwrap();
        assert_eq!(n.state, IntentState::Pending);
        assert_eq!(s.get("old").unwrap().state, IntentState::Cancelled);
        drop(s);
        let (s2, _) = open(dir.path(), t(2));
        assert_eq!(s2.get("new").unwrap().state, IntentState::Pending);
        assert_eq!(s2.get("old").unwrap().state, IntentState::Cancelled);
    }

    #[test]
    fn replacing_at_the_cap_works_because_the_cancel_frees_the_slot() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        for n in 0..MAX_OPEN_INTENTS {
            s.enqueue(add(&format!("i{n}"), &format!("p{n}@x.com")), t(0))
                .unwrap();
        }
        assert!(s.enqueue(add("extra", "e@x.com"), t(0)).is_err());
        s.replace_unsent("i0", add("extra", "e@x.com"), t(1))
            .unwrap();
        assert_eq!(s.open_count(), MAX_OPEN_INTENTS);
    }

    #[test]
    fn cancelling_a_pair_records_the_second_change_as_already_cancelled() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("add", "a@x.com"), t(0)).unwrap();
        let rm = NewIntent {
            kind: IntentKind::RemovePerson,
            role: None,
            ..add("rm", "a@x.com")
        };
        let done = s.cancel_pair("add", rm.clone(), t(1)).unwrap();
        assert_eq!(
            (done.state, done.finished_at),
            (IntentState::Cancelled, Some(t(1)))
        );
        assert_eq!(s.get("add").unwrap().state, IntentState::Cancelled);
        assert_eq!(s.open_count(), 0);
        // A retry of the removal's key finds the same record.
        let (again, created) = s.enqueue(rm, t(2)).unwrap();
        assert!(!created);
        assert_eq!(again.state, IntentState::Cancelled);
        // An invalid second change leaves the add as it was.
        s.enqueue(add("add2", "b@x.com"), t(3)).unwrap();
        let bad = NewIntent {
            kind: IntentKind::RemovePerson,
            role: Some("x".into()),
            ..add("rm2", "b@x.com")
        };
        assert!(s.cancel_pair("add2", bad, t(3)).is_err());
        assert_eq!(s.get("add2").unwrap().state, IntentState::Pending);
    }

    #[test]
    fn the_clouds_identity_is_kept_until_the_result_is_seen() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("i1", "A@x.com"), t(0)).unwrap();
        s.record_cloud_identity("i1", Some("a@x.com"), Some("p-1"))
            .unwrap();
        s.transition("i1", IntentState::Applied, None, t(1))
            .unwrap();
        let i = s.get("i1").unwrap();
        assert_eq!(
            (i.cloud_email.as_deref(), i.cloud_person_id.as_deref()),
            (Some("a@x.com"), Some("p-1"))
        );
        s.mark_result_shown("i1", t(2)).unwrap();
        let i = s.get("i1").unwrap();
        assert_eq!(
            (i.cloud_email.as_deref(), i.cloud_person_id.as_deref()),
            (None, Some("p-1"))
        );
        // Recording after it was seen changes nothing.
        s.record_cloud_identity("i1", Some("a@x.com"), None)
            .unwrap();
        assert_eq!(s.get("i1").unwrap().cloud_email, None);
        let raw =
            std::fs::read_to_string(intents_path(dir.path(), "uid-1", "db-1").unwrap()).unwrap();
        assert!(!raw.contains("a@x.com") && !raw.contains("A@x.com"));
        assert_eq!(
            s.record_cloud_identity("nope", None, None).unwrap_err(),
            IntentError::NotFound
        );
    }

    #[test]
    fn discard_for_drops_one_accounts_records_for_one_workspace_and_persists() {
        let dir = tempdir().unwrap();
        let (mut s, _) = open(dir.path(), t(0));
        s.enqueue(add("mine-open", "a@x.com"), t(0)).unwrap();
        s.enqueue(add("mine-done", "b@x.com"), t(0)).unwrap();
        s.transition("mine-done", IntentState::Applied, None, t(0))
            .unwrap();
        s.enqueue(
            NewIntent {
                author_uid: "uid-2".into(),
                ..add("theirs", "c@x.com")
            },
            t(0),
        )
        .unwrap();
        s.enqueue(
            NewIntent {
                schema: "tenant_b".into(),
                ..add("elsewhere", "d@x.com")
            },
            t(0),
        )
        .unwrap();
        assert_eq!(s.discard_for("tenant_a", "uid-1").unwrap(), 2);
        let ids: Vec<_> = s.list().iter().map(|i| i.intent_id.as_str()).collect();
        assert_eq!(ids, vec!["theirs", "elsewhere"]);
        // Nothing to drop: no write, no error.
        assert_eq!(s.discard_for("tenant_a", "uid-1").unwrap(), 0);
        drop(s);
        let (s2, _) = open(dir.path(), t(1));
        assert_eq!(s2.list().len(), 2);
        let raw =
            std::fs::read_to_string(intents_path(dir.path(), "uid-1", "db-1").unwrap()).unwrap();
        assert!(!raw.contains("a@x.com") && !raw.contains("b@x.com"));
    }
}
