//! The decisions of the membership replay, as pure functions.
//!
//! A queued membership intent is replayed to the cloud by a worker (a later stage). Every
//! choice that worker makes is made here, from plain values and with no I/O, so each rule
//! is tested on its own:
//!
//! - [`gate`]: may this intent be sent now (signed in as its author, bound to its
//!   workspace, workspace active, not in backoff), or does it wait, or need the author's
//!   confirmation because it is too old?
//! - [`preflight`]: compare the intent with the cloud's current people list before a
//!   removal or role change (and an add whose earlier attempt has an unknown outcome):
//!   send, already in effect, hold for confirmation, or refuse.
//! - [`judge`]: turn the cloud's answer (as classified by
//!   [`crate::membership_answer`]) into what happens to the intent.
//! - [`plan`]: pick the next step for a whole queue, in the order the changes were made,
//!   one call in flight.
//! - [`collapse_for`], [`can_queue_role_change`] and [`hold_dependents`]: the rules for
//!   several changes on the same person.
//!
//! Nothing here grants anything: an intent is a request, and the cloud checks everything
//! again when it is sent.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};

use crate::membership_answer::{AnswerClass, MembershipAnswer, Refusal};
use crate::membership_intents::{
    subject_keys_of, Intent, IntentBase, IntentKind, IntentState, NewIntent,
    ERROR_KIND_UNCLASSIFIED,
};
use crate::membership_read_cache::PersonRow;

/// An intent older than this is not sent without the author's confirmation.
pub const AGE_LIMIT: ChronoDuration = ChronoDuration::days(7);
/// The first retry delay; it doubles on every further retry.
pub const RETRY_BASE: Duration = Duration::from_secs(2);
/// The longest retry delay.
pub const RETRY_CAP: Duration = Duration::from_secs(5 * 60);
/// Retries after unrecognised answers before the author is asked: the 25th such answer
/// hands the intent to the author.
pub const MAX_UNCLASSIFIED_RETRIES: u32 = 24;
/// The least time between two calls to the cloud.
pub const MIN_SPACING: Duration = Duration::from_secs(1);

/// What the daemon knows of the workspace's membership status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceState {
    Active,
    Suspended,
    /// The account was removed from the workspace.
    Removed,
    /// The status could not be read (offline, an unknown value).
    Unverified,
}

/// The live session a replay would run under.
#[derive(Debug, Clone, Copy)]
pub struct Session<'a> {
    /// The signed-in account, `None` when signed out.
    pub signed_in_uid: Option<&'a str>,
    /// The tenant schema the daemon is bound to now.
    pub bound_schema: &'a str,
    pub workspace: WorkspaceState,
}

/// Why an intent waits (it is not failed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    SignedOut,
    /// A different account is signed in.
    OtherAccount,
    /// The daemon is bound to a different workspace than the one the intent was made for.
    OtherWorkspace,
    Suspended,
    /// The account was removed: the queue is dropped with the workspace, never replayed.
    Removed,
    /// The workspace status is not known yet.
    StatusUnverified,
}

/// Why an intent needs the author's confirmation before it is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmReason {
    /// Older than [`AGE_LIMIT`].
    TooOld { days: i64 },
    /// The target changed since it was asked.
    TargetChanged,
    /// An earlier change on the same person is held or was refused.
    EarlierOnSamePerson,
    /// The cloud's answers were not recognised often enough.
    AttemptsExhausted,
}

impl ConfirmReason {
    /// The short token recorded with a held intent (see `IntentStore::hold`).
    pub fn token(&self) -> &'static str {
        match self {
            Self::TooOld { .. } => "too_old",
            Self::TargetChanged => "target_changed",
            Self::EarlierOnSamePerson => "earlier_on_same_person",
            Self::AttemptsExhausted => "attempts_exhausted",
        }
    }
}

/// The first gate: may this intent be sent now?
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    Proceed,
    Hold(Hold),
    /// Not before this time (backoff).
    WaitUntil(DateTime<Utc>),
    NeedsConfirmation(ConfirmReason),
    /// Only a pending intent is replayed.
    NotPending,
}

/// Decide whether `intent` may be sent now. Order: the intent is pending; the session is
/// its author's and bound to its workspace and the workspace is active; the age gate
/// (skipped for a confirmed intent); the backoff time.
pub fn gate(intent: &Intent, session: &Session<'_>, now: DateTime<Utc>) -> Gate {
    if intent.state != IntentState::Pending {
        return Gate::NotPending;
    }
    match session.signed_in_uid {
        None => return Gate::Hold(Hold::SignedOut),
        Some(uid) if uid != intent.author_uid => return Gate::Hold(Hold::OtherAccount),
        Some(_) => {}
    }
    if session.bound_schema != intent.schema {
        return Gate::Hold(Hold::OtherWorkspace);
    }
    match session.workspace {
        WorkspaceState::Active => {}
        WorkspaceState::Suspended => return Gate::Hold(Hold::Suspended),
        WorkspaceState::Removed => return Gate::Hold(Hold::Removed),
        WorkspaceState::Unverified => return Gate::Hold(Hold::StatusUnverified),
    }
    let age = now - intent.created_at;
    if intent.confirmed_at.is_none() && age > AGE_LIMIT {
        return Gate::NeedsConfirmation(ConfirmReason::TooOld {
            days: age.num_days(),
        });
    }
    if let Some(at) = intent.next_attempt_at {
        if at > now {
            return Gate::WaitUntil(at);
        }
    }
    Gate::Proceed
}

/// Why the cloud (or the preflight) refuses an intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefuseReason {
    /// The account has no standing for this (not, or no longer, an owner or admin).
    NoPermission,
    /// A rule about the target (the owner cannot be removed).
    Rule,
    /// A precondition failed (the last-admin protection).
    Precondition,
    /// The request is invalid.
    Invalid,
    /// The person is already in the workspace with another role.
    AlreadyMemberWithRole(String),
    /// The person has not signed in yet, so has no role to change.
    NotSignedInYet,
    /// The person is no longer in the workspace.
    NoLongerInWorkspace,
}

impl RefuseReason {
    /// The short token recorded as the hint of a refusal the cloud did not word itself.
    pub fn token(&self) -> &'static str {
        match self {
            Self::NoPermission => "no_permission",
            Self::Rule => "rule",
            Self::Precondition => "precondition",
            Self::Invalid => "invalid",
            Self::AlreadyMemberWithRole(_) => "already_member_with_role",
            Self::NotSignedInYet => "not_signed_in_yet",
            Self::NoLongerInWorkspace => "no_longer_in_workspace",
        }
    }
}

/// The result of comparing an intent with the cloud's current people list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Preflight {
    Send,
    /// The wanted state already holds; the outcome word to record.
    AlreadyInEffect(&'static str),
    NeedsConfirmation(ConfirmReason),
    Refuse(RefuseReason),
}

/// Does this intent need the people list read before it is sent? Removals and role
/// changes always do; an add only when an earlier attempt left its outcome unknown.
///
/// Accepted limit of that add check: an add that landed with its answer lost, followed by
/// another admin removing the person, is re-added by the retry (the list then shows a
/// removed entry, which an add re-activates).
pub fn needs_preflight(intent: &Intent) -> bool {
    match intent.kind {
        IntentKind::RemovePerson
        | IntentKind::RemovePersonById
        | IntentKind::RemoveFromTenant
        | IntentKind::SetTenantRole => true,
        IntentKind::AddPerson => intent.attempts > 0,
        IntentKind::LeaveTenant => false,
    }
}

fn find_row<'a>(intent: &Intent, people: &'a [PersonRow]) -> Option<&'a PersonRow> {
    if let Some(address) = &intent.target_address {
        let want = address.trim().to_lowercase();
        return people
            .iter()
            .find(|p| p.email.trim().to_lowercase() == want);
    }
    let id = intent.target_person_id.as_deref()?;
    people.iter().find(|p| p.person_node_id == id)
}

fn base_matches(base: &IntentBase, row: &PersonRow) -> bool {
    base.status == row.status
        && base.role.as_deref().unwrap_or("") == row.role
        && base.claimed == row.claimed
}

/// Compare `intent` with the cloud's current people list `people` (read just now).
///
/// A confirmed intent skips the stale-state compare (the author has seen it) but not the
/// "already in effect" and refusal checks, which only say the work is done or impossible.
pub fn preflight(intent: &Intent, people: &[PersonRow]) -> Preflight {
    let row = find_row(intent, people);
    let confirmed = intent.confirmed_at.is_some();
    // Without a base there is nothing to say the person is as the author saw them, so an
    // existing row is treated as changed (the safe default for a destructive change; the
    // surface that records an intent supplies the base it showed).
    let changed =
        |row: &PersonRow| !confirmed && intent.base.as_ref().is_none_or(|b| !base_matches(b, row));
    match intent.kind {
        IntentKind::LeaveTenant => Preflight::Send,
        IntentKind::AddPerson => {
            let want = intent.role.as_deref().unwrap_or("");
            match row {
                Some(r) if r.status != "removed" && r.role == want => {
                    Preflight::AlreadyInEffect("already_in_effect")
                }
                Some(r) if r.status != "removed" => {
                    Preflight::Refuse(RefuseReason::AlreadyMemberWithRole(r.role.clone()))
                }
                // Absent or removed: adding (or re-adding) is what is asked.
                _ => Preflight::Send,
            }
        }
        IntentKind::RemovePerson | IntentKind::RemovePersonById | IntentKind::RemoveFromTenant => {
            match row {
                None => Preflight::AlreadyInEffect("already_removed"),
                Some(r) if r.status == "removed" => Preflight::AlreadyInEffect("already_removed"),
                Some(r) if changed(r) => Preflight::NeedsConfirmation(ConfirmReason::TargetChanged),
                Some(_) => Preflight::Send,
            }
        }
        IntentKind::SetTenantRole => {
            let want = intent.role.as_deref().unwrap_or("");
            match row {
                None => Preflight::Refuse(RefuseReason::NoLongerInWorkspace),
                Some(r) if r.status != "removed" && r.role == want => {
                    Preflight::AlreadyInEffect("already_in_effect")
                }
                // The cloud's role change does not check the person's status, so a removed
                // person would silently change role: refuse it here, with or without a base.
                Some(r) if r.status == "removed" => {
                    Preflight::Refuse(RefuseReason::NoLongerInWorkspace)
                }
                Some(r) if !r.claimed => Preflight::Refuse(RefuseReason::NotSignedInYet),
                Some(r) if changed(r) => Preflight::NeedsConfirmation(ConfirmReason::TargetChanged),
                Some(_) => Preflight::Send,
            }
        }
    }
}

/// The delay before retry number `retries` (0 for the first): [`RETRY_BASE`] doubled each
/// time, at most [`RETRY_CAP`].
pub fn backoff(retries: u32) -> Duration {
    let factor = 1u64.checked_shl(retries.min(20)).unwrap_or(u64::MAX);
    RETRY_BASE
        .checked_mul(u32::try_from(factor).unwrap_or(u32::MAX))
        .unwrap_or(RETRY_CAP)
        .min(RETRY_CAP)
}

/// What happens to an intent after the cloud answered it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The cloud accepted it; the outcome word it reported, when it reported one.
    Applied { outcome: Option<String> },
    /// The wanted state already holds (someone else did it, or an earlier attempt landed).
    AlreadyInEffect { outcome: &'static str },
    /// The cloud said no, and the request is not retried.
    Refused {
        reason: RefuseReason,
        /// A refusal of the account's standing: re-read the workspace status once before
        /// anything else is sent, because a removed admin is refused on everything.
        recheck_status: bool,
    },
    /// Transient: try again later; not a refusal.
    Retry { after: Duration, kind: &'static str },
    /// The token expired: refresh it and retry; wait for sign-in if the refresh is rejected.
    AuthExpired,
    /// The attempts ran out on answers that were not recognised.
    NeedsConfirmation(ConfirmReason),
    /// The answer says the person already exists (add): read the people list and call
    /// [`judge_exists`] with it.
    ReadThenDecide,
}

fn says_already_belongs(answer: &MembershipAnswer) -> bool {
    answer
        .message
        .as_deref()
        .is_some_and(|m| m.to_ascii_lowercase().contains("already belongs"))
}

/// Turn the answer to a send of `intent` into a [`Verdict`]. The backoff follows the
/// intent's recorded `retries`; the cap on unrecognised answers follows its separate
/// `unclassified` count (so earlier 503s do not use up the allowance for answers this code
/// does not recognise). `cloud_outcome` is the outcome word of a successful body, when it
/// had one.
pub fn judge(intent: &Intent, answer: &MembershipAnswer, cloud_outcome: Option<&str>) -> Verdict {
    let retries = intent.retries;
    let is_add = intent.kind == IntentKind::AddPerson;
    match answer.class {
        AnswerClass::Applied => match cloud_outcome {
            Some("already_removed") => Verdict::AlreadyInEffect {
                outcome: "already_removed",
            },
            other => Verdict::Applied {
                outcome: other.map(str::to_string),
            },
        },
        AnswerClass::Transient { retry_after } => Verdict::Retry {
            after: retry_after
                .unwrap_or_else(|| backoff(retries))
                .max(MIN_SPACING),
            kind: "transient",
        },
        AnswerClass::AuthExpired => Verdict::AuthExpired,
        AnswerClass::Refused(Refusal::Standing) => Verdict::Refused {
            reason: RefuseReason::NoPermission,
            recheck_status: true,
        },
        AnswerClass::Refused(Refusal::Rule) => Verdict::Refused {
            reason: RefuseReason::Rule,
            recheck_status: false,
        },
        AnswerClass::Refused(Refusal::Precondition) => Verdict::Refused {
            reason: RefuseReason::Precondition,
            recheck_status: false,
        },
        AnswerClass::Refused(Refusal::AlreadyExists) if is_add => Verdict::ReadThenDecide,
        // A duplicate on anything but an add is not something the table names.
        AnswerClass::Refused(Refusal::AlreadyExists) => Verdict::Refused {
            reason: RefuseReason::Invalid,
            recheck_status: false,
        },
        AnswerClass::Refused(Refusal::Invalid) if is_add && says_already_belongs(answer) => {
            Verdict::ReadThenDecide
        }
        AnswerClass::Refused(Refusal::Invalid) => Verdict::Refused {
            reason: RefuseReason::Invalid,
            recheck_status: false,
        },
        AnswerClass::Refused(Refusal::NotFound) => match intent.kind {
            // The person is gone: removing them is done. (Not for `remove_from_tenant`, which
            // deactivates the identity only: "no identity" there can mean a person who never
            // signed in, whose allow-list entry is still active, so it stays a refusal.)
            IntentKind::RemovePerson | IntentKind::RemovePersonById => Verdict::AlreadyInEffect {
                outcome: "already_removed",
            },
            IntentKind::SetTenantRole => Verdict::Refused {
                reason: RefuseReason::NotSignedInYet,
                recheck_status: false,
            },
            _ => Verdict::Refused {
                reason: RefuseReason::NoLongerInWorkspace,
                recheck_status: false,
            },
        },
        AnswerClass::Unclassified if intent.unclassified < MAX_UNCLASSIFIED_RETRIES => {
            Verdict::Retry {
                after: backoff(retries).max(MIN_SPACING),
                kind: ERROR_KIND_UNCLASSIFIED,
            }
        }
        AnswerClass::Unclassified => Verdict::NeedsConfirmation(ConfirmReason::AttemptsExhausted),
    }
}

/// The second half of an add that the cloud answered "already exists": decide from the
/// people list read afterwards. The wanted end state holding is "already in effect"
/// (this cannot tell the admin's own earlier, lost attempt from someone else's add; the end
/// state is the same); another role is a refusal that says which.
pub fn judge_exists(intent: &Intent, people: &[PersonRow]) -> Verdict {
    match preflight(intent, people) {
        Preflight::AlreadyInEffect(outcome) => Verdict::AlreadyInEffect { outcome },
        Preflight::Refuse(reason) => Verdict::Refused {
            reason,
            recheck_status: false,
        },
        // The list does not show the person: the cloud and the list disagree, so ask the
        // author rather than guess.
        _ => Verdict::NeedsConfirmation(ConfirmReason::TargetChanged),
    }
}

/// The next step for a whole queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// Nothing to do.
    Idle,
    /// A call is in flight (or its outcome is unknown after a restart): finish that first.
    InFlight(String),
    /// Send this intent (after its preflight when [`needs_preflight`]).
    Send(String),
    /// Move this intent to "needs your confirmation".
    Hold(String, ConfirmReason),
    /// The queue waits for a condition, not a time.
    Waiting(Hold),
    /// The queue waits until this time.
    WaitUntil(DateTime<Utc>),
}

/// Pick the next step. Intents are taken in the order they were made; only one call is
/// ever in flight.
///
/// Waits, and who they hold back:
/// - `queue_not_before` is the queue-wide next-call time: a 429 or 5xx answer (with its
///   `Retry-After`) backs off the whole queue, as the whole queue shares the one connection to
///   the cloud. Nothing is sent before it.
/// - Every other wait is per person. An intent that waits (its own backoff time, a holding
///   condition) or is held for confirmation blocks every LATER intent on the same person,
///   in the order made: otherwise "remove A" would run while an earlier "add A" is still
///   waiting to retry, and the add would then land after the removal. An unrelated person is
///   still sent. A blocked intent is skipped, except that an unconfirmed one behind a held
///   change is itself held for the author; a confirmed one behind a held change stays
///   pending, untouched, until the earlier change is resolved.
pub fn plan(
    intents: &[Intent],
    session: &Session<'_>,
    now: DateTime<Utc>,
    queue_not_before: Option<DateTime<Utc>>,
) -> Plan {
    let mut ordered: Vec<&Intent> = intents.iter().collect();
    ordered.sort_by_key(|i| i.seq);
    if let Some(i) = ordered.iter().find(|i| i.state == IntentState::Sending) {
        return Plan::InFlight(i.intent_id.clone());
    }
    if let Some(at) = queue_not_before.filter(|at| *at > now) {
        if ordered.iter().any(|i| i.state == IntentState::Pending) {
            return Plan::WaitUntil(at);
        }
        return Plan::Idle;
    }
    let mut earliest_wait: Option<DateTime<Utc>> = None;
    let mut waiting: Option<Hold> = None;
    let mut blocked: HashSet<String> = HashSet::new();
    let mut held_for_author: HashSet<String> = HashSet::new();
    for intent in ordered {
        let keys = intent.subject_keys();
        match intent.state {
            IntentState::NeedsConfirmation => {
                blocked.extend(keys.iter().cloned());
                held_for_author.extend(keys);
                continue;
            }
            IntentState::Pending => {}
            _ => continue,
        }
        if keys.iter().any(|k| blocked.contains(k)) {
            // Behind an earlier change on the same person that waits or is held.
            if intent.confirmed_at.is_none() && keys.iter().any(|k| held_for_author.contains(k)) {
                return Plan::Hold(intent.intent_id.clone(), ConfirmReason::EarlierOnSamePerson);
            }
            continue;
        }
        match gate(intent, session, now) {
            Gate::Proceed => return Plan::Send(intent.intent_id.clone()),
            Gate::NeedsConfirmation(r) => return Plan::Hold(intent.intent_id.clone(), r),
            Gate::Hold(h) => {
                waiting = waiting.or(Some(h));
                blocked.extend(keys);
            }
            Gate::WaitUntil(at) => {
                earliest_wait = Some(earliest_wait.map_or(at, |e| e.min(at)));
                blocked.extend(keys);
            }
            Gate::NotPending => {}
        }
    }
    match (waiting, earliest_wait) {
        (Some(h), _) => Plan::Waiting(h),
        (None, Some(at)) => Plan::WaitUntil(at),
        (None, None) => Plan::Idle,
    }
}

/// The queue-wide next-call time, from what the intents recorded: the latest
/// `next_attempt_at` of a pending intent whose last answer was transient (a 429, 5xx or
/// transport failure), clamped to `now` + [`RETRY_CAP`] so a clock that stepped forward
/// when the time was recorded cannot hold the queue for longer than the cap. `None` when no
/// such wait is in the future. A restart recomputes it from the same records.
pub fn derive_queue_not_before(intents: &[Intent], now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let cap = now + ChronoDuration::from_std(RETRY_CAP).unwrap_or(ChronoDuration::minutes(5));
    intents
        .iter()
        .filter(|i| {
            i.state == IntentState::Pending && i.last_error_kind.as_deref() == Some("transient")
        })
        .filter_map(|i| i.next_attempt_at)
        .filter(|at| *at > now)
        .max()
        .map(|at| at.min(cap))
}

/// The pending intents that must be held for confirmation because `refused` (an intent
/// that just finished as refused, or was held) came before them on the same person.
pub fn hold_dependents(refused: &Intent, intents: &[Intent]) -> Vec<String> {
    let keys = refused.subject_keys();
    if keys.is_empty() {
        return Vec::new();
    }
    intents
        .iter()
        .filter(|i| {
            i.seq > refused.seq
                && i.state == IntentState::Pending
                && i.confirmed_at.is_none()
                && i.subject_keys().iter().any(|k| keys.contains(k))
        })
        .map(|i| i.intent_id.clone())
        .collect()
}

/// What to do with the open intents when a new one is about to be recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Collapse {
    /// Record it as asked.
    Record,
    /// "Add X" then "remove X" before the add was ever sent: nothing ever happened in the
    /// cloud, so cancel the add and do not record the removal.
    CancelBoth { cancel: String },
    /// A later role change for the same person replaces the unsent earlier one: cancel the
    /// earlier and record the new.
    ReplaceEarlier { cancel: String },
}

/// The latest open intent about the same person as `new`, if any (a key in common).
fn latest_same_subject<'a>(existing: &'a [Intent], new: &NewIntent) -> Option<&'a Intent> {
    let keys = subject_keys_of(
        new.target_address.as_deref(),
        new.target_person_id
            .as_deref()
            .or(new.subject_person_id.as_deref()),
    );
    if keys.is_empty() {
        return None;
    }
    existing
        .iter()
        .filter(|i| !i.state.is_finished() && i.subject_keys().iter().any(|k| keys.contains(k)))
        .max_by_key(|i| i.seq)
}

/// The collapse rules. Only a change that never left the device collapses (pending, never
/// attempted, never held). "Remove X" then "add X" is NOT collapsed: the removal has real
/// effect (the person's devices wipe the workspace), so both are kept, in order.
pub fn collapse_for(existing: &[Intent], new: &NewIntent) -> Collapse {
    let Some(prev) = latest_same_subject(existing, new) else {
        return Collapse::Record;
    };
    let unsent = prev.state == IntentState::Pending && prev.attempts == 0;
    if !unsent {
        return Collapse::Record;
    }
    match (prev.kind, new.kind) {
        (IntentKind::AddPerson, IntentKind::RemovePerson | IntentKind::RemovePersonById) => {
            Collapse::CancelBoth {
                cancel: prev.intent_id.clone(),
            }
        }
        (IntentKind::SetTenantRole, IntentKind::SetTenantRole) => Collapse::ReplaceEarlier {
            cancel: prev.intent_id.clone(),
        },
        _ => Collapse::Record,
    }
}

/// A role change cannot be queued for a person who has not signed in (the cloud has no
/// identity row to change: it answers "not found"). Judged on the cached people list;
/// without a cached row the cloud decides at replay.
pub fn can_queue_role_change(
    person_id: &str,
    cached: Option<&[PersonRow]>,
) -> Result<(), RefuseReason> {
    match cached.and_then(|rows| rows.iter().find(|r| r.person_node_id == person_id)) {
        Some(r) if !r.claimed && r.status != "removed" => Err(RefuseReason::NotSignedInYet),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership_answer::classify_membership_answer;
    use crate::membership_intents::{IntentResult, IntentStore};
    use tempfile::tempdir;

    /// `judge` with the retry counters set to `n` (both the backoff and the cap input).
    fn judge(i: &Intent, a: &MembershipAnswer, outcome: Option<&str>, n: u32) -> Verdict {
        let mut i = i.clone();
        i.retries = n;
        i.unclassified = n;
        super::judge(&i, a, outcome)
    }

    /// `plan` with no queue-wide wait.
    fn plan(intents: &[Intent], session: &Session<'_>, now: DateTime<Utc>) -> Plan {
        super::plan(intents, session, now, None)
    }

    fn t(day: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + ChronoDuration::days(day)
    }

    fn new_intent(
        id: &str,
        kind: IntentKind,
        addr: Option<&str>,
        pid: Option<&str>,
        role: Option<&str>,
    ) -> NewIntent {
        NewIntent {
            intent_id: id.into(),
            kind,
            target_address: addr.map(Into::into),
            target_person_id: pid.map(Into::into),
            role: role.map(Into::into),
            author_uid: "uid-1".into(),
            author_person_id: None,
            subject_person_id: None,
            schema: "tenant_a".into(),
            base: None,
        }
    }

    /// Records `new` into a fresh store and returns the stored intent.
    fn mk(n: NewIntent, base: Option<IntentBase>, at: DateTime<Utc>) -> Intent {
        let dir = tempdir().unwrap();
        let (mut s, _) = IntentStore::open(dir.path(), "uid-1", "db-1", at).unwrap();
        let mut n = n;
        n.base = base;
        s.enqueue(n, at).unwrap().0
    }

    fn add_i(addr: &str, role: &str) -> Intent {
        mk(
            new_intent("i", IntentKind::AddPerson, Some(addr), None, Some(role)),
            None,
            t(0),
        )
    }

    fn remove_i(addr: &str, base: Option<IntentBase>) -> Intent {
        mk(
            new_intent("i", IntentKind::RemovePerson, Some(addr), None, None),
            base,
            t(0),
        )
    }

    fn role_i(pid: &str, role: &str, base: Option<IntentBase>) -> Intent {
        mk(
            new_intent("i", IntentKind::SetTenantRole, None, Some(pid), Some(role)),
            base,
            t(0),
        )
    }

    fn row(email: &str, role: &str, status: &str, claimed: bool) -> PersonRow {
        PersonRow {
            email: email.into(),
            role: role.into(),
            status: status.into(),
            claimed,
            person_node_id: format!("p-{email}"),
        }
    }

    fn base(status: &str, role: &str, claimed: bool) -> IntentBase {
        IntentBase {
            status: status.into(),
            role: Some(role.into()),
            claimed,
            read_at: t(0),
        }
    }

    fn session(
        uid: Option<&'static str>,
        schema: &'static str,
        ws: WorkspaceState,
    ) -> Session<'static> {
        Session {
            signed_in_uid: uid,
            bound_schema: schema,
            workspace: ws,
        }
    }

    fn ok_session() -> Session<'static> {
        session(Some("uid-1"), "tenant_a", WorkspaceState::Active)
    }

    // ---- gate ----

    #[test]
    fn a_pending_intent_for_the_signed_in_author_in_its_workspace_proceeds() {
        assert_eq!(
            gate(&add_i("a@x.com", "member"), &ok_session(), t(1)),
            Gate::Proceed
        );
    }

    #[test]
    fn the_gate_holds_for_each_missing_precondition() {
        let i = add_i("a@x.com", "member");
        for (s, want) in [
            (
                session(None, "tenant_a", WorkspaceState::Active),
                Hold::SignedOut,
            ),
            (
                session(Some("uid-2"), "tenant_a", WorkspaceState::Active),
                Hold::OtherAccount,
            ),
            (
                session(Some("uid-1"), "tenant_b", WorkspaceState::Active),
                Hold::OtherWorkspace,
            ),
            (
                session(Some("uid-1"), "tenant_a", WorkspaceState::Suspended),
                Hold::Suspended,
            ),
            (
                session(Some("uid-1"), "tenant_a", WorkspaceState::Removed),
                Hold::Removed,
            ),
            (
                session(Some("uid-1"), "tenant_a", WorkspaceState::Unverified),
                Hold::StatusUnverified,
            ),
        ] {
            assert_eq!(gate(&i, &s, t(1)), Gate::Hold(want));
        }
    }

    #[test]
    fn the_age_gate_is_exactly_seven_days_and_a_confirmed_intent_skips_it() {
        let mut i = add_i("a@x.com", "member");
        assert_eq!(
            gate(&i, &ok_session(), t(7)),
            Gate::Proceed,
            "exactly 7 days is allowed"
        );
        assert_eq!(
            gate(&i, &ok_session(), t(7) + ChronoDuration::seconds(1)),
            Gate::NeedsConfirmation(ConfirmReason::TooOld { days: 7 })
        );
        assert_eq!(
            gate(&i, &ok_session(), t(30)),
            Gate::NeedsConfirmation(ConfirmReason::TooOld { days: 30 })
        );
        i.confirmed_at = Some(t(20));
        assert_eq!(gate(&i, &ok_session(), t(30)), Gate::Proceed);
    }

    #[test]
    fn a_holding_condition_wins_over_the_age_gate() {
        let i = add_i("a@x.com", "member");
        assert_eq!(
            gate(
                &i,
                &session(None, "tenant_a", WorkspaceState::Active),
                t(30)
            ),
            Gate::Hold(Hold::SignedOut)
        );
    }

    #[test]
    fn the_backoff_time_is_respected_and_a_past_one_is_not() {
        let mut i = add_i("a@x.com", "member");
        i.next_attempt_at = Some(t(1) + ChronoDuration::seconds(30));
        assert_eq!(
            gate(&i, &ok_session(), t(1)),
            Gate::WaitUntil(t(1) + ChronoDuration::seconds(30))
        );
        assert_eq!(
            gate(&i, &ok_session(), t(1) + ChronoDuration::seconds(30)),
            Gate::Proceed
        );
    }

    #[test]
    fn only_a_pending_intent_is_gated() {
        for state in [
            IntentState::Sending,
            IntentState::NeedsConfirmation,
            IntentState::Applied,
            IntentState::Refused,
            IntentState::Cancelled,
            IntentState::Expired,
        ] {
            let mut i = add_i("a@x.com", "member");
            i.state = state;
            assert_eq!(gate(&i, &ok_session(), t(1)), Gate::NotPending, "{state:?}");
        }
    }

    // ---- preflight ----

    #[test]
    fn which_intents_need_a_preflight_read() {
        assert!(!needs_preflight(&add_i("a@x.com", "member")));
        let mut retried = add_i("a@x.com", "member");
        retried.attempts = 1;
        assert!(needs_preflight(&retried), "an add with an unknown outcome");
        assert!(needs_preflight(&remove_i("a@x.com", None)));
        assert!(needs_preflight(&role_i("p-a@x.com", "admin", None)));
        let leave = mk(
            new_intent("i", IntentKind::LeaveTenant, None, None, None),
            None,
            t(0),
        );
        assert!(!needs_preflight(&leave));
        let by_id = mk(
            new_intent("i", IntentKind::RemovePersonById, None, Some("p1"), None),
            None,
            t(0),
        );
        assert!(needs_preflight(&by_id));
        let from = mk(
            new_intent("i", IntentKind::RemoveFromTenant, None, Some("p1"), None),
            None,
            t(0),
        );
        assert!(needs_preflight(&from));
    }

    #[test]
    fn a_removal_is_sent_when_the_person_is_as_the_author_saw_them() {
        let i = remove_i("Bob@X.com", Some(base("active", "member", true)));
        let people = [row("bob@x.com", "member", "active", true)];
        assert_eq!(preflight(&i, &people), Preflight::Send);
    }

    #[test]
    fn a_removal_of_someone_already_removed_or_gone_is_already_in_effect() {
        let i = remove_i("bob@x.com", Some(base("active", "member", true)));
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "removed", true)]),
            Preflight::AlreadyInEffect("already_removed")
        );
        assert_eq!(
            preflight(&i, &[]),
            Preflight::AlreadyInEffect("already_removed")
        );
    }

    #[test]
    fn a_removal_of_someone_who_changed_needs_confirmation_for_each_changed_field() {
        let i = remove_i("bob@x.com", Some(base("active", "member", true)));
        for changed in [
            row("bob@x.com", "tenant_admin", "active", true),
            row("bob@x.com", "member", "other", true),
            row("bob@x.com", "member", "active", false),
        ] {
            assert_eq!(
                preflight(&i, &[changed]),
                Preflight::NeedsConfirmation(ConfirmReason::TargetChanged)
            );
        }
        // Without a base there is nothing to say the person is as the author saw them:
        // an existing row needs the author's confirmation, a missing one is already done.
        let no_base = remove_i("bob@x.com", None);
        assert_eq!(
            preflight(&no_base, &[row("bob@x.com", "member", "active", true)]),
            Preflight::NeedsConfirmation(ConfirmReason::TargetChanged)
        );
        assert_eq!(
            preflight(&no_base, &[]),
            Preflight::AlreadyInEffect("already_removed")
        );
    }

    #[test]
    fn a_confirmed_removal_skips_the_changed_compare() {
        let mut i = remove_i("bob@x.com", Some(base("active", "member", true)));
        i.confirmed_at = Some(t(1));
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "tenant_admin", "active", true)]),
            Preflight::Send
        );
        // But "already removed" still stops it.
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "removed", true)]),
            Preflight::AlreadyInEffect("already_removed")
        );
    }

    #[test]
    fn a_removal_by_person_id_compares_the_same_way() {
        let i = mk(
            new_intent(
                "i",
                IntentKind::RemovePersonById,
                None,
                Some("p-bob@x.com"),
                None,
            ),
            Some(base("active", "member", true)),
            t(0),
        );
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "active", true)]),
            Preflight::Send
        );
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "removed", true)]),
            Preflight::AlreadyInEffect("already_removed")
        );
    }

    #[test]
    fn a_role_change_to_the_role_the_person_already_has_is_already_in_effect() {
        let i = role_i(
            "p-bob@x.com",
            "tenant_admin",
            Some(base("active", "member", true)),
        );
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "tenant_admin", "active", true)]),
            Preflight::AlreadyInEffect("already_in_effect")
        );
    }

    #[test]
    fn a_role_change_for_a_missing_or_unsigned_person_is_refused() {
        let i = role_i(
            "p-bob@x.com",
            "tenant_admin",
            Some(base("active", "member", true)),
        );
        assert_eq!(
            preflight(&i, &[]),
            Preflight::Refuse(RefuseReason::NoLongerInWorkspace)
        );
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "active", false)]),
            Preflight::Refuse(RefuseReason::NotSignedInYet)
        );
    }

    #[test]
    fn a_role_change_for_someone_who_changed_needs_confirmation() {
        let i = role_i(
            "p-bob@x.com",
            "tenant_admin",
            Some(base("active", "member", true)),
        );
        // A removed person is refused outright (see the dedicated test); a changed role or
        // status asks the author; an unchanged person is sent.
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "owner", "active", true)]),
            Preflight::NeedsConfirmation(ConfirmReason::TargetChanged)
        );
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "other", true)]),
            Preflight::NeedsConfirmation(ConfirmReason::TargetChanged)
        );
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "active", true)]),
            Preflight::Send
        );
    }

    #[test]
    fn an_add_is_checked_against_the_list_only_for_what_already_holds() {
        let i = add_i("a@x.com", "member");
        assert_eq!(preflight(&i, &[]), Preflight::Send);
        assert_eq!(
            preflight(&i, &[row("A@x.com", "member", "active", false)]),
            Preflight::AlreadyInEffect("already_in_effect")
        );
        assert_eq!(
            preflight(&i, &[row("a@x.com", "tenant_admin", "active", true)]),
            Preflight::Refuse(RefuseReason::AlreadyMemberWithRole("tenant_admin".into()))
        );
        // A removed entry is re-added.
        assert_eq!(
            preflight(&i, &[row("a@x.com", "member", "removed", true)]),
            Preflight::Send
        );
        // A leave has nothing to compare.
        let leave = mk(
            new_intent("i", IntentKind::LeaveTenant, None, None, None),
            None,
            t(0),
        );
        assert_eq!(preflight(&leave, &[]), Preflight::Send);
    }

    #[test]
    fn a_role_change_for_a_removed_person_is_refused_with_or_without_a_base() {
        let removed = [row("bob@x.com", "member", "removed", true)];
        for b in [
            None,
            Some(base("active", "member", true)),
            Some(base("removed", "member", true)),
        ] {
            let i = role_i("p-bob@x.com", "tenant_admin", b);
            assert_eq!(
                preflight(&i, &removed),
                Preflight::Refuse(RefuseReason::NoLongerInWorkspace)
            );
        }
        // An unsigned (never claimed) person who is not removed is still "not signed in yet".
        let i = role_i("p-bob@x.com", "tenant_admin", None);
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "active", false)]),
            Preflight::Refuse(RefuseReason::NotSignedInYet)
        );
    }

    #[test]
    fn a_role_change_without_a_base_for_an_existing_person_needs_confirmation() {
        let i = role_i("p-bob@x.com", "tenant_admin", None);
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "member", "active", true)]),
            Preflight::NeedsConfirmation(ConfirmReason::TargetChanged)
        );
        // A confirmed intent skips the compare.
        let mut c = i.clone();
        c.confirmed_at = Some(t(1));
        assert_eq!(
            preflight(&c, &[row("bob@x.com", "member", "active", true)]),
            Preflight::Send
        );
        // The same role already holds: nothing to confirm.
        assert_eq!(
            preflight(&i, &[row("bob@x.com", "tenant_admin", "active", true)]),
            Preflight::AlreadyInEffect("already_in_effect")
        );
    }

    #[test]
    fn earlier_503s_do_not_use_up_the_allowance_for_unrecognised_answers() {
        let i = add_i("a@x.com", "member");
        let weird = ans(400, &refusal("XX000", None, "odd"));
        let with = |retries: u32, unclassified: u32| {
            let mut i = i.clone();
            i.retries = retries;
            i.unclassified = unclassified;
            super::judge(&i, &weird, None)
        };
        // 24 transient retries, then the first unrecognised answer: a retry.
        assert!(matches!(
            with(24, 0),
            Verdict::Retry {
                kind: "unclassified",
                ..
            }
        ));
        // 24 unrecognised answers recorded (the cap is exact): the 25th is the author's.
        assert!(matches!(
            with(24, MAX_UNCLASSIFIED_RETRIES - 1),
            Verdict::Retry { .. }
        ));
        assert_eq!(
            with(24, MAX_UNCLASSIFIED_RETRIES),
            Verdict::NeedsConfirmation(ConfirmReason::AttemptsExhausted)
        );
        assert_eq!(
            with(500, MAX_UNCLASSIFIED_RETRIES),
            Verdict::NeedsConfirmation(ConfirmReason::AttemptsExhausted)
        );
    }

    // ---- backoff ----

    #[test]
    fn the_backoff_doubles_from_two_seconds_to_five_minutes() {
        let secs: Vec<u64> = (0..10).map(|n| backoff(n).as_secs()).collect();
        assert_eq!(secs, vec![2, 4, 8, 16, 32, 64, 128, 256, 300, 300]);
        assert_eq!(backoff(1000), RETRY_CAP);
        assert_eq!(backoff(u32::MAX), RETRY_CAP);
    }

    // ---- judge ----

    fn ans(status: u16, body: &str) -> MembershipAnswer {
        classify_membership_answer(status, body, None)
    }

    fn refusal(code: &str, hint: Option<&str>, msg: &str) -> String {
        let mut v = serde_json::json!({"code": code, "message": msg});
        if let Some(h) = hint {
            v["hint"] = h.into();
        }
        v.to_string()
    }

    #[test]
    fn a_2xx_is_applied_with_the_outcome_word_and_already_removed_is_in_effect() {
        let i = remove_i("a@x.com", None);
        assert_eq!(
            judge(&i, &ans(200, "{}"), Some("removed"), 0),
            Verdict::Applied {
                outcome: Some("removed".into())
            }
        );
        assert_eq!(
            judge(&i, &ans(200, "{}"), None, 0),
            Verdict::Applied { outcome: None }
        );
        assert_eq!(
            judge(&i, &ans(200, "{}"), Some("already_removed"), 0),
            Verdict::AlreadyInEffect {
                outcome: "already_removed"
            }
        );
    }

    #[test]
    fn a_429_5xx_and_transport_failure_retry_with_backoff_and_record_no_refusal() {
        let i = add_i("a@x.com", "member");
        let retry = |a: &MembershipAnswer, n| judge(&i, a, None, n);
        assert_eq!(
            retry(&ans(503, ""), 0),
            Verdict::Retry {
                after: Duration::from_secs(2),
                kind: "transient"
            }
        );
        assert_eq!(
            retry(&ans(500, ""), 3),
            Verdict::Retry {
                after: Duration::from_secs(16),
                kind: "transient"
            }
        );
        assert_eq!(
            retry(&crate::membership_answer::classify_transport_failure(), 1),
            Verdict::Retry {
                after: Duration::from_secs(4),
                kind: "transient"
            }
        );
        // Retry-After wins over the backoff, and the spacing is the floor.
        let with_after = classify_membership_answer(429, "", Some("45"));
        assert_eq!(
            retry(&with_after, 0),
            Verdict::Retry {
                after: Duration::from_secs(45),
                kind: "transient"
            }
        );
        // Transient answers never exhaust: still retrying at a huge count.
        assert!(matches!(retry(&ans(503, ""), 500), Verdict::Retry { .. }));
    }

    #[test]
    fn an_expired_token_is_not_a_refusal() {
        let i = add_i("a@x.com", "member");
        assert_eq!(judge(&i, &ans(401, ""), None, 0), Verdict::AuthExpired);
    }

    #[test]
    fn a_standing_refusal_is_refused_and_asks_for_one_status_recheck() {
        let i = add_i("a@x.com", "tenant_admin");
        assert_eq!(
            judge(
                &i,
                &ans(403, &refusal("42501", Some("access_refused"), "no")),
                None,
                0
            ),
            Verdict::Refused {
                reason: RefuseReason::NoPermission,
                recheck_status: true
            }
        );
    }

    #[test]
    fn a_rule_a_precondition_and_an_invalid_request_are_final_refusals() {
        let i = remove_i("a@x.com", None);
        for (body, reason) in [
            (
                refusal("42501", None, "the owner cannot be removed"),
                RefuseReason::Rule,
            ),
            (
                refusal("23514", Some("last_admin"), "last"),
                RefuseReason::Precondition,
            ),
            (refusal("22023", None, "bad role"), RefuseReason::Invalid),
        ] {
            assert_eq!(
                judge(&i, &ans(400, &body), None, 0),
                Verdict::Refused {
                    reason,
                    recheck_status: false
                }
            );
        }
    }

    #[test]
    fn an_add_that_the_cloud_says_exists_reads_the_list_then_decides() {
        let i = add_i("a@x.com", "member");
        assert_eq!(
            judge(
                &i,
                &ans(
                    409,
                    &refusal("23505", None, "that email is already a person")
                ),
                None,
                0
            ),
            Verdict::ReadThenDecide
        );
        assert_eq!(
            judge(
                &i,
                &ans(
                    400,
                    &refusal("22023", None, "that address already belongs to a person")
                ),
                None,
                0
            ),
            Verdict::ReadThenDecide
        );
        // Another 22023 is a plain invalid request.
        assert_eq!(
            judge(
                &i,
                &ans(
                    400,
                    &refusal("22023", None, "a valid email address is required")
                ),
                None,
                0
            ),
            Verdict::Refused {
                reason: RefuseReason::Invalid,
                recheck_status: false
            }
        );
        // A duplicate on a non-add is not an add exists.
        let r = remove_i("a@x.com", None);
        assert_eq!(
            judge(&r, &ans(409, &refusal("23505", None, "dup")), None, 0),
            Verdict::Refused {
                reason: RefuseReason::Invalid,
                recheck_status: false
            }
        );
    }

    #[test]
    fn the_second_half_of_an_exists_answer_decides_from_the_list() {
        let i = add_i("a@x.com", "member");
        assert_eq!(
            judge_exists(&i, &[row("a@x.com", "member", "active", false)]),
            Verdict::AlreadyInEffect {
                outcome: "already_in_effect"
            }
        );
        assert_eq!(
            judge_exists(&i, &[row("a@x.com", "tenant_admin", "active", true)]),
            Verdict::Refused {
                reason: RefuseReason::AlreadyMemberWithRole("tenant_admin".into()),
                recheck_status: false
            }
        );
        // The cloud said it exists but the list does not show it: ask the author.
        assert_eq!(
            judge_exists(&i, &[]),
            Verdict::NeedsConfirmation(ConfirmReason::TargetChanged)
        );
    }

    #[test]
    fn not_found_is_in_effect_for_a_removal_and_a_refusal_for_a_role_change() {
        let nf = ans(400, &refusal("P0002", None, "no such identity"));
        for kind_intent in [
            remove_i("a@x.com", None),
            mk(
                new_intent("i", IntentKind::RemovePersonById, None, Some("p"), None),
                None,
                t(0),
            ),
        ] {
            assert_eq!(
                judge(&kind_intent, &nf, None, 0),
                Verdict::AlreadyInEffect {
                    outcome: "already_removed"
                }
            );
        }
        // `remove_from_tenant` and a leave stay refusals: no identity does not mean no entry.
        for kind_intent in [
            mk(
                new_intent("i", IntentKind::RemoveFromTenant, None, Some("p"), None),
                None,
                t(0),
            ),
            mk(
                new_intent("i", IntentKind::LeaveTenant, None, None, None),
                None,
                t(0),
            ),
        ] {
            assert_eq!(
                judge(&kind_intent, &nf, None, 0),
                Verdict::Refused {
                    reason: RefuseReason::NoLongerInWorkspace,
                    recheck_status: false
                }
            );
        }
        assert_eq!(
            judge(&role_i("p", "admin", None), &nf, None, 0),
            Verdict::Refused {
                reason: RefuseReason::NotSignedInYet,
                recheck_status: false
            }
        );
        assert_eq!(
            judge(&add_i("a@x.com", "member"), &nf, None, 0),
            Verdict::Refused {
                reason: RefuseReason::NoLongerInWorkspace,
                recheck_status: false
            }
        );
    }

    #[test]
    fn an_unrecognised_answer_retries_then_asks_the_author() {
        let i = add_i("a@x.com", "member");
        let weird = ans(400, &refusal("XX000", None, "odd"));
        assert_eq!(
            judge(&i, &weird, None, 0),
            Verdict::Retry {
                after: Duration::from_secs(2),
                kind: "unclassified"
            }
        );
        assert!(matches!(
            judge(&i, &weird, None, MAX_UNCLASSIFIED_RETRIES - 1),
            Verdict::Retry { .. }
        ));
        assert_eq!(
            judge(&i, &weird, None, MAX_UNCLASSIFIED_RETRIES),
            Verdict::NeedsConfirmation(ConfirmReason::AttemptsExhausted)
        );
    }

    // ---- plan ----

    fn store_with(news: Vec<NewIntent>) -> (tempfile::TempDir, IntentStore) {
        let dir = tempdir().unwrap();
        let (mut s, _) = IntentStore::open(dir.path(), "uid-1", "db-1", t(0)).unwrap();
        for n in news {
            s.enqueue(n, t(0)).unwrap();
        }
        (dir, s)
    }

    #[test]
    fn an_empty_or_finished_queue_is_idle() {
        let (_d, mut s) = store_with(vec![new_intent(
            "a",
            IntentKind::AddPerson,
            Some("a@x.com"),
            None,
            Some("member"),
        )]);
        s.transition("a", IntentState::Applied, None, t(1)).unwrap();
        assert_eq!(plan(s.list(), &ok_session(), t(1)), Plan::Idle);
        assert_eq!(plan(&[], &ok_session(), t(1)), Plan::Idle);
    }

    #[test]
    fn the_oldest_pending_intent_is_sent_first_in_the_order_made() {
        let (_d, s) = store_with(vec![
            new_intent(
                "a",
                IntentKind::AddPerson,
                Some("a@x.com"),
                None,
                Some("member"),
            ),
            new_intent(
                "b",
                IntentKind::AddPerson,
                Some("b@x.com"),
                None,
                Some("member"),
            ),
        ]);
        assert_eq!(plan(s.list(), &ok_session(), t(1)), Plan::Send("a".into()));
        // The list order does not matter, the sequence does.
        let mut rev: Vec<Intent> = s.list().to_vec();
        rev.reverse();
        assert_eq!(plan(&rev, &ok_session(), t(1)), Plan::Send("a".into()));
    }

    #[test]
    fn one_call_is_in_flight_at_a_time_and_a_crashed_send_is_finished_first() {
        let (_d, mut s) = store_with(vec![
            new_intent(
                "a",
                IntentKind::AddPerson,
                Some("a@x.com"),
                None,
                Some("member"),
            ),
            new_intent(
                "b",
                IntentKind::AddPerson,
                Some("b@x.com"),
                None,
                Some("member"),
            ),
        ]);
        s.transition("b", IntentState::Sending, None, t(1)).unwrap();
        assert_eq!(
            plan(s.list(), &ok_session(), t(1)),
            Plan::InFlight("b".into())
        );
    }

    #[test]
    fn an_old_intent_is_held_for_confirmation_before_it_is_sent() {
        let (_d, s) = store_with(vec![new_intent(
            "a",
            IntentKind::AddPerson,
            Some("a@x.com"),
            None,
            Some("member"),
        )]);
        assert_eq!(
            plan(s.list(), &ok_session(), t(10)),
            Plan::Hold("a".into(), ConfirmReason::TooOld { days: 10 })
        );
    }

    #[test]
    fn the_queue_waits_for_a_condition_or_a_time() {
        let (_d, mut s) = store_with(vec![new_intent(
            "a",
            IntentKind::AddPerson,
            Some("a@x.com"),
            None,
            Some("member"),
        )]);
        assert_eq!(
            plan(
                s.list(),
                &session(None, "tenant_a", WorkspaceState::Active),
                t(1)
            ),
            Plan::Waiting(Hold::SignedOut)
        );
        let r = IntentResult {
            outcome: None,
            http_status: Some(503),
            code: None,
            hint: None,
            message: None,
            at: t(1),
        };
        s.record_attempt_result(
            "a",
            r,
            Some(t(1) + ChronoDuration::seconds(8)),
            Some("transient"),
        )
        .unwrap();
        assert_eq!(
            plan(s.list(), &ok_session(), t(1)),
            Plan::WaitUntil(t(1) + ChronoDuration::seconds(8))
        );
        assert_eq!(
            plan(s.list(), &ok_session(), t(1) + ChronoDuration::seconds(8)),
            Plan::Send("a".into())
        );
    }

    #[test]
    fn an_intent_held_for_confirmation_does_not_block_unrelated_ones() {
        let (_d, mut s) = store_with(vec![
            new_intent("a", IntentKind::RemovePerson, Some("a@x.com"), None, None),
            new_intent(
                "b",
                IntentKind::AddPerson,
                Some("b@x.com"),
                None,
                Some("member"),
            ),
        ]);
        s.transition("a", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        assert_eq!(plan(s.list(), &ok_session(), t(1)), Plan::Send("b".into()));
    }

    #[test]
    fn a_later_change_on_the_same_person_waits_behind_a_held_one() {
        let (_d, mut s) = store_with(vec![
            new_intent("a", IntentKind::RemovePerson, Some("Bob@x.com"), None, None),
            new_intent(
                "b",
                IntentKind::AddPerson,
                Some("bob@x.com"),
                None,
                Some("member"),
            ),
        ]);
        s.transition("a", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        assert_eq!(
            plan(s.list(), &ok_session(), t(1)),
            Plan::Hold("b".into(), ConfirmReason::EarlierOnSamePerson)
        );
    }

    #[test]
    fn a_confirmed_later_change_stays_behind_an_earlier_held_one_on_the_same_person() {
        let (_d, mut s) = store_with(vec![
            new_intent("a", IntentKind::RemovePerson, Some("bob@x.com"), None, None),
            new_intent(
                "b",
                IntentKind::AddPerson,
                Some("bob@x.com"),
                None,
                Some("member"),
            ),
        ]);
        s.transition("a", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        s.transition("b", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        s.confirm("b", t(2)).unwrap();
        // b is confirmed but a is still held: b is neither sent nor put back on hold.
        assert_eq!(plan(s.list(), &ok_session(), t(2)), Plan::Idle);
        // Once the author confirms a, a goes first and b follows it.
        s.confirm("a", t(3)).unwrap();
        assert_eq!(plan(s.list(), &ok_session(), t(3)), Plan::Send("a".into()));
        s.transition("a", IntentState::Applied, None, t(4)).unwrap();
        assert_eq!(plan(s.list(), &ok_session(), t(4)), Plan::Send("b".into()));
    }

    #[test]
    fn a_later_change_on_the_same_person_does_not_overtake_an_earlier_one_that_waits() {
        // Add A got a 503 an hour ago and retries in an hour; the author then asked to remove A.
        let (_d, mut s) = store_with(vec![
            new_intent(
                "add",
                IntentKind::AddPerson,
                Some("a@x.com"),
                None,
                Some("member"),
            ),
            new_intent("rm", IntentKind::RemovePerson, Some("A@x.com"), None, None),
            new_intent(
                "other",
                IntentKind::AddPerson,
                Some("b@x.com"),
                None,
                Some("member"),
            ),
        ]);
        let r = IntentResult {
            outcome: None,
            http_status: Some(503),
            code: None,
            hint: None,
            message: None,
            at: t(1),
        };
        s.transition("add", IntentState::Sending, None, t(1))
            .unwrap();
        s.transition("add", IntentState::Pending, None, t(1))
            .unwrap();
        s.record_attempt_result(
            "add",
            r,
            Some(t(1) + ChronoDuration::hours(1)),
            Some("transient"),
        )
        .unwrap();
        // The unrelated person is sent; the removal is not.
        assert_eq!(
            plan(s.list(), &ok_session(), t(1)),
            Plan::Send("other".into())
        );
        s.transition("other", IntentState::Applied, None, t(1))
            .unwrap();
        // Nothing else may go: the queue waits for the add's retry time.
        assert_eq!(
            plan(s.list(), &ok_session(), t(1)),
            Plan::WaitUntil(t(1) + ChronoDuration::hours(1))
        );
        // After that time the add goes first, then the removal.
        let later = t(1) + ChronoDuration::hours(1);
        assert_eq!(
            plan(s.list(), &ok_session(), later),
            Plan::Send("add".into())
        );
        s.transition("add", IntentState::Applied, None, later)
            .unwrap();
        assert_eq!(
            plan(s.list(), &ok_session(), later),
            Plan::Send("rm".into())
        );
    }

    #[test]
    fn the_queue_wide_next_call_time_holds_everything_back() {
        let (_d, s) = store_with(vec![
            new_intent(
                "a",
                IntentKind::AddPerson,
                Some("a@x.com"),
                None,
                Some("member"),
            ),
            new_intent(
                "b",
                IntentKind::AddPerson,
                Some("b@x.com"),
                None,
                Some("member"),
            ),
        ]);
        let until = t(1) + ChronoDuration::seconds(40);
        assert_eq!(
            super::plan(s.list(), &ok_session(), t(1), Some(until)),
            Plan::WaitUntil(until)
        );
        // At the time it goes; a past time is ignored; nothing pending means idle.
        assert_eq!(
            super::plan(s.list(), &ok_session(), until, Some(until)),
            Plan::Send("a".into())
        );
        assert_eq!(
            super::plan(s.list(), &ok_session(), t(2), Some(until)),
            Plan::Send("a".into())
        );
        assert_eq!(
            super::plan(&[], &ok_session(), t(1), Some(until)),
            Plan::Idle
        );
    }

    #[test]
    fn a_removal_by_person_id_does_not_overtake_a_waiting_add_by_address_for_the_same_person() {
        // Re-adding a removed person: the add knew the person id from the cached list.
        let (_d, mut s) = store_with(vec![
            NewIntent {
                subject_person_id: Some("p-bob".into()),
                ..new_intent(
                    "add",
                    IntentKind::AddPerson,
                    Some("bob@x.com"),
                    None,
                    Some("member"),
                )
            },
            new_intent(
                "rm",
                IntentKind::RemovePersonById,
                None,
                Some("p-bob"),
                None,
            ),
            new_intent(
                "other",
                IntentKind::AddPerson,
                Some("c@x.com"),
                None,
                Some("member"),
            ),
        ]);
        let r = IntentResult {
            outcome: None,
            http_status: Some(503),
            code: None,
            hint: None,
            message: None,
            at: t(1),
        };
        s.transition("add", IntentState::Sending, None, t(1))
            .unwrap();
        s.transition("add", IntentState::Pending, None, t(1))
            .unwrap();
        s.record_attempt_result(
            "add",
            r,
            Some(t(1) + ChronoDuration::hours(1)),
            Some("transient"),
        )
        .unwrap();
        // The removal must wait for the add; the unrelated person goes.
        assert_eq!(
            plan(s.list(), &ok_session(), t(1)),
            Plan::Send("other".into())
        );
        s.transition("other", IntentState::Applied, None, t(1))
            .unwrap();
        assert_eq!(
            plan(s.list(), &ok_session(), t(1)),
            Plan::WaitUntil(t(1) + ChronoDuration::hours(1))
        );
        // The same holds the other way round: an earlier removal by id holds a later add
        // by address that knew the id.
        let (_d2, mut s2) = store_with(vec![
            new_intent(
                "rm",
                IntentKind::RemovePersonById,
                None,
                Some("p-bob"),
                None,
            ),
            NewIntent {
                subject_person_id: Some("p-bob".into()),
                ..new_intent(
                    "add",
                    IntentKind::AddPerson,
                    Some("bob@x.com"),
                    None,
                    Some("member"),
                )
            },
        ]);
        s2.hold("rm", "target_changed").unwrap();
        assert_eq!(
            plan(s2.list(), &ok_session(), t(1)),
            Plan::Hold("add".into(), ConfirmReason::EarlierOnSamePerson)
        );
    }

    #[test]
    fn dependents_and_collapse_match_on_any_shared_key() {
        let (_d, s) = store_with(vec![
            NewIntent {
                subject_person_id: Some("p-bob".into()),
                ..new_intent(
                    "add",
                    IntentKind::AddPerson,
                    Some("bob@x.com"),
                    None,
                    Some("member"),
                )
            },
            new_intent(
                "rm",
                IntentKind::RemovePersonById,
                None,
                Some("p-bob"),
                None,
            ),
        ]);
        let add = s.get("add").unwrap().clone();
        assert_eq!(hold_dependents(&add, s.list()), vec!["rm".to_string()]);
        // An unsent add then a removal by id for the same person cancels both.
        let (_d2, s2) = store_with(vec![NewIntent {
            subject_person_id: Some("p-bob".into()),
            ..new_intent(
                "add",
                IntentKind::AddPerson,
                Some("bob@x.com"),
                None,
                Some("member"),
            )
        }]);
        let n = new_intent("n", IntentKind::RemovePersonById, None, Some("p-bob"), None);
        assert_eq!(
            collapse_for(s2.list(), &n),
            Collapse::CancelBoth {
                cancel: "add".into()
            }
        );
        // A different person does not match.
        let other = new_intent("n", IntentKind::RemovePersonById, None, Some("p-zed"), None);
        assert_eq!(collapse_for(s2.list(), &other), Collapse::Record);
    }

    #[test]
    fn the_queue_wide_wait_comes_from_the_recorded_times_and_is_clamped() {
        let (_d, mut s) = store_with(vec![
            new_intent(
                "a",
                IntentKind::AddPerson,
                Some("a@x.com"),
                None,
                Some("member"),
            ),
            new_intent(
                "b",
                IntentKind::AddPerson,
                Some("b@x.com"),
                None,
                Some("member"),
            ),
            new_intent(
                "c",
                IntentKind::AddPerson,
                Some("c@x.com"),
                None,
                Some("member"),
            ),
        ]);
        let r = IntentResult {
            outcome: None,
            http_status: Some(503),
            code: None,
            hint: None,
            message: None,
            at: t(1),
        };
        let rec = |s: &mut IntentStore, id: &str, at: DateTime<Utc>, kind: &str| {
            s.record_attempt_result(id, r.clone(), Some(at), Some(kind))
                .unwrap();
        };
        let now = t(1);
        assert_eq!(derive_queue_not_before(s.list(), now), None);
        rec(&mut s, "a", now + ChronoDuration::seconds(30), "transient");
        rec(&mut s, "b", now + ChronoDuration::seconds(90), "transient");
        // A wait that is not transient (unclassified, auth) is per intent, not queue-wide.
        rec(
            &mut s,
            "c",
            now + ChronoDuration::seconds(200),
            "unclassified",
        );
        assert_eq!(
            derive_queue_not_before(s.list(), now),
            Some(now + ChronoDuration::seconds(90))
        );
        // Times in the past are ignored.
        assert_eq!(
            derive_queue_not_before(s.list(), now + ChronoDuration::seconds(120)),
            None
        );
        // A time far in the future (a clock that stepped) is clamped to now + 5 minutes.
        rec(&mut s, "a", now + ChronoDuration::days(3), "transient");
        assert_eq!(
            derive_queue_not_before(s.list(), now),
            Some(now + ChronoDuration::seconds(300))
        );
        // A finished or held intent does not hold the queue.
        s.transition("a", IntentState::Cancelled, None, now)
            .unwrap();
        s.hold("b", "target_changed").unwrap();
        assert_eq!(derive_queue_not_before(s.list(), now), None);
    }

    #[test]
    fn reason_tokens_are_distinct_stable_words() {
        let confirm = [
            ConfirmReason::TooOld { days: 9 },
            ConfirmReason::TargetChanged,
            ConfirmReason::EarlierOnSamePerson,
            ConfirmReason::AttemptsExhausted,
        ];
        let tokens: Vec<_> = confirm.iter().map(|c| c.token()).collect();
        assert_eq!(
            tokens,
            [
                "too_old",
                "target_changed",
                "earlier_on_same_person",
                "attempts_exhausted"
            ]
        );
        let refuse = [
            RefuseReason::NoPermission,
            RefuseReason::Rule,
            RefuseReason::Precondition,
            RefuseReason::Invalid,
            RefuseReason::AlreadyMemberWithRole("x".into()),
            RefuseReason::NotSignedInYet,
            RefuseReason::NoLongerInWorkspace,
        ];
        let tokens: Vec<_> = refuse.iter().map(|c| c.token()).collect();
        assert_eq!(
            tokens,
            [
                "no_permission",
                "rule",
                "precondition",
                "invalid",
                "already_member_with_role",
                "not_signed_in_yet",
                "no_longer_in_workspace"
            ]
        );
    }

    // ---- dependents ----

    #[test]
    fn a_refused_intent_holds_the_later_pending_ones_on_the_same_person_only() {
        let (_d, mut s) = store_with(vec![
            new_intent(
                "a",
                IntentKind::AddPerson,
                Some("bob@x.com"),
                None,
                Some("member"),
            ),
            new_intent("b", IntentKind::RemovePerson, Some("Bob@x.com"), None, None),
            new_intent(
                "c",
                IntentKind::AddPerson,
                Some("carol@x.com"),
                None,
                Some("member"),
            ),
            new_intent("d", IntentKind::RemovePerson, Some("bob@x.com"), None, None),
        ]);
        s.transition("d", IntentState::Cancelled, None, t(1))
            .unwrap();
        let refused = s.get("a").unwrap().clone();
        assert_eq!(hold_dependents(&refused, s.list()), vec!["b".to_string()]);
        // Earlier ones and other people are never held.
        let c = s.get("c").unwrap().clone();
        assert!(hold_dependents(&c, s.list()).is_empty());
        let b = s.get("b").unwrap().clone();
        assert!(
            hold_dependents(&b, s.list()).is_empty(),
            "d is cancelled, a is earlier"
        );
        // An intent without a subject holds nothing.
        let (_d2, s2) = store_with(vec![new_intent(
            "l",
            IntentKind::LeaveTenant,
            None,
            None,
            None,
        )]);
        assert!(hold_dependents(s2.get("l").unwrap(), s2.list()).is_empty());
    }

    // ---- collapse ----

    #[test]
    fn add_then_remove_before_sending_cancels_both() {
        let (_d, s) = store_with(vec![new_intent(
            "a",
            IntentKind::AddPerson,
            Some("bob@x.com"),
            None,
            Some("member"),
        )]);
        let n = new_intent("n", IntentKind::RemovePerson, Some("BOB@x.com"), None, None);
        assert_eq!(
            collapse_for(s.list(), &n),
            Collapse::CancelBoth { cancel: "a".into() }
        );
    }

    #[test]
    fn remove_then_add_never_collapses() {
        let (_d, s) = store_with(vec![new_intent(
            "a",
            IntentKind::RemovePerson,
            Some("bob@x.com"),
            None,
            None,
        )]);
        let n = new_intent(
            "n",
            IntentKind::AddPerson,
            Some("bob@x.com"),
            None,
            Some("member"),
        );
        assert_eq!(collapse_for(s.list(), &n), Collapse::Record);
    }

    #[test]
    fn a_change_that_left_the_device_does_not_collapse() {
        let (_d, mut s) = store_with(vec![new_intent(
            "a",
            IntentKind::AddPerson,
            Some("bob@x.com"),
            None,
            Some("member"),
        )]);
        let n = new_intent("n", IntentKind::RemovePerson, Some("bob@x.com"), None, None);
        // Sent once (outcome unknown): attempted, so it is real.
        s.transition("a", IntentState::Sending, None, t(1)).unwrap();
        s.transition("a", IntentState::Pending, None, t(1)).unwrap();
        assert_eq!(collapse_for(s.list(), &n), Collapse::Record);
        // Held for confirmation: not unsent either.
        let (_d, mut s) = store_with(vec![new_intent(
            "a",
            IntentKind::AddPerson,
            Some("bob@x.com"),
            None,
            Some("member"),
        )]);
        s.transition("a", IntentState::NeedsConfirmation, None, t(1))
            .unwrap();
        assert_eq!(collapse_for(s.list(), &n), Collapse::Record);
        // Finished: not open.
        let (_d, mut s) = store_with(vec![new_intent(
            "a",
            IntentKind::AddPerson,
            Some("bob@x.com"),
            None,
            Some("member"),
        )]);
        s.transition("a", IntentState::Applied, None, t(1)).unwrap();
        assert_eq!(collapse_for(s.list(), &n), Collapse::Record);
    }

    #[test]
    fn only_the_latest_change_on_a_person_is_considered() {
        // add bob, remove bob (recorded because the add was sent), add bob again.
        let (_d, mut s) = store_with(vec![
            new_intent(
                "a",
                IntentKind::AddPerson,
                Some("bob@x.com"),
                None,
                Some("member"),
            ),
            new_intent("b", IntentKind::RemovePerson, Some("bob@x.com"), None, None),
        ]);
        s.transition("a", IntentState::Sending, None, t(1)).unwrap();
        s.transition("a", IntentState::Pending, None, t(1)).unwrap();
        let n = new_intent("n", IntentKind::RemovePerson, Some("bob@x.com"), None, None);
        // The latest open one on bob is the unsent removal, not the add.
        assert_eq!(collapse_for(s.list(), &n), Collapse::Record);
    }

    #[test]
    fn a_later_role_change_replaces_the_unsent_earlier_one() {
        let (_d, s) = store_with(vec![new_intent(
            "a",
            IntentKind::SetTenantRole,
            None,
            Some("p1"),
            Some("tenant_admin"),
        )]);
        let n = new_intent(
            "n",
            IntentKind::SetTenantRole,
            None,
            Some("p1"),
            Some("member"),
        );
        assert_eq!(
            collapse_for(s.list(), &n),
            Collapse::ReplaceEarlier { cancel: "a".into() }
        );
        let other = new_intent(
            "n",
            IntentKind::SetTenantRole,
            None,
            Some("p2"),
            Some("member"),
        );
        assert_eq!(collapse_for(s.list(), &other), Collapse::Record);
        assert_eq!(collapse_for(&[], &n), Collapse::Record);
        let leave = new_intent("n", IntentKind::LeaveTenant, None, None, None);
        assert_eq!(collapse_for(s.list(), &leave), Collapse::Record);
    }

    // ---- role change for an unsigned person ----

    #[test]
    fn a_role_change_cannot_be_queued_for_a_person_who_has_not_signed_in() {
        let people = [
            row("a@x.com", "member", "active", false),
            row("b@x.com", "member", "active", true),
            row("c@x.com", "member", "removed", false),
        ];
        assert_eq!(
            can_queue_role_change("p-a@x.com", Some(&people)),
            Err(RefuseReason::NotSignedInYet)
        );
        assert_eq!(can_queue_role_change("p-b@x.com", Some(&people)), Ok(()));
        // A removed row, an unknown person and no cache are left to the cloud.
        assert_eq!(can_queue_role_change("p-c@x.com", Some(&people)), Ok(()));
        assert_eq!(can_queue_role_change("p-zzz", Some(&people)), Ok(()));
        assert_eq!(can_queue_role_change("p-a@x.com", None), Ok(()));
    }
}
