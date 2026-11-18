//! The gRPC side of queued membership changes: recording a change, waiting a moment for the
//! replay worker's answer, and the calls that list, cancel, confirm, discard and watch the
//! queue.
//!
//! The handlers never send anything to the cloud themselves. A change is recorded in the
//! device-local queue, the worker is woken, and the handler waits a few seconds for the
//! worker's verdict so an online caller still sees the real outcome (a refusal comes back as
//! the error it always was). Past the wait, or offline, the answer says the change is queued.
//! A queued change is a request, never a grant.

use std::time::Duration;

use chrono::{DateTime, Utc};
use nodespace_sync::membership_intents::{
    Intent, IntentBase, IntentError, IntentKind, IntentState, NewIntent,
};
use nodespace_sync::membership_read_cache::{self, PersonRow};
use nodespace_sync::membership_replay::{
    can_queue_role_change, collapse_for, Collapse, RefuseReason,
};
use tokio::time::Instant;
use tonic::Status;

use super::grpc::{membership_error_status, people_status, MSG_ALREADY_IN_WORKSPACE};
use nodespace_sync::private_file::safe_key;

use super::identity::jwt_subject;
use super::CloudSyncSvc;
use crate::pb::{
    AddPersonResponse, GetCachedPeopleResponse, IntentInfo, ListIntentsResponse, MembershipAck,
    PersonEntry, RemovePersonResponse, TenantMember,
};

/// How long a call waits for the replay worker's answer before it says "queued".
pub(super) const ANSWER_WAIT: Duration = Duration::from_secs(3);

/// The words of a state, as the proto documents them.
pub(super) fn state_word(state: IntentState) -> &'static str {
    match state {
        IntentState::Pending => "pending",
        IntentState::Sending => "sending",
        IntentState::NeedsConfirmation => "needs_confirmation",
        IntentState::Applied => "applied",
        IntentState::Refused => "refused",
        IntentState::Cancelled => "cancelled",
        IntentState::Expired => "expired",
    }
}

fn kind_word(kind: IntentKind) -> &'static str {
    match kind {
        IntentKind::AddPerson => "add_person",
        IntentKind::RemovePerson => "remove_person",
        IntentKind::RemovePersonById => "remove_person_by_id",
        IntentKind::SetTenantRole => "set_tenant_role",
        IntentKind::RemoveFromTenant => "remove_from_tenant",
        IntentKind::LeaveTenant => "leave_tenant",
    }
}

/// A change to record.
pub(super) struct ChangeRequest {
    pub kind: IntentKind,
    pub address: Option<String>,
    pub person_id: Option<String>,
    pub role: Option<String>,
    /// The caller's key, empty for a fresh one.
    pub intent_id: String,
}

fn intent_status(e: IntentError) -> Status {
    match e {
        IntentError::QueueFull { .. } => Status::resource_exhausted(e.to_string()),
        IntentError::Invalid(_) => Status::invalid_argument(e.to_string()),
        IntentError::NotFound => Status::not_found("There is no such queued change."),
        IntentError::IllegalTransition { .. } => Status::failed_precondition(e.to_string()),
        IntentError::UnsupportedVersion { .. } | IntentError::Io(_) => {
            Status::internal(e.to_string())
        }
    }
}

fn ms(t: DateTime<Utc>) -> i64 {
    t.timestamp_millis()
}

pub(super) fn intent_info(i: &Intent) -> IntentInfo {
    let r = i.result.as_ref();
    IntentInfo {
        intent_id: i.intent_id.clone(),
        kind: kind_word(i.kind).into(),
        target_address: i.target_address.clone().unwrap_or_default(),
        target_person_id: i.target_person_id.clone().unwrap_or_default(),
        role: i.role.clone().unwrap_or_default(),
        state: state_word(i.state).into(),
        attempts: i.attempts,
        retries: i.retries,
        last_error_kind: i.last_error_kind.clone().unwrap_or_default(),
        result_outcome: r.and_then(|r| r.outcome.clone()).unwrap_or_default(),
        result_http_status: r.and_then(|r| r.http_status).map_or(0, u32::from),
        result_code: r.and_then(|r| r.code.clone()).unwrap_or_default(),
        result_hint: r.and_then(|r| r.hint.clone()).unwrap_or_default(),
        result_message: r.and_then(|r| r.message.clone()).unwrap_or_default(),
        created_at_ms: ms(i.created_at),
        finished_at_ms: i.finished_at.map_or(0, ms),
        next_attempt_at_ms: i.next_attempt_at.map_or(0, ms),
        result_shown: i.result_shown_at.is_some(),
    }
}

/// An intent's id, kind, state and counts without anything about the people it names.
fn redact(i: IntentInfo) -> IntentInfo {
    IntentInfo {
        target_address: String::new(),
        target_person_id: String::new(),
        role: String::new(),
        result_message: String::new(),
        result_outcome: String::new(),
        ..i
    }
}

/// Is the intent past what a waiting caller can use: finished, held for the author, or
/// retrying after a failed attempt?
fn settled(i: &Intent) -> bool {
    i.state.is_finished()
        || i.state == IntentState::NeedsConfirmation
        || (i.state == IntentState::Pending && i.retries > 0)
}

/// The status a refused change comes back as: the cloud's own refusal mapped as it always
/// was, or the status of the replay's own check.
pub(super) fn refusal_status(rpc: &str, i: &Intent) -> Status {
    let Some(r) = i.result.as_ref() else {
        return Status::internal("the change was refused without a reason");
    };
    if r.http_status.is_none() && r.code.is_none() {
        // The replay's own check (the people list showed the change cannot be made).
        let mapped = match r.hint.as_deref() {
            Some(t) if t == RefuseReason::NoLongerInWorkspace.token() => {
                Status::not_found("That person is no longer in the workspace.")
            }
            Some(t) if t == RefuseReason::NotSignedInYet.token() => Status::failed_precondition(
                "That person has not signed in yet, so their role cannot be changed.",
            ),
            Some(t) if t == RefuseReason::AlreadyMemberWithRole(String::new()).token() => {
                Status::already_exists(MSG_ALREADY_IN_WORKSPACE)
            }
            _ => Status::failed_precondition("The change cannot be made."),
        };
        return mapped;
    }
    // The cloud's text is dropped from the record once the result was shown (it can echo an
    // address), so a repeat of a refused call later answers with the same code and hint and
    // this plain text.
    let body = serde_json::json!({
        "code": r.code.clone().unwrap_or_default(),
        "message": r.message.clone().unwrap_or_else(|| "The cloud refused this change.".to_string()),
        "hint": r.hint.clone(),
    })
    .to_string();
    let status = membership_error_status(rpc, r.http_status.unwrap_or(400), &body);
    // The People wording applies to the two People calls only.
    if matches!(rpc, "add_person" | "remove_person") {
        people_status(status)
    } else {
        status
    }
}

/// An open (pending, sending or held) change that is exactly `new`: the same kind, person,
/// role, author and workspace. A double click without a key finds it instead of recording a
/// second one.
fn identical_open(existing: &[Intent], new: &NewIntent) -> Option<Intent> {
    let addr = |a: &Option<String>| a.as_ref().map(|a| a.trim().to_lowercase());
    existing
        .iter()
        .find(|i| {
            !i.state.is_finished()
                && i.kind == new.kind
                && addr(&i.target_address) == addr(&new.target_address)
                && i.target_person_id == new.target_person_id
                && i.role == new.role
                && i.author_uid == new.author_uid
                && i.schema == new.schema
        })
        .cloned()
}

fn person_row<'a>(
    rows: &'a [PersonRow],
    address: Option<&str>,
    person_id: Option<&str>,
) -> Option<&'a PersonRow> {
    if let Some(a) = address {
        let want = a.trim().to_lowercase();
        return rows.iter().find(|p| p.email.trim().to_lowercase() == want);
    }
    let id = person_id?;
    rows.iter().find(|p| p.person_node_id == id)
}

/// What the caller is told the change came to: the cloud's outcome word once it answered,
/// otherwise where the change stands.
fn outcome_word(i: &Intent) -> String {
    match i.state {
        IntentState::Applied => i
            .result
            .as_ref()
            .and_then(|r| r.outcome.clone())
            .unwrap_or_else(|| "applied".into()),
        IntentState::NeedsConfirmation => "needs_confirmation".into(),
        IntentState::Cancelled => "cancelled".into(),
        IntentState::Expired => "expired".into(),
        IntentState::Pending | IntentState::Sending => "queued".into(),
        IntentState::Refused => "refused".into(),
    }
}

/// The error a refused change comes back as; `None` for anything else (that is an answer).
pub(super) fn refusal_of(rpc: &str, i: &Intent) -> Option<Status> {
    (i.state == IntentState::Refused).then(|| refusal_status(rpc, i))
}

/// The address to answer with: the cloud's own normalised one, else the asked one lowercased.
fn answer_email(i: &Intent) -> String {
    i.cloud_email
        .clone()
        .or_else(|| i.target_address.as_ref().map(|a| a.to_lowercase()))
        .unwrap_or_default()
}

/// The person to answer with: the cloud's own, else the one the cached list knew.
fn answer_person(i: &Intent) -> String {
    i.cloud_person_id
        .clone()
        .or_else(|| i.subject_person_id.clone())
        .or_else(|| i.target_person_id.clone())
        .unwrap_or_default()
}

pub(super) fn add_response(i: &Intent) -> AddPersonResponse {
    AddPersonResponse {
        outcome: outcome_word(i),
        email: answer_email(i),
        role: i.role.clone().unwrap_or_default(),
        person_node_id: answer_person(i),
        intent_id: i.intent_id.clone(),
        intent_state: state_word(i.state).into(),
    }
}

pub(super) fn remove_response(i: &Intent) -> RemovePersonResponse {
    RemovePersonResponse {
        outcome: outcome_word(i),
        email: answer_email(i),
        person_node_id: answer_person(i),
        intent_id: i.intent_id.clone(),
        intent_state: state_word(i.state).into(),
    }
}

pub(super) fn ack(i: &Intent) -> MembershipAck {
    MembershipAck {
        detail: if i.state == IntentState::Applied {
            "ok".into()
        } else {
            outcome_word(i)
        },
        intent_id: i.intent_id.clone(),
        intent_state: state_word(i.state).into(),
    }
}

impl CloudSyncSvc {
    /// The signed-in account (the token's subject), `None` when signed out.
    pub(super) async fn caller_uid(&self) -> Option<String> {
        self.token_store
            .current()
            .await
            .and_then(|t| jwt_subject(&t.access_token))
    }

    /// The cached people list for the active database and workspace, if there is one.
    async fn cached_people(
        &self,
        account: &str,
        db_id: &str,
        schema: &str,
    ) -> Option<membership_read_cache::CachedRead<PersonRow>> {
        let (root, user, db, schema, account) = (
            self.state_root.clone(),
            safe_key(account),
            safe_key(db_id),
            schema.to_string(),
            account.to_string(),
        );
        tokio::task::spawn_blocking(move || {
            membership_read_cache::load(&root, &user, &db, &schema, &account)
        })
        .await
        .ok()?
        .ok()?
        .people
    }

    /// Record a change in the queue and wait up to [`ANSWER_WAIT`] for the replay worker's
    /// answer. Nothing is sent from here.
    pub(super) async fn record_membership_change(
        &self,
        req: ChangeRequest,
    ) -> Result<Intent, Status> {
        let author_uid = self
            .caller_uid()
            .await
            .ok_or_else(|| Status::unauthenticated("not signed in"))?;
        let schema = self.active_schema().await;
        let db_id = self.active_or_default_db_id().await;
        let cached = self.cached_people(&author_uid, &db_id, &schema).await;

        // What the author saw (the base the replay compares with), and the person id when the
        // list already knew it, so two changes about one person are recognised as such.
        let rows = cached.as_ref().map(|c| c.rows.as_slice());
        let row =
            rows.and_then(|r| person_row(r, req.address.as_deref(), req.person_id.as_deref()));
        let base = row.zip(cached.as_ref()).map(|(r, c)| IntentBase {
            status: r.status.clone(),
            role: Some(r.role.clone()),
            claimed: r.claimed,
            read_at: c.read_at,
        });
        let subject_person_id = match (&req.address, row) {
            (Some(_), Some(r)) if !r.person_node_id.is_empty() => Some(r.person_node_id.clone()),
            _ => None,
        };
        if req.kind == IntentKind::SetTenantRole {
            if let Some(id) = req.person_id.as_deref() {
                if can_queue_role_change(id, rows).is_err() {
                    return Err(Status::failed_precondition(
                        "That person has not signed in yet, so their role cannot be changed.",
                    ));
                }
            }
        }

        let key_was_given = !req.intent_id.trim().is_empty();
        let intent_id = if !key_was_given {
            uuid::Uuid::new_v4().to_string()
        } else {
            req.intent_id.trim().to_string()
        };
        let new = NewIntent {
            intent_id: intent_id.clone(),
            kind: req.kind,
            target_address: req.address.map(|a| a.trim().to_string()),
            target_person_id: req.person_id,
            role: req.role,
            author_uid,
            author_person_id: self.active_bound_person_id().await,
            subject_person_id,
            schema,
            base,
        };

        let queue = self.membership_queue.clone();
        // Subscribe before recording so no change is missed while waiting.
        let mut changes = queue.subscribe();
        let now = Utc::now();
        let (recorded, collapsed) = {
            let mut store = queue.lock(&db_id, now).await.map_err(intent_status)?;
            if store.get(&intent_id).is_some() {
                // A repeat of a key already recorded: the same change, never a second one.
                (store.enqueue(new, now).map_err(intent_status)?.0, false)
            } else if let Some(open) = (!key_was_given)
                .then(|| identical_open(store.list(), &new))
                .flatten()
            {
                // No key, and the very same change is already waiting (a double click): it is
                // that change.
                (open, false)
            } else {
                match collapse_for(store.list(), &new) {
                    // Nothing ever reaches the cloud: the add is cancelled and the removal is
                    // recorded as cancelled under its own key, in one write.
                    Collapse::CancelBoth { cancel } => (
                        store
                            .cancel_pair(&cancel, new, now)
                            .map_err(intent_status)?,
                        true,
                    ),
                    // The earlier change is cancelled and this one recorded in one write: if
                    // this one cannot be recorded the earlier one stays.
                    Collapse::ReplaceEarlier { cancel } => (
                        store
                            .replace_unsent(&cancel, new, now)
                            .map_err(intent_status)?,
                        false,
                    ),
                    Collapse::Record => (store.enqueue(new, now).map_err(intent_status)?.0, false),
                }
            }
        };
        queue.notify_changed();
        if collapsed {
            // Nothing is to be sent: the answer is the unsent change that was cancelled.
            return Ok(recorded);
        }
        queue.wake();

        // Wait for the worker's answer, a few seconds at most.
        let deadline = Instant::now() + ANSWER_WAIT;
        let mut current = recorded;
        loop {
            if settled(&current) {
                break;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            let woke = tokio::time::timeout(left, changes.changed()).await;
            if let Some(i) = self.fetch_intent(&db_id, &intent_id).await {
                current = i;
            }
            if !matches!(woke, Ok(Ok(()))) {
                break;
            }
        }
        if let Some(i) = self.fetch_intent(&db_id, &intent_id).await {
            current = i;
        }
        // The caller is about to be shown the result of a finished change: record that, which
        // drops the other person's address from the stored record. The caller still gets this
        // one answer in full.
        if current.state.is_finished() && current.result_shown_at.is_none() {
            if let Ok(mut store) = queue.lock(&db_id, Utc::now()).await {
                let _ = store.mark_result_shown(&intent_id, Utc::now());
            }
            queue.notify_changed();
        }
        Ok(current)
    }

    async fn fetch_intent(&self, db_id: &str, id: &str) -> Option<Intent> {
        let store = self.membership_queue.lock(db_id, Utc::now()).await.ok()?;
        store.get(id).cloned()
    }

    /// The caller must be the account that made the change.
    async fn authorize_intent(&self, intent: &Intent) -> Result<(), Status> {
        match self.caller_uid().await {
            None => Err(Status::unauthenticated(
                "Sign in to change a queued change.",
            )),
            Some(uid) if uid == intent.author_uid => Ok(()),
            Some(_) => Err(Status::permission_denied(
                "Only the person who asked for this change can change it.",
            )),
        }
    }

    pub(super) async fn intents_snapshot(&self) -> Result<ListIntentsResponse, Status> {
        let db_id = self.active_or_default_db_id().await;
        let uid = self.caller_uid().await;
        let store = self
            .membership_queue
            .lock(&db_id, Utc::now())
            .await
            .map_err(intent_status)?;
        // Signed in: this account's changes. Signed out: all of them, so the person can be
        // told changes are waiting for a sign-in.
        let intents = store
            .list()
            .iter()
            .filter(|i| uid.as_deref().is_none_or(|u| u == i.author_uid))
            .map(|i| {
                let info = intent_info(i);
                // Signed out nobody has proved who they are: the state and counts only, never
                // the other people's addresses or the cloud's words about them.
                if uid.is_none() {
                    redact(info)
                } else {
                    info
                }
            })
            .collect();
        Ok(ListIntentsResponse { intents })
    }

    /// Cancel a pending or held change (not one that is being sent).
    pub(super) async fn intent_cancel(&self, id: &str) -> Result<IntentInfo, Status> {
        let (db_id, now) = (self.active_or_default_db_id().await, Utc::now());
        let mut store = self
            .membership_queue
            .lock(&db_id, now)
            .await
            .map_err(intent_status)?;
        let cur = store
            .get(id)
            .cloned()
            .ok_or_else(|| intent_status(IntentError::NotFound))?;
        self.authorize_intent(&cur).await?;
        let out = match cur.state {
            IntentState::Sending => {
                return Err(Status::failed_precondition(
                    "It is being sent; you can undo it afterwards.",
                ))
            }
            s if s.is_finished() => {
                return Err(Status::failed_precondition(
                    "That change has already finished; make a new change to undo it.",
                ))
            }
            _ => store
                .transition(id, IntentState::Cancelled, None, now)
                .map_err(intent_status)?,
        };
        drop(store);
        self.membership_queue.notify_changed();
        Ok(intent_info(&out))
    }

    /// "Send anyway" for a change held for confirmation.
    pub(super) async fn intent_confirm(&self, id: &str) -> Result<IntentInfo, Status> {
        let (db_id, now) = (self.active_or_default_db_id().await, Utc::now());
        let mut store = self
            .membership_queue
            .lock(&db_id, now)
            .await
            .map_err(intent_status)?;
        let cur = store
            .get(id)
            .cloned()
            .ok_or_else(|| intent_status(IntentError::NotFound))?;
        self.authorize_intent(&cur).await?;
        let out = store.confirm(id, now).map_err(intent_status)?;
        drop(store);
        self.membership_queue.notify_changed();
        self.membership_queue.wake();
        Ok(intent_info(&out))
    }

    /// Drop a held change, or record that the result of a finished one was seen.
    pub(super) async fn intent_discard(&self, id: &str) -> Result<IntentInfo, Status> {
        let (db_id, now) = (self.active_or_default_db_id().await, Utc::now());
        let mut store = self
            .membership_queue
            .lock(&db_id, now)
            .await
            .map_err(intent_status)?;
        let cur = store
            .get(id)
            .cloned()
            .ok_or_else(|| intent_status(IntentError::NotFound))?;
        self.authorize_intent(&cur).await?;
        let out = match cur.state {
            IntentState::NeedsConfirmation => store
                .transition(id, IntentState::Cancelled, None, now)
                .map_err(intent_status)?,
            s if s.is_finished() => store.mark_result_shown(id, now).map_err(intent_status)?,
            _ => {
                return Err(Status::failed_precondition(
                    "That change is still waiting to be sent; cancel it instead.",
                ))
            }
        };
        drop(store);
        self.membership_queue.notify_changed();
        Ok(intent_info(&out))
    }

    /// The last good people list and roster with their ages.
    pub(super) async fn cached_people_response(&self) -> Result<GetCachedPeopleResponse, Status> {
        // The cached lists are the signed-in account's: signed out there is nothing to show
        // (and the lists hold other people's addresses).
        let account = self
            .caller_uid()
            .await
            .ok_or_else(|| Status::unauthenticated("Sign in to see the saved people list."))?;
        let schema = self.active_schema().await;
        let raw_db_id = self.active_or_default_db_id().await;
        // Whether the account was removed is read from the state of the database being read:
        // the boot database's state says nothing about another one.
        let state = self
            .sync_state_of(&raw_db_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let removed = matches!(
            state.lock().await.workspace_terminal(),
            Some(
                nodespace_sync::state::WorkspaceTerminal::Removed
                    | nodespace_sync::state::WorkspaceTerminal::RemovedPendingWipe
            )
        );
        let (root, user, db_id) = (
            self.state_root.clone(),
            nodespace_sync::private_file::safe_key(&account),
            nodespace_sync::private_file::safe_key(&raw_db_id),
        );
        // An account that was removed from the workspace sees nothing of it: the lists are
        // dropped (best effort) and nothing is served, whatever the file still held.
        if removed {
            let (root, user, db_id) = (root.clone(), user.clone(), db_id.clone());
            let _ = tokio::task::spawn_blocking(move || {
                membership_read_cache::discard_account_database(&root, &user, &db_id)
            })
            .await;
            return Ok(GetCachedPeopleResponse::default());
        }
        let cache = tokio::task::spawn_blocking(move || {
            membership_read_cache::load(&root, &user, &db_id, &schema, &account)
        })
        .await
        .map_err(|e| Status::internal(e.to_string()))?
        .map_err(|e| Status::internal(e.to_string()))?;
        let mut out = GetCachedPeopleResponse::default();
        if let Some(p) = cache.people {
            out.has_people = true;
            out.people_read_at_ms = ms(p.read_at);
            out.people = p
                .rows
                .into_iter()
                .map(|r| PersonEntry {
                    email: r.email,
                    role: r.role,
                    status: r.status,
                    claimed: r.claimed,
                    person_node_id: r.person_node_id,
                })
                .collect();
        }
        if let Some(r) = cache.roster {
            out.has_roster = true;
            out.roster_read_at_ms = ms(r.read_at);
            out.roster = r
                .rows
                .into_iter()
                .map(|m| TenantMember {
                    person_id: m.person_id,
                    email: m.email,
                    role: m.role,
                    status: m.status,
                })
                .collect();
        }
        Ok(out)
    }
}
