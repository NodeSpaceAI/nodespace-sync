//! The membership replay worker: it sends queued membership intents to the cloud.
//!
//! Every decision is made by [`crate::membership_replay`]; this module does the work
//! around them: it holds the queue, plans one step, persists before it sends, calls the
//! cloud through a [`ReplayEnv`], classifies the answer and records the outcome. The
//! environment (clock, session, the cloud call, the status re-read, the token refresh) is a
//! trait so the whole loop is tested without a network.
//!
//! # One step
//!
//! [`Worker::step`] does at most one thing and says what to do next ([`Step`]):
//!
//! 1. Plan over the open intents (the order they were made, one in flight, a waiting or held
//!    change blocking later ones on the same person, the queue-wide wait from a transient
//!    answer, at least [`MIN_SPACING`] between calls).
//! 2. A send that was left `Sending` by a restart has an unknown outcome: it returns to
//!    `Pending`, and an add is then checked against the people list before it is re-sent.
//! 3. A removal, role change or retried add reads the people list first: already in effect,
//!    held for confirmation (the target changed) or refused, without a send; or sent.
//! 4. The intent is persisted as `Sending` (fsync) BEFORE the call.
//! 5. The answer is classified and judged: applied, refused (final), retried with backoff
//!    (a 429 or 5xx backs off the whole queue), held, or, for an expired token, retried after a
//!    session refresh. A standing refusal re-reads the workspace status once (at most once a
//!    minute); the queue pauses only if that status says the account was removed, never on the
//!    refusal alone. A refusal also holds the later changes on the same person.
//!
//! The intent never carries authority: the cloud checks everything again on every call, with
//! the signed-in account's own token, and the replay runs only for the account and workspace
//! the intent was made for.
//!
//! [`QueueHandle`] owns the open store for the active database and is shared by whatever
//! records intents; [`QueueHandle::wake`] cuts the worker's wait short.

use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::Value;
use tokio::sync::{MappedMutexGuard, Mutex, MutexGuard, Notify};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::membership_answer::{
    classify_membership_answer, classify_transport_failure, AnswerClass, MembershipAnswer,
};
use crate::membership_intents::{
    Intent, IntentError, IntentKind, IntentResult, IntentState, IntentStore, OpenOutcome,
    ERROR_KIND_UNCLASSIFIED,
};
use crate::membership_read_cache::PersonRow;
use crate::membership_replay::{
    backoff, derive_queue_not_before, gate, hold_dependents, judge, judge_exists, needs_preflight,
    plan, preflight, ConfirmReason, Gate, Hold, Plan, Preflight, RefuseReason, Session, Verdict,
    WorkspaceState, MIN_SPACING,
};

/// The least time between two re-reads of the workspace status after standing refusals.
pub const RECHECK_MIN_INTERVAL: ChronoDuration = ChronoDuration::seconds(60);
/// The shortest wait before an intent is tried again after an expired token; the wait then
/// grows with the failed attempts like any other retry (at most five minutes), so a session
/// that stays rejected is not hammered.
pub const AUTH_RETRY_DELAY: Duration = Duration::from_secs(5);
/// How often the loop looks again while it waits for a condition (signed in, active).
pub const CONDITION_POLL: Duration = Duration::from_secs(30);
/// The longest the loop sleeps with nothing to do (a wake cuts it short).
pub const IDLE_POLL: Duration = Duration::from_secs(10 * 60);
/// Steps in a row that changed something, before the loop takes a breath.
const MAX_BURST: u32 = 200;

/// What the daemon knows of the session the replay would run under.
#[derive(Debug, Clone)]
pub struct SessionView {
    /// The signed-in account (the token's subject), `None` when signed out.
    pub signed_in_uid: Option<String>,
    /// The tenant schema the daemon is bound to now.
    pub bound_schema: String,
    pub workspace: WorkspaceState,
}

fn spacing_gap() -> ChronoDuration {
    ChronoDuration::from_std(MIN_SPACING).unwrap_or(ChronoDuration::seconds(1))
}

/// A raw answer from the cloud.
#[derive(Debug, Clone)]
pub struct HttpAnswer {
    pub status: u16,
    pub body: String,
    pub retry_after: Option<String>,
}

/// What a call to the cloud came back with.
#[derive(Debug, Clone)]
pub enum Sent {
    Answer(HttpAnswer),
    /// No answer: offline, a timeout, a dropped connection.
    TransportFailure,
    /// Nothing was sent: the session is not the intent's author's (or has none).
    NotSent,
}

/// Everything the worker needs from the outside.
pub trait ReplayEnv: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
    /// The active database's id (the queue is per user and database).
    fn active_db_id(&self) -> impl Future<Output = String> + Send;
    fn session(&self) -> impl Future<Output = SessionView> + Send;
    /// Call `rpc` in `schema` as the signed-in account.
    ///
    /// `author_uid` is the account the intent was made for: an implementation sends only if
    /// the session it would use is that account's, and answers [`Sent::NotSent`] otherwise
    /// (a sign-in as someone else can land at any moment, so the check belongs at the call).
    fn send(
        &self,
        author_uid: &str,
        schema: &str,
        rpc: &str,
        args: &Value,
    ) -> impl Future<Output = Sent> + Send;
    /// Read the workspace status afresh and remember it (the next [`Self::session`] shows it).
    fn recheck_status(&self, schema: &str) -> impl Future<Output = ()> + Send;
    /// Refresh the session token (best effort).
    fn refresh_session(&self) -> impl Future<Output = ()> + Send;
}

/// The queue of the active database, shared by the worker and whatever records intents.
pub struct QueueHandle {
    root: PathBuf,
    user_id: String,
    slot: Mutex<Option<(String, IntentStore)>>,
    wake: Notify,
    /// Bumped whenever the queue changed, for whoever watches it.
    changed: tokio::sync::watch::Sender<u64>,
}

/// The open store, held under the queue's lock.
pub type StoreGuard<'a> = MappedMutexGuard<'a, IntentStore>;

impl QueueHandle {
    pub fn new(state_root: PathBuf, user_id: String) -> Self {
        Self {
            root: state_root,
            // The local user name goes into a file name: a name that is not a safe file-name
            // part is mapped to one that is, so the queue works for any user name.
            user_id: crate::private_file::safe_key(&user_id),
            slot: Mutex::new(None),
            wake: Notify::new(),
            changed: tokio::sync::watch::channel(0).0,
        }
    }

    /// Lock the store of database `db_id`, opening it (or reopening it after a database
    /// switch). Opening writes nothing unless it purges.
    pub async fn lock(
        &self,
        db_id: &str,
        now: DateTime<Utc>,
    ) -> Result<StoreGuard<'_>, IntentError> {
        let mut guard = self.slot.lock().await;
        if guard.as_ref().map(|(d, _)| d.as_str()) != Some(db_id) {
            let key = crate::private_file::safe_key(db_id);
            let (store, outcome) = IntentStore::open(&self.root, &self.user_id, &key, now)?;
            if let OpenOutcome::Quarantined(_) = outcome {
                warn!("membership intents: an unreadable queue file was set aside; starting empty");
            }
            *guard = Some((db_id.to_string(), store));
        }
        MutexGuard::try_map(guard, |slot| slot.as_mut().map(|(_, s)| s))
            .map_err(|_| IntentError::Io("the queue is not open".into()))
    }

    /// Forget the queue of database `db_id` for good: the open store is dropped (so nothing
    /// rewrites it) and its file goes, with the other person's addresses in it (unbind,
    /// removal, a deleted database).
    pub async fn discard_database(&self, db_id: &str) -> Result<(), IntentError> {
        let mut guard = self.slot.lock().await;
        if guard.as_ref().map(|(d, _)| d.as_str()) == Some(db_id) {
            *guard = None;
        }
        crate::membership_intents::discard_file(
            &self.root,
            &self.user_id,
            &crate::private_file::safe_key(db_id),
        )?;
        drop(guard);
        self.notify_changed();
        Ok(())
    }

    /// Say the queue changed (a watcher looks again).
    pub fn notify_changed(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// A receiver that sees every change of the queue.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Wake the worker now (an intent was recorded, the session changed).
    pub fn wake(&self) {
        self.wake.notify_one();
    }

    async fn woken(&self) {
        self.wake.notified().await;
    }
}

/// What a step did, and so what the loop does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Something changed: step again at once.
    Worked,
    /// Nothing is open.
    Idle,
    /// Open intents wait for a condition.
    Waiting(Hold),
    /// Nothing may be sent before this time.
    Sleep(DateTime<Utc>),
    /// The account was removed from the workspace: nothing is sent (the queue goes with the
    /// workspace's other data).
    Paused,
    /// The queue could not be read or written.
    Failed(String),
}

/// Why the people list could not be read.
enum ReadFailure {
    Answer(MembershipAnswer),
    /// The session is not the intent's author's: nothing was sent.
    NotSent,
}

/// How long a preflight that cleared an intent stays valid when its send waits for spacing.
const PREFLIGHT_VALID: ChronoDuration = ChronoDuration::seconds(60);

/// The worker's small amount of in-memory state.
#[derive(Debug, Default)]
pub struct Worker {
    last_call_at: Option<DateTime<Utc>>,
    last_recheck_at: Option<DateTime<Utc>>,
    /// What the last answer named (the address as the cloud normalised it, the person id),
    /// for the verdict that is about to be recorded.
    identity: Option<(Option<String>, Option<String>)>,
    /// An intent whose preflight just cleared it and when, so a send that waits a second for
    /// spacing does not read the list a second time.
    cleared: Option<(String, DateTime<Utc>)>,
}

/// The cloud function and arguments an intent asks for.
pub fn request_for(intent: &Intent) -> (&'static str, Value) {
    let text = |v: &Option<String>| v.clone().unwrap_or_default();
    match intent.kind {
        IntentKind::AddPerson => (
            "add_person",
            serde_json::json!({"email": text(&intent.target_address), "role": text(&intent.role)}),
        ),
        IntentKind::RemovePerson => (
            "remove_person",
            serde_json::json!({"email": text(&intent.target_address)}),
        ),
        IntentKind::RemovePersonById => (
            "remove_person_by_id",
            serde_json::json!({"p_person": text(&intent.target_person_id)}),
        ),
        IntentKind::SetTenantRole => (
            "set_tenant_role",
            serde_json::json!({"p_person": text(&intent.target_person_id), "p_role": text(&intent.role)}),
        ),
        IntentKind::RemoveFromTenant => (
            "remove_from_tenant",
            serde_json::json!({"p_person": text(&intent.target_person_id)}),
        ),
        IntentKind::LeaveTenant => ("leave_tenant", serde_json::json!({})),
    }
}

/// Classify a raw call result; the second value is the outcome word of a 2xx body.
fn classify_sent(sent: &Sent) -> (MembershipAnswer, Option<String>) {
    match sent {
        Sent::TransportFailure | Sent::NotSent => (classify_transport_failure(), None),
        Sent::Answer(a) => {
            let answer = classify_membership_answer(a.status, &a.body, a.retry_after.as_deref());
            let outcome = (answer.class == AnswerClass::Applied)
                .then(|| {
                    serde_json::from_str::<Value>(&a.body)
                        .ok()
                        .and_then(|v| v.get("outcome").and_then(Value::as_str).map(str::to_string))
                })
                .flatten();
            (answer, outcome)
        }
    }
}

/// The address and the person node id the cloud answered an add or a removal with.
fn body_identity(sent: &Sent) -> (Option<String>, Option<String>) {
    let Sent::Answer(a) = sent else {
        return (None, None);
    };
    let Ok(v) = serde_json::from_str::<Value>(&a.body) else {
        return (None, None);
    };
    let get = |k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    (get("email"), get("person_node_id"))
}

fn text(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn decode_people(body: &str) -> Option<Vec<PersonRow>> {
    let rows: Vec<Value> = serde_json::from_str(body).ok()?;
    Some(
        rows.iter()
            .map(|p| PersonRow {
                email: text(p, "email"),
                role: text(p, "role"),
                status: text(p, "status"),
                claimed: p.get("claimed").and_then(Value::as_bool).unwrap_or(false),
                person_node_id: text(p, "person_node_id"),
            })
            .collect(),
    )
}

fn unrecognised() -> MembershipAnswer {
    MembershipAnswer {
        class: AnswerClass::Unclassified,
        http_status: None,
        code: None,
        hint: None,
        message: None,
    }
}

impl Worker {
    /// The people list as the cloud has it now, or why it could not be read.
    async fn read_people<E: ReplayEnv>(
        &mut self,
        env: &E,
        intent: &Intent,
    ) -> Result<Vec<PersonRow>, ReadFailure> {
        let sent = env
            .send(
                &intent.author_uid,
                &intent.schema,
                "list_people",
                &serde_json::json!({}),
            )
            .await;
        if matches!(sent, Sent::NotSent) {
            return Err(ReadFailure::NotSent);
        }
        self.last_call_at = Some(env.now());
        let (answer, _) = classify_sent(&sent);
        match (&answer.class, &sent) {
            (AnswerClass::Applied, Sent::Answer(a)) => {
                decode_people(&a.body).ok_or_else(|| ReadFailure::Answer(unrecognised()))
            }
            _ => Err(ReadFailure::Answer(answer)),
        }
    }

    /// Do one thing for the queue (see the module doc).
    pub async fn step<E: ReplayEnv>(&mut self, queue: &QueueHandle, env: &E) -> Step {
        match self.step_inner(queue, env).await {
            Ok(step) => {
                if step == Step::Worked {
                    queue.notify_changed();
                }
                step
            }
            Err(e) => Step::Failed(e.to_string()),
        }
    }

    async fn step_inner<E: ReplayEnv>(
        &mut self,
        queue: &QueueHandle,
        env: &E,
    ) -> Result<Step, IntentError> {
        let now = env.now();
        let db = env.active_db_id().await;
        // Look at the queue, then let go of it: the session read below can take a network
        // call, and whoever records an intent must not wait for it.
        let intents = queue.lock(&db, now).await?.list().to_vec();
        if !intents
            .iter()
            .any(|i| matches!(i.state, IntentState::Pending | IntentState::Sending))
        {
            return Ok(Step::Idle);
        }
        let view = env.session().await;
        let spacing = self.last_call_at.map(|t| {
            t + ChronoDuration::from_std(MIN_SPACING).unwrap_or(ChronoDuration::seconds(1))
        });
        let queue_wait = match (derive_queue_not_before(&intents, now), spacing) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        let session = Session {
            signed_in_uid: view.signed_in_uid.as_deref(),
            bound_schema: &view.bound_schema,
            workspace: view.workspace,
        };
        let intent: Intent = match plan(&intents, &session, now, queue_wait) {
            Plan::Idle => return Ok(Step::Idle),
            Plan::Waiting(Hold::Removed) => {
                return self.paused_removed(queue, &db, &view, now).await;
            }
            Plan::Waiting(h) => return Ok(Step::Waiting(h)),
            Plan::WaitUntil(at) => return Ok(Step::Sleep(at)),
            Plan::InFlight(id) => {
                // No call is in flight in this process: a restart left it. Its outcome is
                // unknown, so it is retried (an add reads the list first). Whoever withdrew
                // it meanwhile wins.
                let mut store = queue.lock(&db, now).await?;
                match store.transition(&id, IntentState::Pending, None, now) {
                    Ok(_) | Err(IntentError::IllegalTransition { .. } | IntentError::NotFound) => {}
                    Err(e) => return Err(e),
                }
                return Ok(Step::Worked);
            }
            Plan::Hold(id, reason) => {
                let mut store = queue.lock(&db, now).await?;
                match store.hold(&id, reason.token()) {
                    Ok(_) | Err(IntentError::IllegalTransition { .. } | IntentError::NotFound) => {}
                    Err(e) => return Err(e),
                }
                return Ok(Step::Worked);
            }
            Plan::Send(id) => match intents.iter().find(|i| i.intent_id == id) {
                Some(i) => i.clone(),
                None => return Ok(Step::Worked),
            },
        };

        // A removal, role change or retried add checks the list before anything is sent (a
        // check made a moment ago for this very intent still stands).
        let already_cleared = self
            .cleared
            .as_ref()
            .is_some_and(|(id, at)| *id == intent.intent_id && now - *at <= PREFLIGHT_VALID);
        if needs_preflight(&intent) && !already_cleared {
            match self.read_people(env, &intent).await {
                Ok(people) => match preflight(&intent, &people) {
                    Preflight::Send => {
                        self.cleared = Some((intent.intent_id.clone(), env.now()));
                    }
                    Preflight::AlreadyInEffect(outcome) => {
                        let v = Verdict::AlreadyInEffect { outcome };
                        return self.apply(queue, env, &db, &intent, v, None).await;
                    }
                    Preflight::NeedsConfirmation(r) => {
                        let v = Verdict::NeedsConfirmation(r);
                        return self.apply(queue, env, &db, &intent, v, None).await;
                    }
                    Preflight::Refuse(reason) => {
                        let v = Verdict::Refused {
                            reason,
                            recheck_status: false,
                        };
                        return self.apply(queue, env, &db, &intent, v, None).await;
                    }
                },
                Err(ReadFailure::NotSent) => return Ok(self.not_sent(env)),
                Err(ReadFailure::Answer(answer)) => {
                    let v = judge(&intent, &answer, None);
                    return self.apply(queue, env, &db, &intent, v, Some(&answer)).await;
                }
            }
        }

        // The read counts as a call: at least a second before the send. Then look at the
        // session again: the list can take a while, and the account or the workspace may
        // have changed meanwhile. Nothing is persisted as "sending" for a call that does not
        // go out.
        let now2 = env.now();
        if let Some(ready) = self.last_call_at.map(|t| t + spacing_gap()) {
            if now2 < ready {
                return Ok(Step::Sleep(ready));
            }
        }
        let view2 = env.session().await;
        let session2 = Session {
            signed_in_uid: view2.signed_in_uid.as_deref(),
            bound_schema: &view2.bound_schema,
            workspace: view2.workspace,
        };
        let fresh = queue.lock(&db, now2).await?.get(&intent.intent_id).cloned();
        let Some(fresh) = fresh else {
            return Ok(Step::Worked);
        };
        match gate(&fresh, &session2, now2) {
            Gate::Proceed => {}
            Gate::Hold(Hold::Removed) => {
                return self.paused_removed(queue, &db, &view2, now2).await;
            }
            Gate::Hold(h) => return Ok(Step::Waiting(h)),
            Gate::WaitUntil(at) => return Ok(Step::Sleep(at)),
            Gate::NeedsConfirmation(r) => {
                let mut store = queue.lock(&db, now2).await?;
                match store.hold(&fresh.intent_id, r.token()) {
                    Ok(_) | Err(IntentError::IllegalTransition { .. } | IntentError::NotFound) => {}
                    Err(e) => return Err(e),
                }
                return Ok(Step::Worked);
            }
            Gate::NotPending => return Ok(Step::Worked),
        }

        // Persist "sending" before the call: a crash after this point leaves an intent whose
        // outcome is unknown, which the next start resolves by reading the list.
        let sent_at = env.now();
        {
            let mut store = queue.lock(&db, sent_at).await?;
            match store.get(&intent.intent_id) {
                Some(i) if i.state == IntentState::Pending => {}
                // Cancelled or held while the list was read: nothing to send.
                _ => return Ok(Step::Worked),
            }
            store.transition(&intent.intent_id, IntentState::Sending, None, sent_at)?;
        }
        self.cleared = None;
        let (rpc, args) = request_for(&intent);
        let sent = env
            .send(&intent.author_uid, &intent.schema, rpc, &args)
            .await;
        if matches!(sent, Sent::NotSent) {
            // The session changed between the check and the call: nothing went out, so
            // the attempt is taken back and not counted.
            let mut store = queue.lock(&db, env.now()).await?;
            match store.unsend(&intent.intent_id) {
                Ok(_) | Err(IntentError::IllegalTransition { .. } | IntentError::NotFound) => {}
                Err(e) => return Err(e),
            }
            return Ok(self.not_sent(env));
        }
        self.last_call_at = Some(sent_at);
        let (answer, outcome) = classify_sent(&sent);
        self.identity = Some(body_identity(&sent));
        let mut verdict = judge(&intent, &answer, outcome.as_deref());
        let mut shown = answer;
        if verdict == Verdict::ReadThenDecide {
            verdict = match self.read_people(env, &intent).await {
                Ok(people) => judge_exists(&intent, &people),
                Err(ReadFailure::Answer(read_answer)) => {
                    let v = judge(&intent, &read_answer, None);
                    shown = read_answer;
                    v
                }
                // The add went out and its answer says the person exists, but the session
                // changed before the list could be read: the outcome stays unknown.
                Err(ReadFailure::NotSent) => Verdict::Retry {
                    after: backoff(intent.retries),
                    kind: "transient",
                },
            };
        }
        self.apply(queue, env, &db, &intent, verdict, Some(&shown))
            .await
    }

    /// The account was removed from the workspace: nothing is sent, and the changes it queued
    /// for that workspace are dropped with the workspace's other data (they can never be
    /// sent, and they hold other people's addresses).
    async fn paused_removed(
        &mut self,
        queue: &QueueHandle,
        db: &str,
        view: &SessionView,
        now: DateTime<Utc>,
    ) -> Result<Step, IntentError> {
        if let Some(uid) = view.signed_in_uid.as_deref() {
            let dropped = queue
                .lock(db, now)
                .await?
                .discard_for(&view.bound_schema, uid)?;
            if dropped > 0 {
                queue.notify_changed();
            }
            // The people lists cached for this account hold other people's addresses too.
            if let Err(e) = crate::membership_read_cache::discard_account_database(
                &queue.root,
                &crate::private_file::safe_key(uid),
                &crate::private_file::safe_key(db),
            ) {
                warn!(error = %e, "could not remove the cached people lists of a removed account");
            }
        }
        Ok(Step::Paused)
    }

    /// Nothing went out because the session is not the author's: take a short breath so the
    /// loop does not spin; the next step reads the session again.
    fn not_sent<E: ReplayEnv>(&mut self, env: &E) -> Step {
        self.last_call_at = Some(env.now());
        Step::Worked
    }

    /// Record the verdict on the intent (which is `Pending` after a preflight and `Sending`
    /// after a call) and do what it asks of the worker.
    async fn apply<E: ReplayEnv>(
        &mut self,
        queue: &QueueHandle,
        env: &E,
        db: &str,
        intent: &Intent,
        verdict: Verdict,
        answer: Option<&MembershipAnswer>,
    ) -> Result<Step, IntentError> {
        let now = env.now();
        let id = intent.intent_id.as_str();
        let result = |outcome: Option<&str>| match answer {
            Some(a) => IntentResult::from_answer(a, outcome, now),
            None => IntentResult {
                outcome: outcome.map(str::to_string),
                http_status: None,
                code: None,
                hint: None,
                message: None,
                at: now,
            },
        };
        let identity = self.identity.take();
        let mut recheck = false;
        let mut refresh = false;
        {
            let mut store = queue.lock(db, now).await?;
            // Withdrawn or finished while the call was out: leave it as it is.
            let Some(state) = store.get(id).map(|i| i.state) else {
                return Ok(Step::Worked);
            };
            if state.is_finished() {
                return Ok(Step::Worked);
            }
            match verdict {
                Verdict::Applied { outcome } => {
                    if let Some((email, person)) = identity {
                        store.record_cloud_identity(id, email.as_deref(), person.as_deref())?;
                    }
                    store.transition(
                        id,
                        IntentState::Applied,
                        Some(result(outcome.as_deref())),
                        now,
                    )?;
                }
                Verdict::AlreadyInEffect { outcome } => {
                    if let Some((email, person)) = identity {
                        store.record_cloud_identity(id, email.as_deref(), person.as_deref())?;
                    }
                    store.transition(id, IntentState::Applied, Some(result(Some(outcome))), now)?;
                }
                Verdict::Refused {
                    reason,
                    recheck_status,
                } => {
                    let mut res = result(None);
                    if res.hint.is_none() {
                        res.hint = Some(reason.token().to_string());
                    }
                    // The role the person already has, for the wording "already a member as ...".
                    if let RefuseReason::AlreadyMemberWithRole(role) = &reason {
                        res.outcome = Some(role.clone());
                    }
                    store.transition(id, IntentState::Refused, Some(res), now)?;
                    // The changes made on top of a state that did not happen wait for the author.
                    if let Some(refused) = store.get(id).cloned() {
                        for dependent in hold_dependents(&refused, store.list()) {
                            store.hold(&dependent, ConfirmReason::EarlierOnSamePerson.token())?;
                        }
                    }
                    recheck = recheck_status;
                }
                Verdict::Retry { after, kind } => {
                    let at =
                        now + ChronoDuration::from_std(after).unwrap_or(ChronoDuration::seconds(2));
                    store.record_attempt_result(id, result(None), Some(at), Some(kind))?;
                    if state == IntentState::Sending {
                        store.transition(id, IntentState::Pending, None, now)?;
                    }
                }
                Verdict::AuthExpired => {
                    let wait = backoff(intent.retries).max(AUTH_RETRY_DELAY);
                    let at =
                        now + ChronoDuration::from_std(wait).unwrap_or(ChronoDuration::seconds(5));
                    store.record_attempt_result(
                        id,
                        result(None),
                        Some(at),
                        Some("auth_expired"),
                    )?;
                    if state == IntentState::Sending {
                        store.transition(id, IntentState::Pending, None, now)?;
                    }
                    refresh = true;
                }
                Verdict::NeedsConfirmation(reason) => {
                    store.hold(id, reason.token())?;
                }
                // The caller reads the list and decides; it never reaches here.
                Verdict::ReadThenDecide => {
                    store.record_attempt_result(
                        id,
                        result(None),
                        Some(now + ChronoDuration::seconds(2)),
                        Some(ERROR_KIND_UNCLASSIFIED),
                    )?;
                    if state == IntentState::Sending {
                        store.transition(id, IntentState::Pending, None, now)?;
                    }
                }
            }
        }
        if refresh {
            env.refresh_session().await;
        }
        if recheck {
            // One re-read after a refusal of the account's standing, at most once a minute.
            // The queue pauses only if the status says the account lost its place.
            let due = self
                .last_recheck_at
                .is_none_or(|t| now - t >= RECHECK_MIN_INTERVAL);
            if due {
                self.last_recheck_at = Some(now);
                env.recheck_status(&intent.schema).await;
            }
        }
        Ok(Step::Worked)
    }
}

/// Run the worker until `cancel`: step, and wait (a wake cuts the wait short) when there is
/// nothing to do yet.
pub async fn run<E: ReplayEnv>(queue: &QueueHandle, env: &E, cancel: &CancellationToken) {
    let mut worker = Worker::default();
    let mut burst = 0u32;
    loop {
        if cancel.is_cancelled() {
            return;
        }
        let step = worker.step(queue, env).await;
        let wait = match step {
            Step::Worked => {
                burst += 1;
                if burst < MAX_BURST {
                    continue;
                }
                burst = 0;
                Duration::from_secs(1)
            }
            Step::Idle => IDLE_POLL,
            Step::Waiting(_) => CONDITION_POLL,
            Step::Paused => IDLE_POLL,
            Step::Sleep(at) => (at - env.now())
                .to_std()
                .unwrap_or(Duration::from_millis(100))
                .clamp(Duration::from_millis(100), IDLE_POLL),
            Step::Failed(ref e) => {
                warn!(error = %e, "membership replay: the queue could not be used");
                CONDITION_POLL
            }
        };
        if !matches!(step, Step::Worked) {
            burst = 0;
        }
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = queue.woken() => {}
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership_intents::{IntentStore, NewIntent};
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;
    use tempfile::{tempdir, TempDir};

    const DB: &str = "db-1";

    fn t0() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn secs(n: i64) -> ChronoDuration {
        ChronoDuration::seconds(n)
    }

    /// A scripted environment: answers are taken in order, every call is recorded.
    struct FakeEnv {
        root: PathBuf,
        now: StdMutex<DateTime<Utc>>,
        view: StdMutex<SessionView>,
        script: StdMutex<VecDeque<Sent>>,
        calls: StdMutex<Vec<(String, Value)>>,
        /// For each call, the state the store file showed for the first intent at that moment.
        states_at_call: StdMutex<Vec<Option<IntentState>>>,
        rechecks: StdMutex<u32>,
        session_calls: StdMutex<usize>,
        /// From the n-th call of `session()` on, the session is this one (an account swap or a
        /// status change landing mid-step).
        swap: StdMutex<Option<(usize, SessionView)>>,
        refreshes: StdMutex<u32>,
        /// What a status re-read changes the session's workspace to.
        recheck_result: StdMutex<WorkspaceState>,
    }

    impl FakeEnv {
        fn new(root: PathBuf) -> Self {
            Self {
                root,
                now: StdMutex::new(t0()),
                view: StdMutex::new(SessionView {
                    signed_in_uid: Some("uid-1".into()),
                    bound_schema: "tenant_a".into(),
                    workspace: WorkspaceState::Active,
                }),
                script: StdMutex::new(VecDeque::new()),
                calls: StdMutex::new(Vec::new()),
                states_at_call: StdMutex::new(Vec::new()),
                rechecks: StdMutex::new(0),
                session_calls: StdMutex::new(0),
                swap: StdMutex::new(None),
                refreshes: StdMutex::new(0),
                recheck_result: StdMutex::new(WorkspaceState::Active),
            }
        }
        fn push(&self, s: Sent) {
            self.script.lock().unwrap().push_back(s);
        }
        fn advance(&self, d: ChronoDuration) {
            *self.now.lock().unwrap() += d;
        }
        fn calls(&self) -> Vec<String> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|(r, _)| r.clone())
                .collect()
        }
        fn set_workspace(&self, w: WorkspaceState) {
            self.view.lock().unwrap().workspace = w;
        }
    }

    impl ReplayEnv for FakeEnv {
        fn now(&self) -> DateTime<Utc> {
            *self.now.lock().unwrap()
        }
        async fn active_db_id(&self) -> String {
            DB.into()
        }
        async fn session(&self) -> SessionView {
            let n = {
                let mut c = self.session_calls.lock().unwrap();
                *c += 1;
                *c
            };
            if let Some((from, view)) = self.swap.lock().unwrap().as_ref() {
                if n >= *from {
                    return view.clone();
                }
            }
            self.view.lock().unwrap().clone()
        }
        async fn send(&self, _author_uid: &str, _schema: &str, rpc: &str, args: &Value) -> Sent {
            self.calls
                .lock()
                .unwrap()
                .push((rpc.to_string(), args.clone()));
            // What the store file says at the moment of the call (persist-then-send).
            let state = IntentStore::open(&self.root, "uid", DB, self.now())
                .ok()
                .and_then(|(s, _)| s.list().first().map(|i| i.state));
            self.states_at_call.lock().unwrap().push(state);
            self.script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Sent::TransportFailure)
        }
        async fn recheck_status(&self, _schema: &str) {
            *self.rechecks.lock().unwrap() += 1;
            let w = *self.recheck_result.lock().unwrap();
            self.view.lock().unwrap().workspace = w;
        }
        async fn refresh_session(&self) {
            *self.refreshes.lock().unwrap() += 1;
        }
    }

    fn ok(body: &str) -> Sent {
        Sent::Answer(HttpAnswer {
            status: 200,
            body: body.into(),
            retry_after: None,
        })
    }

    fn err(status: u16, body: &str) -> Sent {
        Sent::Answer(HttpAnswer {
            status,
            body: body.into(),
            retry_after: None,
        })
    }

    fn pg(code: &str, hint: Option<&str>, msg: &str) -> String {
        let mut v = serde_json::json!({"code": code, "message": msg});
        if let Some(h) = hint {
            v["hint"] = h.into();
        }
        v.to_string()
    }

    fn people(rows: &[(&str, &str, &str, bool)]) -> Sent {
        let v: Vec<Value> = rows
            .iter()
            .map(|(e, r, s, c)| {
                serde_json::json!({"email": e, "role": r, "status": s, "claimed": c, "person_node_id": format!("p-{e}")})
            })
            .collect();
        ok(&serde_json::to_string(&v).unwrap())
    }

    struct Rig {
        _dir: TempDir,
        queue: QueueHandle,
        env: FakeEnv,
        worker: Worker,
    }

    fn rig() -> Rig {
        let dir = tempdir().unwrap();
        let root = dir.path().to_path_buf();
        Rig {
            queue: QueueHandle::new(root.clone(), "uid".into()),
            env: FakeEnv::new(root),
            worker: Worker::default(),
            _dir: dir,
        }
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

    impl Rig {
        async fn enqueue(&self, n: NewIntent) {
            let mut s = self.queue.lock(DB, self.env.now()).await.unwrap();
            s.enqueue(n, self.env.now()).unwrap();
        }
        async fn add(&self, id: &str, addr: &str) {
            self.enqueue(new_intent(
                id,
                IntentKind::AddPerson,
                Some(addr),
                None,
                Some("member"),
            ))
            .await;
        }
        async fn get(&self, id: &str) -> Intent {
            let s = self.queue.lock(DB, self.env.now()).await.unwrap();
            s.get(id).unwrap().clone()
        }
        async fn step(&mut self) -> Step {
            self.worker.step(&self.queue, &self.env).await
        }
        /// One step, and when it only waits out the second of spacing after a list read,
        /// the clock reaches it and the step is taken again.
        async fn step_sent(&mut self) -> Step {
            let s = self.step().await;
            if let Step::Sleep(at) = s {
                let now = self.env.now();
                if at <= now + secs(1) {
                    if at > now {
                        self.env.advance(at - now);
                    }
                    return self.step().await;
                }
            }
            s
        }

        /// Step until the worker has nothing to do now, letting the clock reach each wait
        /// time; returns the final step.
        async fn settle(&mut self) -> Step {
            for _ in 0..200 {
                match self.step().await {
                    Step::Worked => {}
                    Step::Sleep(at) => {
                        let now = self.env.now();
                        if at > now {
                            self.env.advance(at - now);
                        }
                    }
                    other => return other,
                }
            }
            panic!("the worker kept working");
        }
    }

    const ADDED: &str =
        r#"{"outcome":"added","email":"a@x.com","role":"member","person_node_id":"p-1"}"#;

    #[tokio::test]
    async fn a_queued_add_is_sent_and_recorded_as_applied_with_the_cloud_outcome() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(ok(ADDED));
        assert_eq!(r.step().await, Step::Worked);
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::Applied);
        // The cloud's own address and person are kept, until the result is seen.
        assert_eq!(i.cloud_email.as_deref(), Some("a@x.com"));
        assert_eq!(i.cloud_person_id.as_deref(), Some("p-1"));
        assert_eq!(i.result.unwrap().outcome.as_deref(), Some("added"));
        assert_eq!(r.env.calls(), vec!["add_person"]);
        let (_, args) = r.env.calls.lock().unwrap()[0].clone();
        assert_eq!(
            args,
            serde_json::json!({"email": "a@x.com", "role": "member"})
        );
        assert_eq!(r.settle().await, Step::Idle);
    }

    #[tokio::test]
    async fn the_intent_is_persisted_as_sending_before_the_call() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(ok(ADDED));
        r.step().await;
        assert_eq!(
            *r.env.states_at_call.lock().unwrap(),
            vec![Some(IntentState::Sending)]
        );
        assert_eq!(r.get("a").await.attempts, 1);
    }

    #[tokio::test]
    async fn each_kind_calls_its_cloud_function_with_its_arguments() {
        let mk = |id: &str, kind, a: Option<&str>, p: Option<&str>, role: Option<&str>| {
            let mut i = new_intent(id, kind, a, p, role);
            i.author_uid = "uid-1".into();
            i
        };
        let cases = [
            (
                mk("1", IntentKind::RemovePerson, Some("b@x.com"), None, None),
                "remove_person",
                serde_json::json!({"email": "b@x.com"}),
            ),
            (
                mk("2", IntentKind::RemovePersonById, None, Some("p9"), None),
                "remove_person_by_id",
                serde_json::json!({"p_person": "p9"}),
            ),
            (
                mk(
                    "3",
                    IntentKind::SetTenantRole,
                    None,
                    Some("p9"),
                    Some("tenant_admin"),
                ),
                "set_tenant_role",
                serde_json::json!({"p_person": "p9", "p_role": "tenant_admin"}),
            ),
            (
                mk("4", IntentKind::RemoveFromTenant, None, Some("p9"), None),
                "remove_from_tenant",
                serde_json::json!({"p_person": "p9"}),
            ),
            (
                mk("5", IntentKind::LeaveTenant, None, None, None),
                "leave_tenant",
                serde_json::json!({}),
            ),
        ];
        for (n, rpc, args) in cases {
            let intent = {
                let dir = tempdir().unwrap();
                let (mut s, _) = IntentStore::open(dir.path(), "u", "d", t0()).unwrap();
                s.enqueue(n, t0()).unwrap().0
            };
            assert_eq!(request_for(&intent), (rpc, args));
        }
    }

    #[tokio::test]
    async fn a_503_is_retried_with_backoff_and_is_not_a_refusal() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(err(503, ""));
        assert_eq!(r.step().await, Step::Worked);
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::Pending);
        assert_eq!((i.attempts, i.retries), (1, 1));
        assert_eq!(i.last_error_kind.as_deref(), Some("transient"));
        assert_eq!(i.next_attempt_at, Some(t0() + secs(2)));
        assert_eq!(i.result.as_ref().unwrap().http_status, Some(503));
        // Nothing before the retry time, then it is sent again.
        assert_eq!(r.step().await, Step::Sleep(t0() + secs(2)));
        r.env.advance(secs(2));
        // The first attempt's outcome is unknown, so the add reads the list before it is re-sent.
        r.env.push(people(&[]));
        r.env.push(ok(ADDED));
        r.settle().await;
        assert_eq!(r.get("a").await.state, IntentState::Applied);
        assert_eq!(
            r.env.calls(),
            vec!["add_person", "list_people", "add_person"]
        );
    }

    #[tokio::test]
    async fn a_429_retry_after_backs_off_the_whole_queue_and_survives_a_new_worker() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.add("b", "b@x.com").await;
        r.env.push(Sent::Answer(HttpAnswer {
            status: 429,
            body: String::new(),
            retry_after: Some("45".into()),
        }));
        r.step().await;
        assert_eq!(r.get("a").await.next_attempt_at, Some(t0() + secs(45)));
        // The unrelated intent waits too: the queue shares one connection.
        assert_eq!(r.step().await, Step::Sleep(t0() + secs(45)));
        assert_eq!(r.env.calls(), vec!["add_person"]);
        // A restart (a new worker) recomputes the wait from the records.
        r.worker = Worker::default();
        assert_eq!(r.step().await, Step::Sleep(t0() + secs(45)));
    }

    #[tokio::test]
    async fn a_transport_failure_retries_and_a_clock_step_cannot_hold_the_queue_past_five_minutes()
    {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.add("b", "b@x.com").await;
        r.env.push(Sent::TransportFailure);
        r.step().await;
        assert_eq!(
            r.get("a").await.last_error_kind.as_deref(),
            Some("transient")
        );
        // Make the recorded time absurdly far ahead (a clock that stepped forward).
        {
            let mut s = r.queue.lock(DB, t0()).await.unwrap();
            let res = IntentResult {
                outcome: None,
                http_status: None,
                code: None,
                hint: None,
                message: None,
                at: t0(),
            };
            s.record_attempt_result(
                "a",
                res,
                Some(t0() + ChronoDuration::days(3)),
                Some("transient"),
            )
            .unwrap();
        }
        assert_eq!(r.step().await, Step::Sleep(t0() + secs(300)));
    }

    #[tokio::test]
    async fn unrecognised_answers_are_recorded_so_the_cap_counts_them() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        for n in 0..25u32 {
            if n > 0 {
                // After the first attempt the add reads the list before it is re-sent.
                r.env.push(people(&[]));
            }
            r.env.push(err(400, &pg("XX000", None, "odd")));
            assert_eq!(r.step_sent().await, Step::Worked, "answer {n}");
            let i = r.get("a").await;
            if n < 24 {
                assert_eq!(i.state, IntentState::Pending, "answer {n}");
                assert_eq!(i.unclassified, n + 1);
                assert_eq!(i.last_error_kind.as_deref(), Some(ERROR_KIND_UNCLASSIFIED));
                r.env.advance(ChronoDuration::minutes(10));
            } else {
                // The 25th unrecognised answer hands the intent to the author.
                assert_eq!(i.state, IntentState::NeedsConfirmation);
                assert_eq!(i.last_error_kind.as_deref(), Some("attempts_exhausted"));
            }
        }
    }

    #[tokio::test]
    async fn an_expired_token_refreshes_the_session_and_retries_without_a_refusal() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(err(401, &pg("PGRST301", None, "JWT expired")));
        r.step().await;
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::Pending);
        assert_eq!(i.last_error_kind.as_deref(), Some("auth_expired"));
        assert_eq!(i.next_attempt_at, Some(t0() + secs(5)));
        assert_eq!(*r.env.refreshes.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn a_refusal_is_final_and_is_not_retried() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(err(
            403,
            &pg("42501", None, "only the owner may add a tenant admin"),
        ));
        r.step().await;
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::Refused);
        assert_eq!(i.result.unwrap().code.as_deref(), Some("42501"));
        assert_eq!(r.settle().await, Step::Idle);
        assert_eq!(r.env.calls().len(), 1);
        assert_eq!(
            *r.env.rechecks.lock().unwrap(),
            0,
            "a rule refusal does not re-read the status"
        );
    }

    #[tokio::test]
    async fn a_standing_refusal_rereads_the_status_once_and_keeps_going_when_still_active() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.add("b", "b@x.com").await;
        r.env
            .push(err(403, &pg("42501", Some("access_refused"), "no")));
        r.env.push(ok(ADDED));
        r.settle().await;
        assert_eq!(r.get("a").await.state, IntentState::Refused);
        assert_eq!(
            r.get("a").await.result.unwrap().hint.as_deref(),
            Some("access_refused")
        );
        assert_eq!(
            r.get("b").await.state,
            IntentState::Applied,
            "not paused: the status is active"
        );
        assert_eq!(*r.env.rechecks.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn a_standing_refusal_pauses_only_when_the_status_says_removed() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.add("b", "b@x.com").await;
        *r.env.recheck_result.lock().unwrap() = WorkspaceState::Removed;
        r.env
            .push(err(403, &pg("42501", Some("access_refused"), "no")));
        assert_eq!(r.settle().await, Step::Paused);
        // The account lost its place: what it queued for the workspace goes with it.
        assert!(r.queue.lock(DB, t0()).await.unwrap().list().is_empty());
        assert_eq!(r.env.calls().len(), 1);
    }

    #[tokio::test]
    async fn the_status_is_reread_at_most_once_a_minute() {
        let mut r = rig();
        for id in ["a", "b", "c"] {
            r.add(id, &format!("{id}@x.com")).await;
        }
        for _ in 0..3 {
            r.env
                .push(err(403, &pg("42501", Some("access_refused"), "no")));
        }
        // a and b are refused within a minute: one re-read; c after a minute: another.
        r.step().await;
        r.env.advance(secs(10));
        r.step().await;
        assert_eq!(*r.env.rechecks.lock().unwrap(), 1);
        r.env.advance(secs(60));
        r.step().await;
        assert_eq!(*r.env.rechecks.lock().unwrap(), 2);
    }

    #[tokio::test]
    async fn a_refusal_holds_later_changes_on_the_same_person_and_not_others() {
        let mut r = rig();
        r.add("a", "bob@x.com").await;
        r.enqueue(new_intent(
            "rm",
            IntentKind::RemovePerson,
            Some("Bob@x.com"),
            None,
            None,
        ))
        .await;
        r.add("c", "carol@x.com").await;
        r.env.push(err(403, &pg("42501", None, "no")));
        r.env.push(ok(ADDED));
        r.settle().await;
        assert_eq!(r.get("a").await.state, IntentState::Refused);
        let rm = r.get("rm").await;
        assert_eq!(rm.state, IntentState::NeedsConfirmation);
        assert_eq!(
            rm.last_error_kind.as_deref(),
            Some("earlier_on_same_person")
        );
        assert_eq!(r.get("c").await.state, IntentState::Applied);
    }

    #[tokio::test]
    async fn an_add_the_cloud_says_exists_reads_the_list_and_is_already_in_effect() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(err(
            409,
            &pg("23505", None, "that email is already a person"),
        ));
        r.env
            .push(people(&[("a@x.com", "member", "active", false)]));
        r.step().await;
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::Applied);
        assert_eq!(
            i.result.unwrap().outcome.as_deref(),
            Some("already_in_effect")
        );
        assert_eq!(r.env.calls(), vec!["add_person", "list_people"]);
    }

    #[tokio::test]
    async fn an_add_that_exists_with_another_role_is_refused_with_that_role() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(err(409, &pg("23505", None, "dup")));
        r.env
            .push(people(&[("a@x.com", "tenant_admin", "active", true)]));
        r.step().await;
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::Refused);
        let res = i.result.unwrap();
        assert_eq!(res.hint.as_deref(), Some("already_member_with_role"));
        assert_eq!(res.outcome.as_deref(), Some("tenant_admin"));
    }

    #[tokio::test]
    async fn a_removal_reads_the_list_first_and_is_sent_when_the_person_is_as_asked() {
        let mut r = rig();
        let base = crate::membership_intents::IntentBase {
            status: "active".into(),
            role: Some("member".into()),
            claimed: true,
            read_at: t0(),
        };
        r.enqueue(NewIntent {
            base: Some(base),
            ..new_intent(
                "rm",
                IntentKind::RemovePerson,
                Some("bob@x.com"),
                None,
                None,
            )
        })
        .await;
        r.env
            .push(people(&[("bob@x.com", "member", "active", true)]));
        r.env.push(ok(r#"{"outcome":"removed"}"#));
        r.step_sent().await;
        assert_eq!(r.env.calls(), vec!["list_people", "remove_person"]);
        assert_eq!(r.get("rm").await.state, IntentState::Applied);
    }

    #[tokio::test]
    async fn a_removal_of_someone_already_removed_is_done_without_a_remove_call() {
        let mut r = rig();
        r.enqueue(new_intent(
            "rm",
            IntentKind::RemovePerson,
            Some("bob@x.com"),
            None,
            None,
        ))
        .await;
        r.env
            .push(people(&[("bob@x.com", "member", "removed", true)]));
        r.step().await;
        assert_eq!(r.env.calls(), vec!["list_people"]);
        let i = r.get("rm").await;
        assert_eq!(i.state, IntentState::Applied);
        assert_eq!(
            i.result.unwrap().outcome.as_deref(),
            Some("already_removed")
        );
    }

    #[tokio::test]
    async fn a_removal_of_someone_who_changed_waits_for_the_author() {
        let mut r = rig();
        let base = crate::membership_intents::IntentBase {
            status: "active".into(),
            role: Some("member".into()),
            claimed: true,
            read_at: t0(),
        };
        r.enqueue(NewIntent {
            base: Some(base),
            ..new_intent(
                "rm",
                IntentKind::RemovePerson,
                Some("bob@x.com"),
                None,
                None,
            )
        })
        .await;
        r.env
            .push(people(&[("bob@x.com", "tenant_admin", "active", true)]));
        r.step().await;
        assert_eq!(r.env.calls(), vec!["list_people"]);
        let i = r.get("rm").await;
        assert_eq!(i.state, IntentState::NeedsConfirmation);
        assert_eq!(i.last_error_kind.as_deref(), Some("target_changed"));
    }

    #[tokio::test]
    async fn a_failed_preflight_read_retries_the_intent_without_sending_it() {
        let mut r = rig();
        r.enqueue(new_intent(
            "rm",
            IntentKind::RemovePerson,
            Some("bob@x.com"),
            None,
            None,
        ))
        .await;
        r.env.push(err(503, ""));
        r.step().await;
        assert_eq!(r.env.calls(), vec!["list_people"]);
        let i = r.get("rm").await;
        assert_eq!(i.state, IntentState::Pending);
        assert_eq!(i.last_error_kind.as_deref(), Some("transient"));
        assert_eq!(i.attempts, 0, "nothing was sent");
    }

    #[tokio::test]
    async fn a_restart_during_a_send_resolves_by_reading_the_list_before_resending_an_add() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        {
            let mut s = r.queue.lock(DB, t0()).await.unwrap();
            s.transition("a", IntentState::Sending, None, t0()).unwrap();
        }
        assert_eq!(r.step().await, Step::Worked);
        assert_eq!(r.get("a").await.state, IntentState::Pending);
        // The earlier attempt landed: the list shows the person, so nothing is re-sent.
        r.env.advance(secs(2));
        r.env
            .push(people(&[("a@x.com", "member", "active", false)]));
        r.step().await;
        assert_eq!(r.env.calls(), vec!["list_people"]);
        assert_eq!(r.get("a").await.state, IntentState::Applied);
    }

    #[tokio::test]
    async fn nothing_is_sent_without_the_right_session() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        for (uid, schema, ws, want) in [
            (
                None,
                "tenant_a",
                WorkspaceState::Active,
                Step::Waiting(Hold::SignedOut),
            ),
            (
                Some("uid-2"),
                "tenant_a",
                WorkspaceState::Active,
                Step::Waiting(Hold::OtherAccount),
            ),
            (
                Some("uid-1"),
                "tenant_b",
                WorkspaceState::Active,
                Step::Waiting(Hold::OtherWorkspace),
            ),
            (
                Some("uid-1"),
                "tenant_a",
                WorkspaceState::Suspended,
                Step::Waiting(Hold::Suspended),
            ),
            (
                Some("uid-1"),
                "tenant_a",
                WorkspaceState::Unverified,
                Step::Waiting(Hold::StatusUnverified),
            ),
            (
                Some("uid-1"),
                "tenant_a",
                WorkspaceState::Removed,
                Step::Paused,
            ),
        ] {
            *r.env.view.lock().unwrap() = SessionView {
                signed_in_uid: uid.map(Into::into),
                bound_schema: schema.into(),
                workspace: ws,
            };
            assert_eq!(r.step().await, want);
        }
        assert!(r.env.calls().is_empty());
        r.env.set_workspace(WorkspaceState::Active);
        *r.env.view.lock().unwrap() = SessionView {
            signed_in_uid: Some("uid-1".into()),
            bound_schema: "tenant_a".into(),
            workspace: WorkspaceState::Active,
        };
        // The removed account's change was dropped; a new one is sent now.
        assert!(r.queue.lock(DB, t0()).await.unwrap().list().is_empty());
        r.add("again", "again@x.com").await;
        r.env.push(ok(ADDED));
        r.step().await;
        assert_eq!(r.get("again").await.state, IntentState::Applied);
    }

    #[tokio::test]
    async fn an_old_intent_is_held_for_confirmation_not_sent() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.advance(ChronoDuration::days(8));
        r.step().await;
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::NeedsConfirmation);
        assert_eq!(i.last_error_kind.as_deref(), Some("too_old"));
        assert!(r.env.calls().is_empty());
    }

    #[tokio::test]
    async fn at_least_a_second_passes_between_calls() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.add("b", "b@x.com").await;
        r.env.push(ok(ADDED));
        r.env.push(ok(ADDED));
        r.step().await;
        assert_eq!(r.step().await, Step::Sleep(t0() + secs(1)));
        r.env.advance(secs(1));
        r.step().await;
        assert_eq!(r.get("b").await.state, IntentState::Applied);
    }

    #[tokio::test]
    async fn a_removal_by_id_waits_for_an_earlier_waiting_add_of_the_same_person() {
        let mut r = rig();
        r.enqueue(NewIntent {
            subject_person_id: Some("p-bob".into()),
            ..new_intent(
                "add",
                IntentKind::AddPerson,
                Some("bob@x.com"),
                None,
                Some("member"),
            )
        })
        .await;
        r.enqueue(new_intent(
            "rm",
            IntentKind::RemovePersonById,
            None,
            Some("p-bob"),
            None,
        ))
        .await;
        r.env.push(err(503, ""));
        r.step().await;
        r.env.advance(secs(1));
        // The queue is backed off by the transient answer; even after it, the removal waits
        // for the add (which retries first).
        r.env.advance(secs(2));
        r.env.push(people(&[]));
        r.env.push(ok(ADDED));
        r.step_sent().await;
        assert_eq!(r.get("add").await.state, IntentState::Applied);
        assert_eq!(r.get("rm").await.state, IntentState::Pending);
        assert_eq!(
            r.env.calls(),
            vec!["add_person", "list_people", "add_person"]
        );
    }

    #[tokio::test]
    async fn a_cancelled_intent_is_not_sent() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        {
            let mut s = r.queue.lock(DB, t0()).await.unwrap();
            s.transition("a", IntentState::Cancelled, None, t0())
                .unwrap();
        }
        assert_eq!(r.settle().await, Step::Idle);
        assert!(r.env.calls().is_empty());
    }

    async fn removal_with_base(r: &Rig) {
        let base = crate::membership_intents::IntentBase {
            status: "active".into(),
            role: Some("member".into()),
            claimed: true,
            read_at: t0(),
        };
        r.enqueue(NewIntent {
            base: Some(base),
            ..new_intent(
                "rm",
                IntentKind::RemovePerson,
                Some("bob@x.com"),
                None,
                None,
            )
        })
        .await;
    }

    #[tokio::test]
    async fn a_session_that_changes_after_the_list_read_stops_the_send_and_counts_nothing() {
        for (view, want) in [
            (
                SessionView {
                    signed_in_uid: Some("uid-2".into()),
                    bound_schema: "tenant_a".into(),
                    workspace: WorkspaceState::Active,
                },
                Step::Waiting(Hold::OtherAccount),
            ),
            (
                SessionView {
                    signed_in_uid: Some("uid-1".into()),
                    bound_schema: "tenant_a".into(),
                    workspace: WorkspaceState::Suspended,
                },
                Step::Waiting(Hold::Suspended),
            ),
            (
                SessionView {
                    signed_in_uid: Some("uid-1".into()),
                    bound_schema: "tenant_a".into(),
                    workspace: WorkspaceState::Removed,
                },
                Step::Paused,
            ),
            (
                SessionView {
                    signed_in_uid: Some("uid-1".into()),
                    bound_schema: "tenant_b".into(),
                    workspace: WorkspaceState::Active,
                },
                Step::Waiting(Hold::OtherWorkspace),
            ),
        ] {
            let mut r = rig();
            removal_with_base(&r).await;
            r.env
                .push(people(&[("bob@x.com", "member", "active", true)]));
            // Step one: the session is read (call 1), the list is read, the send waits out
            // the spacing. Step two reads the session (call 2) and again just before the
            // send (call 3): that is where the change lands.
            *r.env.swap.lock().unwrap() = Some((3, view));
            assert!(matches!(r.step().await, Step::Sleep(_)));
            r.env.advance(secs(1));
            assert_eq!(r.step().await, want);
            if want == Step::Paused {
                // Removed: the account's queued change is dropped with the workspace.
                assert!(r.queue.lock(DB, t0()).await.unwrap().list().is_empty());
                assert_eq!(r.env.calls(), vec!["list_people"]);
                continue;
            }
            assert_eq!(
                r.env.calls(),
                vec!["list_people"],
                "nothing but the read went out"
            );
            let i = r.get("rm").await;
            assert_eq!(i.state, IntentState::Pending);
            assert_eq!((i.attempts, i.retries), (0, 0));
            assert!(r
                .env
                .states_at_call
                .lock()
                .unwrap()
                .iter()
                .all(|s| *s == Some(IntentState::Pending)));
        }
    }

    #[tokio::test]
    async fn a_send_the_environment_refuses_is_taken_back_without_counting() {
        let mut r = rig();
        r.add("a", "a@x.com").await;
        r.env.push(Sent::NotSent);
        assert_eq!(r.step().await, Step::Worked);
        let i = r.get("a").await;
        assert_eq!(i.state, IntentState::Pending);
        assert_eq!((i.attempts, i.retries), (0, 0));
        assert_eq!(i.sent_at, None);
        assert_eq!(i.last_error_kind, None);
        // The loop does not spin: the next call waits out the spacing.
        assert_eq!(r.step().await, Step::Sleep(t0() + secs(1)));
        // A list read that was not sent records nothing either.
        let mut r = rig();
        removal_with_base(&r).await;
        r.env.push(Sent::NotSent);
        assert_eq!(r.step().await, Step::Worked);
        let i = r.get("rm").await;
        assert_eq!(
            (i.state, i.attempts, i.retries),
            (IntentState::Pending, 0, 0)
        );
    }

    #[tokio::test]
    async fn a_list_read_counts_toward_spacing_and_is_not_repeated_for_the_same_send() {
        let mut r = rig();
        removal_with_base(&r).await;
        r.env
            .push(people(&[("bob@x.com", "member", "active", true)]));
        r.env.push(ok(r#"{"outcome":"removed"}"#));
        // The read and the send are never closer than a second.
        assert_eq!(r.step().await, Step::Sleep(t0() + secs(1)));
        assert_eq!(r.env.calls(), vec!["list_people"]);
        r.env.advance(secs(1));
        r.step().await;
        assert_eq!(
            r.env.calls(),
            vec!["list_people", "remove_person"],
            "one list read"
        );
        assert_eq!(r.get("rm").await.state, IntentState::Applied);
    }

    #[tokio::test]
    async fn a_session_the_cloud_keeps_rejecting_is_retried_with_a_growing_capped_delay() {
        let mut r = rig();
        r.enqueue(new_intent(
            "leave",
            IntentKind::LeaveTenant,
            None,
            None,
            None,
        ))
        .await;
        let mut waits = Vec::new();
        for _ in 0..10 {
            r.env.push(err(401, &pg("PGRST301", None, "JWT expired")));
            assert_eq!(r.step().await, Step::Worked);
            let i = r.get("leave").await;
            assert_eq!(i.last_error_kind.as_deref(), Some("auth_expired"));
            let at = i.next_attempt_at.unwrap();
            waits.push((at - r.env.now()).num_seconds());
            r.env.advance(at - r.env.now());
        }
        assert_eq!(waits, vec![5, 5, 8, 16, 32, 64, 128, 256, 300, 300]);
        assert_eq!(*r.env.refreshes.lock().unwrap(), 10);
    }

    #[tokio::test]
    async fn a_step_that_changed_something_tells_the_watchers_and_an_idle_one_does_not() {
        let mut r = rig();
        let changes = r.queue.subscribe();
        assert_eq!(r.step().await, Step::Idle);
        assert!(!changes.has_changed().unwrap(), "idle changes nothing");
        r.add("a", "a@x.com").await;
        r.env.push(ok(ADDED));
        assert_eq!(r.step().await, Step::Worked);
        assert!(changes.has_changed().unwrap(), "a worked step is announced");
    }

    #[tokio::test]
    async fn a_removed_account_loses_only_its_own_changes_for_that_workspace() {
        let mut r = rig();
        r.add("mine", "a@x.com").await;
        r.add("also-mine", "b@x.com").await;
        // Another account's change for the same workspace, and the same account's change for
        // another workspace, are not this removal's business.
        let mut other = new_intent(
            "other-account",
            IntentKind::AddPerson,
            Some("c@x.com"),
            None,
            Some("member"),
        );
        other.author_uid = "uid-2".into();
        r.enqueue(other).await;
        let mut elsewhere = new_intent(
            "elsewhere",
            IntentKind::AddPerson,
            Some("d@x.com"),
            None,
            Some("member"),
        );
        elsewhere.schema = "tenant_b".into();
        r.enqueue(elsewhere).await;
        // The people lists cached for the removed account go with its changes; another
        // account's cache for the same database stays.
        for account in ["uid-1", "uid-2"] {
            crate::membership_read_cache::record_people(
                &r.env.root,
                account,
                DB,
                "tenant_a",
                account,
                vec![],
                t0(),
            )
            .unwrap();
        }
        let root = r.env.root.clone();
        let cache_of =
            |account: &str| crate::membership_read_cache::cache_path(&root, account, DB).unwrap();
        r.env.set_workspace(WorkspaceState::Removed);
        let mut changes = r.queue.subscribe();
        changes.mark_unchanged();
        assert_eq!(r.step().await, Step::Paused);
        assert!(
            !cache_of("uid-1").exists(),
            "the removed account's cache is gone"
        );
        assert!(cache_of("uid-2").exists(), "another account's cache stays");
        assert!(changes.has_changed().unwrap(), "watchers are told");
        let ids: Vec<String> = r
            .queue
            .lock(DB, t0())
            .await
            .unwrap()
            .list()
            .iter()
            .map(|i| i.intent_id.clone())
            .collect();
        assert_eq!(
            ids,
            vec!["other-account".to_string(), "elsewhere".to_string()]
        );
        assert!(
            r.env.calls().is_empty(),
            "nothing is sent for a removed account"
        );
        // It is persisted: a fresh open sees the same.
        drop(r.queue.lock(DB, t0()).await.unwrap());
        let (s, _) = IntentStore::open(&r.env.root, "uid", DB, t0()).unwrap();
        assert_eq!(s.list().len(), 2);
    }

    #[tokio::test]
    async fn discarding_a_database_drops_its_queue_and_file_and_nothing_else() {
        let dir = tempdir().unwrap();
        let q = QueueHandle::new(dir.path().to_path_buf(), "uid".into());
        for db in ["db-1", "db-2"] {
            let mut s = q.lock(db, t0()).await.unwrap();
            s.enqueue(
                new_intent(
                    "a",
                    IntentKind::AddPerson,
                    Some("a@x.com"),
                    None,
                    Some("member"),
                ),
                t0(),
            )
            .unwrap();
        }
        // db-2 is the open one; discarding db-1 leaves it alone.
        q.discard_database("db-1").await.unwrap();
        assert!(
            !crate::membership_intents::intents_path(dir.path(), "uid", "db-1")
                .unwrap()
                .exists()
        );
        assert!(
            crate::membership_intents::intents_path(dir.path(), "uid", "db-2")
                .unwrap()
                .exists()
        );
        assert_eq!(q.lock("db-2", t0()).await.unwrap().list().len(), 1);
        // Discarding the open one drops it from memory too: nothing rewrites the file.
        q.discard_database("db-2").await.unwrap();
        assert!(
            !crate::membership_intents::intents_path(dir.path(), "uid", "db-2")
                .unwrap()
                .exists()
        );
        assert!(q.lock("db-2", t0()).await.unwrap().list().is_empty());
        assert!(
            !crate::membership_intents::intents_path(dir.path(), "uid", "db-2")
                .unwrap()
                .exists(),
            "an empty queue writes no file"
        );
        // Absent is fine.
        q.discard_database("db-9").await.unwrap();
    }

    #[tokio::test]
    async fn any_local_user_name_and_database_id_gets_its_own_queue() {
        let dir = tempdir().unwrap();
        let mk = |user: &str| QueueHandle::new(dir.path().to_path_buf(), user.into());
        for (user, db) in [
            ("bob.smith", "db-1"),
            ("bob/../x", "db-1"),
            ("bob.smith", "d.b/1"),
        ] {
            let q = mk(user);
            let mut s = q.lock(db, t0()).await.expect("the queue opens");
            s.enqueue(
                new_intent(
                    &format!("{user}{db}").replace(['/', '.'], "_"),
                    IntentKind::AddPerson,
                    Some("a@x.com"),
                    None,
                    Some("member"),
                ),
                t0(),
            )
            .unwrap();
        }
        // Different names do not share a queue.
        assert_eq!(
            mk("bob.smith")
                .lock("db-1", t0())
                .await
                .unwrap()
                .list()
                .len(),
            1
        );
        assert_eq!(
            mk("bob/../x")
                .lock("db-1", t0())
                .await
                .unwrap()
                .list()
                .len(),
            1
        );
        assert!(mk("bob.smith")
            .lock("db-7", t0())
            .await
            .unwrap()
            .list()
            .is_empty());
        // And a safe name is used as it is.
        assert_eq!(crate::private_file::safe_key("uid-1_A"), "uid-1_A");
        mk("bob.smith").discard_database("d.b/1").await.unwrap();
    }

    #[tokio::test]
    async fn the_run_loop_sends_when_woken_and_stops_when_cancelled() {
        let dir = tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let queue = std::sync::Arc::new(QueueHandle::new(root.clone(), "uid".into()));
        let env = std::sync::Arc::new(FakeEnv::new(root));
        env.push(ok(ADDED));
        let cancel = CancellationToken::new();
        let task = {
            let (q, e, c) = (queue.clone(), env.clone(), cancel.clone());
            tokio::spawn(async move { run(&q, &*e, &c).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        {
            let mut s = queue.lock(DB, env.now()).await.unwrap();
            s.enqueue(
                new_intent(
                    "a",
                    IntentKind::AddPerson,
                    Some("a@x.com"),
                    None,
                    Some("member"),
                ),
                env.now(),
            )
            .unwrap();
        }
        queue.wake();
        for _ in 0..100 {
            let done = queue
                .lock(DB, env.now())
                .await
                .unwrap()
                .get("a")
                .map(|i| i.state)
                == Some(IntentState::Applied);
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            queue
                .lock(DB, env.now())
                .await
                .unwrap()
                .get("a")
                .unwrap()
                .state,
            IntentState::Applied
        );
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn the_queue_follows_the_active_database() {
        let dir = tempdir().unwrap();
        let q = QueueHandle::new(dir.path().to_path_buf(), "uid".into());
        {
            let mut s = q.lock("db-1", t0()).await.unwrap();
            s.enqueue(
                new_intent(
                    "a",
                    IntentKind::AddPerson,
                    Some("a@x.com"),
                    None,
                    Some("member"),
                ),
                t0(),
            )
            .unwrap();
        }
        assert!(q.lock("db-2", t0()).await.unwrap().list().is_empty());
        assert_eq!(q.lock("db-1", t0()).await.unwrap().list().len(), 1);
    }
}
