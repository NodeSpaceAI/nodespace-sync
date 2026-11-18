//! The People commands (ADR-096 section 5): thin wrappers over the daemon's `ListPeople`,
//! `AddPerson`, `RemovePerson`, `SetPersonRole` and `ListTenantMembers` calls, and the queue's
//! `ListIntents`, `CancelIntent`, `ConfirmIntent`, `DiscardIntent` and `GetCachedPeople`.
//!
//! A change the daemon only saved on this device (offline, or past its short wait) is NOT a
//! failure and NOT done: `add_person`, `remove_person` and `set_person_role` return it with its
//! `intent_state`, and the frontend says in words what is not true yet.
//!
//! The plugin decides nothing about who may do what: the daemon forwards the caller's own
//! session to the tenant functions and the database refuses a plain member, a tenant admin
//! touching a tenant admin, and anyone but the owner changing a role. A refusal reaches the
//! frontend as the daemon's message, unchanged (the database's own text, or the daemon's
//! "Enter a valid email address." and "This person is already in the workspace."), so the
//! frontend shows exactly what the database said.

use std::future::Future;
use std::time::Duration;

use serde::Serialize;
use tauri::{AppHandle, Manager, Runtime};

use crate::link::DaemonLink;
use crate::pb::cloud_sync_service_client::CloudSyncServiceClient;
use crate::pb::{
    AddPersonRequest, GetCachedPeopleRequest, IntentInfo, IntentRef, ListIntentsRequest,
    ListPeopleRequest, ListTenantMembersRequest, RemovePersonRequest, SetPersonRoleRequest,
};

/// Bound on every People call.
const PEOPLE_TIMEOUT: Duration = Duration::from_secs(15);

const NO_LINK: &str = "the Sync daemon is not connected yet";

/// One entry of the workspace's people list: an address the owner or an admin added.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Person {
    pub email: String,
    /// `owner`, `tenant_admin` or `member`.
    pub role: String,
    /// `active` or `removed`.
    pub status: String,
    /// Whether the person has signed in and bound the workspace.
    pub claimed: bool,
    /// The person node id, the key of `set_person_role`; empty when the cloud predates it.
    pub person_node_id: String,
}

/// One person of the workspace roster (any active member may read it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Member {
    pub person_id: String,
    /// The signed-in email; empty when the database does not know it.
    pub email: String,
    pub role: String,
    pub status: String,
}

/// What `add_person` did: `added` or `reactivated` when the cloud answered, `queued` or
/// `needs_confirmation` when the change is only saved on this device. `intent_id` and
/// `intent_state` name the saved change (`pending`, `sending`, `needs_confirmation`, `applied`,
/// `cancelled`, ...); both are empty when the daemon recorded none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Added {
    pub outcome: String,
    pub email: String,
    pub role: String,
    pub person_node_id: String,
    pub intent_id: String,
    pub intent_state: String,
}

/// What `remove_person` did: `removed` or `already_removed`, or `queued` / `needs_confirmation`
/// when the change is only saved on this device (the person still has access).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Removed {
    pub outcome: String,
    pub email: String,
    pub person_node_id: String,
    pub intent_id: String,
    pub intent_state: String,
}

/// What `set_person_role` did: the saved change and where it stands (`applied` when the cloud
/// answered; anything else means the role has not changed yet).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RoleChange {
    pub intent_id: String,
    pub intent_state: String,
}

/// Why a daemon call failed: the text shown, and whether it was a refusal of the caller's standing
/// (the daemon answers those PERMISSION_DENIED, whichever SQLSTATE or `access_refused` hint the
/// database sent).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CallFailure {
    pub message: String,
    pub standing_refused: bool,
    /// The database's own hint for the refusal (a stable token such as `last_member`), when the
    /// daemon put one on the status ([`REFUSAL_HINT_METADATA_KEY`]).
    pub hint: Option<String>,
}

/// The metadata key on a refused call's status that carries the database's hint. The daemon
/// sets it (`nodespaced-sync/src/cloud_sync/grpc.rs`); the two crates share no code, so a test on
/// each side pins the literal.
pub(crate) const REFUSAL_HINT_METADATA_KEY: &str = "x-nodespace-refusal-hint";

/// The longest hint token read from a status.
const REFUSAL_HINT_MAX_LEN: usize = 64;

/// The hint on a status when it is a stable token (non-empty, at most [`REFUSAL_HINT_MAX_LEN`]
/// bytes of lowercase ASCII letters, digits and underscores); anything else is left out.
pub(crate) fn refusal_hint(status: &tonic::Status) -> Option<String> {
    let hint = status
        .metadata()
        .get(REFUSAL_HINT_METADATA_KEY)?
        .to_str()
        .ok()?;
    let token = !hint.is_empty()
        && hint.len() <= REFUSAL_HINT_MAX_LEN
        && hint
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    token.then(|| hint.to_string())
}

/// Runs one daemon call on the shared channel, bounded in time; a refusal is the daemon's
/// message only (no "failed:" prefix, no gRPC code), which is what the person is shown.
pub(crate) async fn call<R, T, F, Fut>(app: &AppHandle<R>, what: &str, f: F) -> Result<T, String>
where
    R: Runtime,
    F: FnOnce(CloudSyncServiceClient<tonic::transport::Channel>) -> Fut,
    Fut: Future<Output = Result<T, tonic::Status>>,
{
    call_checked(app, what, f).await.map_err(|e| e.message)
}

/// [`call`], keeping whether the failure was a refusal of the caller's standing.
pub(crate) async fn call_checked<R, T, F, Fut>(
    app: &AppHandle<R>,
    what: &str,
    f: F,
) -> Result<T, CallFailure>
where
    R: Runtime,
    F: FnOnce(CloudSyncServiceClient<tonic::transport::Channel>) -> Fut,
    Fut: Future<Output = Result<T, tonic::Status>>,
{
    let plain = |message: String| CallFailure {
        message,
        standing_refused: false,
        hint: None,
    };
    let link = app
        .try_state::<DaemonLink>()
        .ok_or_else(|| plain(NO_LINK.to_string()))?;
    let client = CloudSyncServiceClient::new(link.channel().await);
    match tokio::time::timeout(PEOPLE_TIMEOUT, f(client)).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(status)) => Err(CallFailure {
            message: refusal(&status),
            standing_refused: status.code() == tonic::Code::PermissionDenied,
            hint: refusal_hint(&status),
        }),
        Err(_elapsed) => {
            tracing::warn!("nodespace-sync: {what} timed out");
            Err(plain("The request timed out. Try again.".to_string()))
        }
    }
}

/// The text shown for a refused call: the daemon's message, or the code's name when it sent none.
pub(crate) fn refusal(status: &tonic::Status) -> String {
    let message = status.message().trim();
    if message.is_empty() {
        format!("The request was refused ({:?}).", status.code())
    } else {
        message.to_string()
    }
}

/// The workspace's people list (owner and tenant admins; the database refuses anyone else).
/// The owner is the first row; every row carries its person node id.
#[tauri::command]
pub async fn list_people<R: Runtime>(app: AppHandle<R>) -> Result<Vec<Person>, String> {
    let response = call(&app, "ListPeople", |mut c| async move {
        c.list_people(ListPeopleRequest {}).await
    })
    .await?;
    Ok(response
        .into_inner()
        .people
        .into_iter()
        .map(|p| Person {
            email: p.email,
            role: p.role,
            status: p.status,
            claimed: p.claimed,
            person_node_id: p.person_node_id,
        })
        .collect())
}

/// The workspace roster with person ids (any active member may read it; removed people are
/// not in it). The People section reads the viewer's own role from it.
#[tauri::command]
pub async fn list_tenant_members<R: Runtime>(app: AppHandle<R>) -> Result<Vec<Member>, String> {
    let response = call(&app, "ListTenantMembers", |mut c| async move {
        c.list_tenant_members(ListTenantMembersRequest {}).await
    })
    .await?;
    Ok(response
        .into_inner()
        .members
        .into_iter()
        .map(|m| Member {
            person_id: m.person_id,
            email: m.email,
            role: m.role,
            status: m.status,
        })
        .collect())
}

/// Adds a person by email with the role `member` or `tenant_admin` (the latter only for the
/// owner). The database trims, lowercases and validates the address.
#[tauri::command]
pub async fn add_person<R: Runtime>(
    app: AppHandle<R>,
    email: String,
    role: String,
) -> Result<Added, String> {
    let response = call(&app, "AddPerson", |mut c| async move {
        c.add_person(AddPersonRequest {
            email,
            role,
            intent_id: String::new(),
        })
        .await
    })
    .await?;
    let r = response.into_inner();
    Ok(Added {
        outcome: r.outcome,
        email: r.email,
        role: r.role,
        person_node_id: r.person_node_id,
        intent_id: r.intent_id,
        intent_state: r.intent_state,
    })
}

/// Removes (deactivates) a person by email. Nothing is deleted in the cloud.
#[tauri::command]
pub async fn remove_person<R: Runtime>(
    app: AppHandle<R>,
    email: String,
) -> Result<Removed, String> {
    let response = call(&app, "RemovePerson", |mut c| async move {
        c.remove_person(RemovePersonRequest {
            email,
            intent_id: String::new(),
        })
        .await
    })
    .await?;
    let r = response.into_inner();
    Ok(Removed {
        outcome: r.outcome,
        email: r.email,
        person_node_id: r.person_node_id,
        intent_id: r.intent_id,
        intent_state: r.intent_state,
    })
}

/// Sets a bound person's role to `member` or `tenant_admin` (the owner only). The key is the
/// person node id of the `list_people` row; a person who never signed in has no identity row
/// and the database answers "no tenant identity for that person".
#[tauri::command]
pub async fn set_person_role<R: Runtime>(
    app: AppHandle<R>,
    person_id: String,
    role: String,
) -> Result<RoleChange, String> {
    let response = call(&app, "SetPersonRole", |mut c| async move {
        c.set_person_role(SetPersonRoleRequest {
            person_id,
            role,
            intent_id: String::new(),
        })
        .await
    })
    .await?;
    let ack = response.into_inner();
    Ok(RoleChange {
        intent_id: ack.intent_id,
        intent_state: ack.intent_state,
    })
}

/// One change saved on this device, as the daemon describes it. Field names are the daemon's.
/// `target_address`, `result_message` and the role are empty once the result has been seen (and
/// for everything when signed out).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Intent {
    pub intent_id: String,
    /// `add_person`, `remove_person`, `remove_person_by_id`, `set_tenant_role`,
    /// `remove_from_tenant` or `leave_tenant`.
    pub kind: String,
    pub target_address: String,
    pub target_person_id: String,
    pub role: String,
    /// `pending`, `sending`, `needs_confirmation`, `applied`, `refused`, `cancelled` or `expired`.
    pub state: String,
    pub attempts: u32,
    pub retries: u32,
    /// Why it waits or is held (`transient`, `auth_expired`, `too_old`, `target_changed`, ...).
    pub last_error_kind: String,
    pub result_outcome: String,
    pub result_http_status: u32,
    pub result_code: String,
    pub result_hint: String,
    pub result_message: String,
    pub created_at_ms: i64,
    pub finished_at_ms: i64,
    pub next_attempt_at_ms: i64,
    pub result_shown: bool,
}

impl From<IntentInfo> for Intent {
    fn from(i: IntentInfo) -> Self {
        Self {
            intent_id: i.intent_id,
            kind: i.kind,
            target_address: i.target_address,
            target_person_id: i.target_person_id,
            role: i.role,
            state: i.state,
            attempts: i.attempts,
            retries: i.retries,
            last_error_kind: i.last_error_kind,
            result_outcome: i.result_outcome,
            result_http_status: i.result_http_status,
            result_code: i.result_code,
            result_hint: i.result_hint,
            result_message: i.result_message,
            created_at_ms: i.created_at_ms,
            finished_at_ms: i.finished_at_ms,
            next_attempt_at_ms: i.next_attempt_at_ms,
            result_shown: i.result_shown,
        }
    }
}

/// The last good people list and roster with the time each was read (milliseconds since the
/// epoch; `None` when that list was never read). A display aid for when the cloud cannot be
/// reached; the cloud still decides what is allowed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CachedPeople {
    pub people: Option<CachedList<Person>>,
    pub roster: Option<CachedList<Member>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CachedList<T> {
    pub read_at_ms: i64,
    pub rows: Vec<T>,
}

/// The changes saved on this device: open ones, and finished ones whose result has not been
/// seen yet.
#[tauri::command]
pub async fn list_intents<R: Runtime>(app: AppHandle<R>) -> Result<Vec<Intent>, String> {
    let response = call(&app, "ListIntents", |mut c| async move {
        c.list_intents(ListIntentsRequest {}).await
    })
    .await?;
    Ok(response
        .into_inner()
        .intents
        .into_iter()
        .map(Intent::from)
        .collect())
}

/// Withdraws a change that has not been sent. A change being sent cannot be cancelled.
#[tauri::command]
pub async fn cancel_intent<R: Runtime>(
    app: AppHandle<R>,
    intent_id: String,
) -> Result<Intent, String> {
    let response = call(&app, "CancelIntent", |mut c| async move {
        c.cancel_intent(IntentRef { intent_id }).await
    })
    .await?;
    Ok(response.into_inner().into())
}

/// "Send anyway" for a change held for confirmation.
#[tauri::command]
pub async fn confirm_intent<R: Runtime>(
    app: AppHandle<R>,
    intent_id: String,
) -> Result<Intent, String> {
    let response = call(&app, "ConfirmIntent", |mut c| async move {
        c.confirm_intent(IntentRef { intent_id }).await
    })
    .await?;
    Ok(response.into_inner().into())
}

/// Drops a held change, or records that a finished change's result was seen.
#[tauri::command]
pub async fn discard_intent<R: Runtime>(
    app: AppHandle<R>,
    intent_id: String,
) -> Result<Intent, String> {
    let response = call(&app, "DiscardIntent", |mut c| async move {
        c.discard_intent(IntentRef { intent_id }).await
    })
    .await?;
    Ok(response.into_inner().into())
}

/// The last good people list and roster with their ages, for the view when the cloud cannot be
/// reached. Signed out, the daemon refuses.
#[tauri::command]
pub async fn get_cached_people<R: Runtime>(app: AppHandle<R>) -> Result<CachedPeople, String> {
    let response = call(&app, "GetCachedPeople", |mut c| async move {
        c.get_cached_people(GetCachedPeopleRequest {}).await
    })
    .await?;
    let r = response.into_inner();
    Ok(CachedPeople {
        people: r.has_people.then(|| CachedList {
            read_at_ms: r.people_read_at_ms,
            rows: r
                .people
                .into_iter()
                .map(|p| Person {
                    email: p.email,
                    role: p.role,
                    status: p.status,
                    claimed: p.claimed,
                    person_node_id: p.person_node_id,
                })
                .collect(),
        }),
        roster: r.has_roster.then(|| CachedList {
            read_at_ms: r.roster_read_at_ms,
            rows: r
                .roster
                .into_iter()
                .map(|m| Member {
                    person_id: m.person_id,
                    email: m.email,
                    role: m.role,
                    status: m.status,
                })
                .collect(),
        }),
    })
}
