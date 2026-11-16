//! The collection admin commands (sync#535): thin wrappers over the daemon's `ListMembers`,
//! `SetMember`, `RemoveMember`, `OpenCollectionToEveryone` and `GetCollectionAdminState`.
//!
//! Like the People commands the plugin decides nothing: the daemon forwards the caller's own
//! session to the tenant functions and the database refuses what the caller may not do. A
//! refusal reaches the frontend as the database's own text (for example "You can't remove or
//! demote the last admin" is the frontend's wording of the last-admin refusal, not ours), as
//! `{ message, marker }`: a refusal of the caller's standing carries `marker: "access_refused"`,
//! which the frontend matches instead of the text.
//!
//! The one thing this module adds is the answer to a version mismatch. The app and the daemon
//! ship together, so a daemon that does not know `OpenCollectionToEveryone` or
//! `GetCollectionAdminState` means one of them is older than the other; the daemon then answers
//! UNIMPLEMENTED at once (it never hangs) and the command says to update instead of showing a
//! bare code.

use serde::Serialize;
use tauri::{AppHandle, Runtime};

use crate::pb::{
    GetCollectionAdminStateRequest, ListMembersRequest, OpenCollectionToEveryoneRequest,
    RemoveMemberRequest, SetMemberRequest,
};
use crate::people::{call_checked, CallFailure};

/// Shown when the daemon (or the workspace) does not offer a collection admin call.
pub(crate) const NOT_SUPPORTED: &str =
    "This version of NodeSpace Sync does not support that yet. Update NodeSpace Sync and try again.";

/// A daemon that does not know the call answers UNIMPLEMENTED with a bare code; say what to do.
/// The daemon's own UNIMPLEMENTED for a workspace without the cloud function carries its own
/// text and is kept.
fn versioned(status: tonic::Status) -> tonic::Status {
    if status.code() == tonic::Code::Unimplemented && status.message().trim().is_empty() {
        tonic::Status::unimplemented(NOT_SUPPORTED)
    } else {
        status
    }
}

/// The stable marker on a refusal of the caller's standing: the cloud's `access_refused` hint (the
/// daemon answers every such refusal PERMISSION_DENIED). The frontend tells that refusal by the
/// marker and not by the database's wording.
pub const ACCESS_REFUSED: &str = "access_refused";

/// A failed collection command as the frontend receives it:
/// `{ "message": ..., "marker": ..., "hint": ... }`. `message` is the daemon's text, unchanged;
/// `marker` is present only for a refusal of the caller's standing; `hint` is the database's own
/// stable hint for the refusal (`last_member`, `holds_chat_nodes`, ...) when it sent one, which
/// the frontend matches before it falls back to the wording.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CollectionAdminError {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub marker: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl CollectionAdminError {
    pub(crate) fn plain(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            marker: None,
            hint: None,
        }
    }
    pub(crate) fn standing(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            marker: Some(ACCESS_REFUSED),
            hint: None,
        }
    }
    pub(crate) fn with_hint(mut self, hint: Option<String>) -> Self {
        self.hint = hint;
        self
    }
}

impl From<CallFailure> for CollectionAdminError {
    fn from(failure: CallFailure) -> Self {
        let error = if failure.standing_refused {
            Self::standing(failure.message)
        } else {
            Self::plain(failure.message)
        };
        error.with_hint(failure.hint)
    }
}

/// One daemon call of this module: [`call_checked`] with its failure in the frontend's shape.
async fn call<R, T, F, Fut>(app: &AppHandle<R>, what: &str, f: F) -> Result<T, CollectionAdminError>
where
    R: Runtime,
    F: FnOnce(
        crate::pb::cloud_sync_service_client::CloudSyncServiceClient<tonic::transport::Channel>,
    ) -> Fut,
    Fut: std::future::Future<Output = Result<T, tonic::Status>>,
{
    call_checked(app, what, f).await.map_err(Into::into)
}

/// One member of a collection with the tier they hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CollectionMember {
    pub person_id: String,
    /// `admin`, `modify` or `readOnly`.
    pub permission: String,
}

/// A collection's roster, and whether the open-collection stakeholder rule lets the caller add
/// a first member or grant admin (`None` when the cloud could not say: hide nothing on its
/// account and rely on the refusal).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Roster {
    pub members: Vec<CollectionMember>,
    pub stakeholder_gate_allows_caller: Option<bool>,
}

/// What the caller may do on a collection. Every flag is false for a collection the caller
/// cannot read, so false does not tell "no" from "cannot see it".
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CollectionAdminState {
    pub caller_is_admin: bool,
    pub has_active_admin: bool,
    pub is_restricted: bool,
    pub is_private: bool,
    pub caller_may_restrict: bool,
    pub caller_is_backstop: bool,
}

/// The members of a collection and their tiers (any member may read it).
#[tauri::command]
pub async fn list_members<R: Runtime>(
    app: AppHandle<R>,
    collection_id: String,
) -> Result<Roster, CollectionAdminError> {
    let response = call(&app, "ListMembers", |mut c| async move {
        c.list_members(ListMembersRequest { collection_id })
            .await
            .map_err(versioned)
    })
    .await?
    .into_inner();
    Ok(Roster {
        members: response
            .members
            .into_iter()
            .map(|m| CollectionMember {
                person_id: m.person_id,
                permission: m.permission,
            })
            .collect(),
        stakeholder_gate_allows_caller: response.stakeholder_gate_allows_caller,
    })
}

/// Gives `person_id` the tier `permission` (`admin`, `modify` or `readOnly`) on a collection;
/// on an open collection the first member restricts it.
#[tauri::command]
pub async fn set_member<R: Runtime>(
    app: AppHandle<R>,
    collection_id: String,
    person_id: String,
    permission: String,
) -> Result<(), CollectionAdminError> {
    call(&app, "SetMember", |mut c| async move {
        c.set_member(SetMemberRequest {
            collection_id,
            person_id,
            permission,
        })
        .await
        .map_err(versioned)
    })
    .await?;
    Ok(())
}

/// Removes `person_id` from a collection (the database refuses removing the last admin).
#[tauri::command]
pub async fn remove_member<R: Runtime>(
    app: AppHandle<R>,
    collection_id: String,
    person_id: String,
) -> Result<(), CollectionAdminError> {
    call(&app, "RemoveMember", |mut c| async move {
        c.remove_member(RemoveMemberRequest {
            collection_id,
            person_id,
        })
        .await
        .map_err(versioned)
    })
    .await?;
    Ok(())
}

/// Removes every member grant of a collection at once, so everyone in the workspace can read it.
/// Never a private collection; the caller must be its admin (or the owner as the backstop).
#[tauri::command]
pub async fn open_collection_to_everyone<R: Runtime>(
    app: AppHandle<R>,
    collection_id: String,
) -> Result<(), CollectionAdminError> {
    call(&app, "OpenCollectionToEveryone", |mut c| async move {
        c.open_collection_to_everyone(OpenCollectionToEveryoneRequest { collection_id })
            .await
            .map_err(versioned)
    })
    .await?;
    Ok(())
}

/// What the caller may do on a collection, so the controls shown are the ones that will work.
#[tauri::command]
pub async fn collection_admin_state<R: Runtime>(
    app: AppHandle<R>,
    collection_id: String,
) -> Result<CollectionAdminState, CollectionAdminError> {
    let s = call(&app, "GetCollectionAdminState", |mut c| async move {
        c.get_collection_admin_state(GetCollectionAdminStateRequest { collection_id })
            .await
            .map_err(versioned)
    })
    .await?
    .into_inner();
    Ok(CollectionAdminState {
        caller_is_admin: s.caller_is_admin,
        has_active_admin: s.has_active_admin,
        is_restricted: s.is_restricted,
        is_private: s.is_private,
        caller_may_restrict: s.caller_may_restrict,
        caller_is_backstop: s.caller_is_backstop,
    })
}
