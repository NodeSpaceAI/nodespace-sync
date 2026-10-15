//! The collection admin commands (sync#535): thin wrappers over the daemon's `ListMembers`,
//! `SetMember`, `RemoveMember`, `OpenCollectionToEveryone` and `GetCollectionAdminState`.
//!
//! Like the People commands the plugin decides nothing: the daemon forwards the caller's own
//! session to the tenant functions and the database refuses what the caller may not do. A
//! refusal reaches the frontend as the database's own text (for example "You can't remove or
//! demote the last admin" is the frontend's wording of the last-admin refusal, not ours).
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
use crate::people::call;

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
) -> Result<Roster, String> {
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
) -> Result<(), String> {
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
) -> Result<(), String> {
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
) -> Result<(), String> {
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
) -> Result<CollectionAdminState, String> {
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
