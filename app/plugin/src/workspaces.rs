//! The workspace discovery command: a thin wrapper over the daemon's `ListWorkspaces` (the
//! person's rows of `my_tenant_memberships()`), plus the one fact the account card cannot get
//! from the rows alone, which of them this device's database is bound to.
//!
//! The daemon marks no bound workspace in the discovery rows: `source` `bound` only says the
//! person has an identity in that workspace, and a person can have one in several. The active
//! database's bound person node id (`GetIdentity`) is what names the workspace, so the plugin
//! compares it with each row's `person_node_id` and sets `current` on the match. The comparison
//! never matches an empty id (the owner's first bind has no person node yet, and neither has the
//! identity), and a failed `GetIdentity` leaves every row unmarked: the list still arrives.

use serde::Serialize;
use tauri::{AppHandle, Runtime};

use crate::pb::{ActivateDatabaseRequest, GetIdentityRequest, ListWorkspacesRequest};
use crate::people::call;

/// One workspace the signed-in person has a row in, with the six discovery columns as the
/// daemon reports them. Removed and suspended workspaces are included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Workspace {
    /// The workspace's schema name (`tenant` in `my_tenant_memberships()`).
    pub tenant_schema: String,
    pub display_name: String,
    /// Empty for the owner's first bind (the person node does not exist yet).
    pub person_node_id: String,
    /// `owner`, `tenant_admin` or `member`.
    pub role: String,
    /// `active`, `suspended` or `removed`.
    pub status: String,
    /// `bound`, `entry` or `owner`.
    pub source: String,
    /// Whether this is the workspace the active database is bound to. A removed or suspended
    /// workspace the database is still bound to is marked too: the card then names it next to
    /// its stopped-state message.
    pub current: bool,
    /// The database on this device that is bound to this workspace (a workspace has at most one
    /// per machine); empty until the person has signed in to the workspace here.
    pub database_id: String,
    /// Whether that database is the active one, the one that syncs.
    pub active: bool,
}

/// The rows, with `current` set on the one whose person node is the active database's bound
/// identity. `bound_person` is empty when there is none (or it could not be read).
pub(crate) fn mark_current(
    rows: Vec<crate::pb::WorkspaceInfo>,
    bound_person: &str,
) -> Vec<Workspace> {
    rows.into_iter()
        .map(|w| Workspace {
            current: !bound_person.is_empty() && w.person_node_id == bound_person,
            tenant_schema: w.tenant_schema,
            display_name: w.display_name,
            person_node_id: w.person_node_id,
            role: w.role,
            status: w.status,
            source: w.source,
            database_id: w.database_id,
            active: w.active,
        })
        .collect()
}

/// The person's workspaces from the daemon's discovery. Needs a signed-in session: without one
/// the daemon's refusal ("no session token — sign in first") is the error.
#[tauri::command]
pub async fn list_workspaces<R: Runtime>(app: AppHandle<R>) -> Result<Vec<Workspace>, String> {
    // Both calls at once, so a slow identity read cannot double the wait.
    let (rows, identity) = tokio::join!(
        call(&app, "ListWorkspaces", |mut c| async move {
            c.list_workspaces(ListWorkspacesRequest {}).await
        }),
        call(&app, "GetIdentity", |mut c| async move {
            c.get_identity(GetIdentityRequest {}).await
        })
    );
    let rows = rows?.into_inner().workspaces;
    // Best effort: the list is the answer, the marker is an addition.
    let bound_person = match identity {
        Ok(r) => r.into_inner().person_node_id,
        Err(error) => {
            tracing::warn!(%error, "nodespace-sync: GetIdentity failed; no workspace is marked current");
            String::new()
        }
    };
    Ok(mark_current(rows, &bound_person))
}

/// Switches to another workspace the person already signed in to on this device: makes the
/// workspace's database the active one (ADR-053 single-active sync), which stops the outgoing
/// database's session and starts the new one. The state change arrives on `sync:status`.
///
/// An empty id is refused here: `ActivateDatabase` reads it as "deactivate", and a switch that
/// silently turned sync off would be the wrong answer to a workspace the person has not signed
/// in to on this device yet (the card offers "Sign in" for that case instead).
#[tauri::command]
pub async fn switch_workspace<R: Runtime>(
    app: AppHandle<R>,
    database_id: String,
) -> Result<(), String> {
    if database_id.trim().is_empty() {
        return Err(
            "This workspace has no database on this device yet. Sign in to it first.".to_string(),
        );
    }
    call(&app, "ActivateDatabase", |mut c| async move {
        c.activate_database(ActivateDatabaseRequest { database_id })
            .await
    })
    .await
    .map(|_| ())
}
