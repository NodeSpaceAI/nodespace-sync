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

use crate::pb::{GetIdentityRequest, ListWorkspacesRequest};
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
