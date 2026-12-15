//! The "Not synced" relationship commands: thin wrappers over the daemon's
//! `ListRefusedRelationships`, `DismissRefusedRelationship` and `DismissAllRefusedRelationships`.
//!
//! A relationship the workspace refused, or that this device could not apply, is listed in the
//! Sync settings until the person dismisses it. The daemon keeps the dismissal in this device's
//! sync state; dismissing changes no node and no relationship and sends nothing. The plugin
//! decides nothing and only renames the fields for the frontend.

use serde::Serialize;
use tauri::{AppHandle, Runtime};

use crate::pb::{
    DismissAllRefusedRelationshipsRequest, DismissRefusedRelationshipRequest,
    ListRefusedRelationshipsRequest, RefusedRelationship as PbRefusedRelationship,
};
use crate::people::call;

/// One refused relationship as the Settings section shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RefusedRelationship {
    /// Names it for `dismiss_refused_relationship`.
    pub edge_id: String,
    pub rel_type: String,
    pub from_id: String,
    pub to_id: String,
    /// The first line of each end's text; empty when that node is not on this device.
    pub from_title: String,
    pub to_title: String,
    pub reason: String,
}

/// The reply: the listed relationships and how many there are in all.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RefusedRelationships {
    pub relationships: Vec<RefusedRelationship>,
    pub total: u32,
}

fn of(r: PbRefusedRelationship) -> RefusedRelationship {
    RefusedRelationship {
        edge_id: r.edge_id,
        rel_type: r.rel_type,
        from_id: r.from_id,
        to_id: r.to_id,
        from_title: r.from_title,
        to_title: r.to_title,
        reason: r.reason,
    }
}

/// The relationships of the active database that were not synced and not dismissed.
#[tauri::command]
pub async fn list_refused_relationships<R: Runtime>(
    app: AppHandle<R>,
) -> Result<RefusedRelationships, String> {
    let response = call(&app, "ListRefusedRelationships", |mut c| async move {
        c.list_refused_relationships(ListRefusedRelationshipsRequest {})
            .await
    })
    .await?
    .into_inner();
    Ok(RefusedRelationships {
        relationships: response.relationships.into_iter().map(of).collect(),
        total: response.total,
    })
}

/// Dismiss one refused relationship on this device. Returns whether it was listed.
#[tauri::command]
pub async fn dismiss_refused_relationship<R: Runtime>(
    app: AppHandle<R>,
    edge_id: String,
) -> Result<bool, String> {
    let response = call(&app, "DismissRefusedRelationship", |mut c| async move {
        c.dismiss_refused_relationship(DismissRefusedRelationshipRequest { edge_id })
            .await
    })
    .await?
    .into_inner();
    Ok(response.dismissed)
}

/// Dismiss every listed refused relationship on this device. Returns how many.
#[tauri::command]
pub async fn dismiss_all_refused_relationships<R: Runtime>(
    app: AppHandle<R>,
) -> Result<u32, String> {
    let response = call(&app, "DismissAllRefusedRelationships", |mut c| async move {
        c.dismiss_all_refused_relationships(DismissAllRefusedRelationshipsRequest {})
            .await
    })
    .await?
    .into_inner();
    Ok(response.dismissed)
}
