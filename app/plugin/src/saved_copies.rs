//! The "Saved copies" command: a thin wrapper over the daemon's `ListSavedCopies` call.
//!
//! The daemon's local conflict journal keeps the text of an edit a later one replaced and
//! of a note that had not been synced when the person was removed from a workspace. The
//! daemon reads that file itself and answers with or without a session, so this command
//! works signed out too; the plugin decides nothing and only renames the fields for the
//! frontend.

use serde::Serialize;
use tauri::{AppHandle, Runtime};

use crate::pb::{
    ClearSavedCopiesRequest, DeleteSavedCopyRequest, ListSavedCopiesRequest,
    SavedCopy as PbSavedCopy,
};
use crate::people::call;

/// The most records the Settings list asks for.
const LIMIT: u32 = 100;

/// One saved copy as the Settings section shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SavedCopy {
    /// Names the copy for `delete_saved_copy`.
    pub entry_id: String,
    /// `superseded_edit` or `unsynced_note_at_removal`.
    pub kind: String,
    /// RFC 3339 time the copy was saved.
    pub when: String,
    pub node_id: String,
    /// First line of the text; empty when there is none.
    pub title: String,
    pub text: String,
    /// The text was cut for this reply; the journal file holds all of it.
    pub text_truncated: bool,
    /// `occ`, `delete_wins`, `rls`, `unsynced_at_removal` or `pushed_edit_lost`.
    pub cause: String,
    /// `never_synced` or `edited_since_last_sync` for an unsynced note; otherwise empty.
    pub reason: String,
    pub workspace: String,
}

/// The reply: the newest copies, newest first, and how many the journal holds in all.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SavedCopies {
    pub copies: Vec<SavedCopy>,
    pub total: u32,
}

fn of(c: PbSavedCopy) -> SavedCopy {
    SavedCopy {
        entry_id: c.entry_id,
        kind: c.kind,
        when: c.when,
        node_id: c.node_id,
        title: c.title,
        text: c.text,
        text_truncated: c.text_truncated,
        cause: c.cause,
        reason: c.reason,
        workspace: c.workspace,
    }
}

/// The copies the local conflict journal holds, newest first. Works signed out.
#[tauri::command]
pub async fn list_saved_copies<R: Runtime>(app: AppHandle<R>) -> Result<SavedCopies, String> {
    let response = call(&app, "ListSavedCopies", |mut c| async move {
        c.list_saved_copies(ListSavedCopiesRequest { limit: LIMIT })
            .await
    })
    .await?
    .into_inner();
    Ok(SavedCopies {
        copies: response.copies.into_iter().map(of).collect(),
        total: response.total,
    })
}

/// Remove one saved copy from the local conflict journal. Works signed out. Returns how
/// many records the daemon removed (0: it was already gone).
#[tauri::command]
pub async fn delete_saved_copy<R: Runtime>(
    app: AppHandle<R>,
    entry_id: String,
) -> Result<u32, String> {
    let response = call(&app, "DeleteSavedCopy", |mut c| async move {
        c.delete_saved_copy(DeleteSavedCopyRequest { entry_id })
            .await
    })
    .await?
    .into_inner();
    Ok(response.removed)
}

/// Remove every saved copy from the local conflict journal. Works signed out. Returns how
/// many records the daemon removed.
#[tauri::command]
pub async fn clear_saved_copies<R: Runtime>(app: AppHandle<R>) -> Result<u32, String> {
    let response = call(&app, "ClearSavedCopies", |mut c| async move {
        c.clear_saved_copies(ClearSavedCopiesRequest {}).await
    })
    .await?
    .into_inner();
    Ok(response.removed)
}
