//! The "Sync AI chats" commands (ADR-085 section 4): thin wrappers over the daemon's
//! `GetChatSync` and `SetChatSync` calls.
//!
//! The plugin decides nothing. The daemon keeps the setting in the person's own row in the
//! workspace, requires the number of chats to upload to be confirmed before it turns on, and
//! refuses when it cannot write the row; a refusal reaches the frontend as the daemon's
//! message, unchanged.

use serde::Serialize;
use tauri::{AppHandle, Runtime};

use crate::pb::chat_sync_info::Value;
use crate::pb::{ChatSyncInfo, GetChatSyncRequest, SetChatSyncRequest};
use crate::people::call;

/// The setting as the Sync settings section shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChatSync {
    /// `unread` (not read from the workspace yet: chats stay on the device), `off` or `on`.
    pub value: String,
    /// Chats created on this device and not yet in the workspace: what turning on uploads first.
    pub upload_count: u64,
    /// Whether the person's private collection in the workspace is ready.
    pub private_collection_ready: bool,
    pub workspace_name: String,
}

fn of(info: ChatSyncInfo) -> ChatSync {
    let value = match Value::try_from(info.value) {
        Ok(Value::On) => "on",
        Ok(Value::Off) => "off",
        // An unknown value is not "on": chats stay on the device.
        Ok(Value::Unread) | Err(_) => "unread",
    };
    ChatSync {
        value: value.to_string(),
        upload_count: info.upload_count,
        private_collection_ready: info.private_collection_ready,
        workspace_name: info.workspace_name,
    }
}

/// The setting and how many chats turning it on would upload first.
#[tauri::command]
pub async fn get_chat_sync<R: Runtime>(app: AppHandle<R>) -> Result<ChatSync, String> {
    let response = call(&app, "GetChatSync", |mut c| async move {
        c.get_chat_sync(GetChatSyncRequest {}).await
    })
    .await?;
    Ok(of(response.into_inner()))
}

/// Turns the setting on or off. Turning on passes the number of chats the person was shown;
/// the daemon refuses unless it is the current number.
#[tauri::command]
pub async fn set_chat_sync<R: Runtime>(
    app: AppHandle<R>,
    enabled: bool,
    confirmed_upload_count: u64,
) -> Result<ChatSync, String> {
    let response = call(&app, "SetChatSync", |mut c| async move {
        c.set_chat_sync(SetChatSyncRequest {
            enabled,
            confirmed_upload_count,
        })
        .await
    })
    .await?;
    Ok(of(response.into_inner()))
}
