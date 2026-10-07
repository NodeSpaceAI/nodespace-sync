//! The NodeSpace Sync Tauri plugin. Its commands are invoked from the frontend
//! as `plugin:nodespace-sync|<command>` and need a permission granted by a
//! capability the app crate owns (`app/capabilities/sync-window.json`).

use tauri::plugin::{Builder, TauriPlugin};
use tauri::Runtime;

/// The plugin's name: the `plugin:<name>|` prefix of its commands and the prefix
/// of its permission identifiers.
pub const PLUGIN_NAME: &str = "nodespace-sync";

/// A trivial command: proves the plugin, its permission and its capability are wired.
#[tauri::command]
fn ping() -> String {
    "pong from the NodeSpace Sync plugin".to_string()
}

pub fn init<R: Runtime>() -> TauriPlugin<R> {
    Builder::new(PLUGIN_NAME)
        .invoke_handler(tauri::generate_handler![ping])
        .build()
}
