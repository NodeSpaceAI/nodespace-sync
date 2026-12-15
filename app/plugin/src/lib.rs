//! The NodeSpace Sync Tauri plugin (ADR-082 section 4.3).
//!
//! Its commands are invoked from the frontend as `plugin:nodespace-sync|<command>` and need a
//! permission granted by a capability the app crate owns (`app/capabilities/sync-window.json`);
//! core's capabilities never name them. They wrap the Sync daemon's `CloudSyncService` calls on
//! core's shared gRPC channel; the plugin never dials the daemon socket itself.
//!
//! The commands today are the status read, the status subscription, sign-in (the browser flow of
//! ADR-096, started by the daemon), sign-out, and sign-out-and-unbind, plus the People commands
//! (`list_people`, `list_tenant_members`, `add_person`, `remove_person`, `set_person_role`, and the
//! saved-change commands `list_intents`, `cancel_intent`, `confirm_intent`, `discard_intent` and
//! `get_cached_people`; see `people.rs`), `list_workspaces` (the person's workspaces from discovery, with the one this
//! device is bound to marked; see `workspaces.rs`), `switch_workspace` (activates the database of another
//! workspace the person already signed in to here), `confirm_first_sync` (the person's go-ahead for the first push of a freshly bound
//! workspace) and `uninstall_sync` (signs out, then runs the bundled uninstall script as administrator; see
//! `uninstall.rs`), `get_chat_sync` and `set_chat_sync` (the "Sync AI chats" setting; see
//! `chat_sync.rs`) and `subscribe_conflicts` (forwards the daemon's conflict notifications as
//! `sync:conflict` events) and `list_saved_copies` (the texts the local conflict journal holds; see
//! `saved_copies.rs`) and `list_refused_relationships`, `dismiss_refused_relationship` and
//! `dismiss_all_refused_relationships` (the relationships that were not synced, which the person
//! may dismiss on this device; see `refused.rs`) and the collection admin commands (`list_members`, `set_member`,
//! `remove_member`, `open_collection_to_everyone`, `collection_admin_state`; see `collections.rs`). A
//! failed collection admin command rejects with `{ message, marker? }` (the other commands with a plain
//! string); `marker` is `access_refused` for a refusal of the caller's standing.
//!
//! Wiring, from the app crate: [`init`] is the plugin; [`connect`] runs once the daemon-ready
//! task fires and hands the plugin a source of the shared channel; [`channel_rebuilt`] runs
//! when core rebuilds that channel. The webview is up before `connect` (core runs the daemon-ready
//! task only after its daemon start attempt): until then every command that needs the daemon fails with
//! "the Sync daemon is not connected yet". The two subscriptions are kept and start at `connect`, and
//! the uninstall still runs, reporting that it could not sign out first.

mod chat_sync;
mod collections;
mod commands;
mod link;
mod people;
mod refused;
mod saved_copies;
mod uninstall;
mod workspaces;

pub mod pb {
    //! The daemon's `nodespace.sync.v1` messages and `CloudSyncService`, generated from the
    //! daemon's own proto file.
    tonic::include_proto!("nodespace.sync.v1");
}

pub use commands::{Conflict, SyncStatus, CONFLICT_EVENT, STATUS_EVENT};
pub use link::{channel_rebuilt, connect, ChannelFuture};

use tauri::plugin::{Builder, TauriPlugin};
use tauri::Runtime;

/// The plugin's name: the `plugin:<name>|` prefix of its commands and the prefix of its
/// permission identifiers.
pub const PLUGIN_NAME: &str = "nodespace-sync";

pub fn init<R: Runtime>() -> TauriPlugin<R> {
    Builder::new(PLUGIN_NAME)
        .invoke_handler(tauri::generate_handler![
            commands::current_status,
            commands::subscribe_status,
            commands::sign_in,
            commands::cancel_sign_in,
            commands::sign_out,
            commands::sign_out_and_unbind,
            people::list_people,
            people::list_tenant_members,
            people::add_person,
            people::remove_person,
            people::set_person_role,
            people::list_intents,
            people::cancel_intent,
            people::confirm_intent,
            people::discard_intent,
            people::get_cached_people,
            workspaces::list_workspaces,
            chat_sync::get_chat_sync,
            chat_sync::set_chat_sync,
            workspaces::switch_workspace,
            commands::confirm_first_sync,
            commands::confirm_bind,
            commands::subscribe_conflicts,
            uninstall::uninstall_sync,
            saved_copies::list_saved_copies,
            saved_copies::delete_saved_copy,
            saved_copies::clear_saved_copies,
            refused::list_refused_relationships,
            refused::dismiss_refused_relationship,
            refused::dismiss_all_refused_relationships,
            collections::list_members,
            collections::set_member,
            collections::remove_member,
            collections::open_collection_to_everyone,
            collections::collection_admin_state,
        ])
        .build()
}

#[cfg(test)]
mod chat_sync_tests;
#[cfg(test)]
mod collections_tests;
#[cfg(test)]
mod people_tests;
#[cfg(test)]
mod refused_tests;
#[cfg(test)]
mod saved_copies_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod uninstall_tests;
#[cfg(test)]
mod workspaces_tests;
