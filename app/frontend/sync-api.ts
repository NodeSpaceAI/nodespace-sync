// The Sync plugin as the frontend calls it: `plugin:nodespace-sync|<command>` and the
// `sync:status` event (app/plugin). The commands are documented in app/plugin/src/lib.rs. Nothing
// here runs at import time; every call is made from a component or a lifecycle hook.
import { invoke } from '@tauri-apps/api/core';
import { listen, type UnlistenFn } from '@tauri-apps/api/event';
import type { SyncStatus, Workspace } from './account';
import type { AddableRole, AddedPerson, Member, PersonEntry } from './people';
import type { UninstallReport } from './uninstall';
import type { ConflictEvent } from './workspace-state';

const PLUGIN = 'plugin:nodespace-sync';
/** The event the plugin's status subscription emits (`STATUS_EVENT` in the plugin). */
export const STATUS_EVENT = 'sync:status';
/** The event the plugin's conflict subscription emits (`CONFLICT_EVENT` in the plugin). */
export const CONFLICT_EVENT = 'sync:conflict';

/** A failed plugin command arrives as a string; anything else is stringified. */
export function failureText(error: unknown): string {
  return typeof error === 'string' ? error : error instanceof Error ? error.message : String(error);
}

export const currentStatus = () => invoke<SyncStatus | null>(`${PLUGIN}|current_status`);
/** Idempotent: starts the plugin's forwarder of daemon status changes as `sync:status` events. */
export const subscribeStatus = () => invoke<void>(`${PLUGIN}|subscribe_status`);
/** Starts the browser sign-in. Resolves with the attempt id once the daemon started it. */
export const signIn = () => invoke<string>(`${PLUGIN}|sign_in`);
/** Cancels the browser sign-in in progress (the daemon closes its listener); resolves with whether one was running. Safe with none. */
export const cancelSignIn = () => invoke<boolean>(`${PLUGIN}|cancel_sign_in`);
export const signOut = () => invoke<void>(`${PLUGIN}|sign_out`);
/** Unbinds the active database from its workspace, then signs out; the database stays. */
export const signOutAndUnbind = () => invoke<void>(`${PLUGIN}|sign_out_and_unbind`);
/** The person's workspaces from the daemon's discovery. */
export const listWorkspaces = () => invoke<Workspace[]>(`${PLUGIN}|list_workspaces`);
/** Makes the database of a workspace the person already signed in to on this device the active one. */
export const switchWorkspace = (databaseId: string) => invoke<void>(`${PLUGIN}|switch_workspace`, { databaseId });

// The People commands (ADR-096 section 5). A refused call rejects with the daemon's message
// alone: the database's own text, shown to the person as it is.
/** The people list (owner and tenant admins; the database refuses anyone else). */
export const listPeople = () => invoke<PersonEntry[]>(`${PLUGIN}|list_people`);
/** The roster with person ids; any active member may read it. */
export const listTenantMembers = () => invoke<Member[]>(`${PLUGIN}|list_tenant_members`);
export const addPerson = (email: string, role: AddableRole) => invoke<AddedPerson>(`${PLUGIN}|add_person`, { email, role });
export const removePerson = (email: string) => invoke<{ outcome: string; email: string }>(`${PLUGIN}|remove_person`, { email });
/** Owner only (the database is the gate). Keyed by the person node id from the roster. */
export const setPersonRole = (personId: string, role: AddableRole) => invoke<void>(`${PLUGIN}|set_person_role`, { personId, role });
/** The "Sync AI chats" setting (ADR-085 section 4) and how many chats turning it on uploads first. */
export const getChatSync = () => invoke<unknown>(`${PLUGIN}|get_chat_sync`);
/** Turns it on (with the number of chats the person was shown and confirmed) or off. A refusal rejects with the daemon's message. */
export const setChatSync = (enabled: boolean, confirmedUploadCount: number) =>
  invoke<unknown>(`${PLUGIN}|set_chat_sync`, { enabled, confirmedUploadCount });
/** The person's go-ahead for the first push of a freshly bound workspace. */
export const confirmFirstSync = () => invoke<void>(`${PLUGIN}|confirm_first_sync`);
/** Signs out, then removes NodeSpace Sync with the bundled script (asks for the administrator password). Call it only after the person confirmed. */
export const uninstallSync = () => invoke<UninstallReport>(`${PLUGIN}|uninstall_sync`);
/** Idempotent: starts the plugin's forwarder of the daemon's conflict notifications as `sync:conflict` events. */
export const subscribeConflicts = () => invoke<void>(`${PLUGIN}|subscribe_conflicts`);

/** The copies the local conflict journal holds, newest first (works signed out). */
export const listSavedCopies = () => invoke<unknown>(`${PLUGIN}|list_saved_copies`);

/** Calls `handler` with every conflict notification the daemon reports; resolves to the unsubscribe function. */
export function onConflict(handler: (conflict: ConflictEvent) => void): Promise<UnlistenFn> {
  return listen<ConflictEvent>(CONFLICT_EVENT, (event) => handler(event.payload));
}

/** Calls `handler` with every status the daemon reports; resolves to the unsubscribe function. */
export function onStatus(handler: (status: SyncStatus) => void): Promise<UnlistenFn> {
  return listen<SyncStatus>(STATUS_EVENT, (event) => handler(event.payload));
}
