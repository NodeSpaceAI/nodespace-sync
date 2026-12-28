// The Sync plugin as the frontend calls it: `plugin:nodespace-sync|<command>` and the
// `sync:status` event (app/plugin). The commands are documented in app/plugin/src/lib.rs. Nothing
// here runs at import time; every call is made from a component or a lifecycle hook.
import { invoke } from '@tauri-apps/api/core';
import { listen, type UnlistenFn } from '@tauri-apps/api/event';
import type { SyncStatus, Workspace } from './account';
import { failureParts, type CollectionAdminState, type CollectionPermission, type CollectionRoster } from './collection-admin';
import type { AddableRole, AddedPerson, CachedPeople, Member, PersonEntry, RemovedPerson, RoleChanged } from './people';
import type { IntentEntry } from './people-queue';
import type { UninstallReport } from './uninstall';
import type { ConflictEvent } from './workspace-state';

const PLUGIN = 'plugin:nodespace-sync';
/** The event the plugin's status subscription emits (`STATUS_EVENT` in the plugin). */
export const STATUS_EVENT = 'sync:status';
/** The event the plugin's conflict subscription emits (`CONFLICT_EVENT` in the plugin). */
export const CONFLICT_EVENT = 'sync:conflict';

/** A failed plugin command arrives as a string (the collection admin commands as `{ message, marker? }`); anything else is stringified. */
export function failureText(error: unknown): string {
  return failureParts(error).text;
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
export const removePerson = (email: string) => invoke<RemovedPerson>(`${PLUGIN}|remove_person`, { email });
/** Owner only (the database is the gate). Keyed by the person node id from the roster. */
export const setPersonRole = (personId: string, role: AddableRole) => invoke<RoleChanged>(`${PLUGIN}|set_person_role`, { personId, role });
// The changes saved on this device (offline, or not answered yet). A saved change is a request, never a grant.
/** The saved changes: open ones, and finished ones whose result has not been seen. */
export const listIntents = () => invoke<IntentEntry[]>(`${PLUGIN}|list_intents`);
/** Withdraws a change that has not been sent. */
export const cancelIntent = (intentId: string) => invoke<IntentEntry>(`${PLUGIN}|cancel_intent`, { intentId });
/** "Send anyway" for a change held for confirmation. */
export const confirmIntent = (intentId: string) => invoke<IntentEntry>(`${PLUGIN}|confirm_intent`, { intentId });
/** Drops a held change, or marks a finished one as seen. */
export const discardIntent = (intentId: string) => invoke<IntentEntry>(`${PLUGIN}|discard_intent`, { intentId });
/** The last good people list and roster with the time each was read. */
export const getCachedPeople = () => invoke<CachedPeople>(`${PLUGIN}|get_cached_people`);
// The collection admin commands. The database decides who may do what; a refused call
// rejects with `{ message, marker?, hint? }`: its own text, `marker: 'access_refused'` for a refusal of the
// caller's standing, and the database's stable `hint` for the refusal when it sent one. One the daemon does not know
// rejects with an "update" message.
/** A collection's members and their tiers, and whether the caller may add a first member or grant admin (`null` when unknown). */
export const listMembers = (collectionId: string) => invoke<CollectionRoster>(`${PLUGIN}|list_members`, { collectionId });
/** Gives a person a tier on a collection; on an open collection the first member restricts it. */
export const setMember = (collectionId: string, personId: string, permission: CollectionPermission) =>
  invoke<void>(`${PLUGIN}|set_member`, { collectionId, personId, permission });
/** Removes a person from a collection (the database refuses removing the last admin). */
export const removeMember = (collectionId: string, personId: string) => invoke<void>(`${PLUGIN}|remove_member`, { collectionId, personId });
/** Removes every member grant of a collection at once. Never a private collection. Ask the person to confirm first. */
export const openCollectionToEveryone = (collectionId: string) => invoke<void>(`${PLUGIN}|open_collection_to_everyone`, { collectionId });
/** What the caller may do on a collection, so the controls offered are the ones that will work. */
export const collectionAdminState = (collectionId: string) => invoke<CollectionAdminState>(`${PLUGIN}|collection_admin_state`, { collectionId });
/** The "Sync AI chats" setting (ADR-085 section 4) and how many chats turning it on uploads first. */
export const getChatSync = () => invoke<unknown>(`${PLUGIN}|get_chat_sync`);
/** Turns it on (with the number of chats the person was shown and confirmed) or off. A refusal rejects with the daemon's message. */
export const setChatSync = (enabled: boolean, confirmedUploadCount: number) =>
  invoke<unknown>(`${PLUGIN}|set_chat_sync`, { enabled, confirmedUploadCount });
/**
 * The person's go-ahead for the first push of a freshly bound workspace. When the prompt asked for the owner's
 * details the call carries them (the daemon refuses without them); otherwise it carries none.
 */
export const confirmFirstSync = (ownerDetails?: { first_name: string; last_name: string; email: string }) =>
  ownerDetails ? invoke<void>(`${PLUGIN}|confirm_first_sync`, { ownerDetails }) : invoke<void>(`${PLUGIN}|confirm_first_sync`);
/** The person's answer to the bind choice (ADR-106). Declining is `cancelSignIn`. A refusal rejects with the daemon's message. */
export const confirmBind = (choice: 'use_current' | 'start_fresh') => invoke<void>(`${PLUGIN}|confirm_bind`, { choice });
/** Signs out, then removes NodeSpace Sync with the bundled script (asks for the administrator password). Call it only after the person confirmed. */
export const uninstallSync = () => invoke<UninstallReport>(`${PLUGIN}|uninstall_sync`);
/** Idempotent: starts the plugin's forwarder of the daemon's conflict notifications as `sync:conflict` events. */
export const subscribeConflicts = () => invoke<void>(`${PLUGIN}|subscribe_conflicts`);

/** The copies the local conflict journal holds, newest first (works signed out). */
export const listSavedCopies = () => invoke<unknown>(`${PLUGIN}|list_saved_copies`);
export const deleteSavedCopy = (entryId: string) => invoke<number>(`${PLUGIN}|delete_saved_copy`, { entryId });
export const clearSavedCopies = () => invoke<number>(`${PLUGIN}|clear_saved_copies`);

/** The relationships of the active database that were not synced and that the person has not dismissed. */
export const listRefusedRelationships = () => invoke<unknown>(`${PLUGIN}|list_refused_relationships`);
/** Dismisses one on this device (no item or relationship changes); resolves with whether it was listed. */
export const dismissRefusedRelationship = (edgeId: string) => invoke<boolean>(`${PLUGIN}|dismiss_refused_relationship`, { edgeId });
/** "Dismiss all": every listed one at once; resolves with how many. */
export const dismissAllRefusedRelationships = () => invoke<number>(`${PLUGIN}|dismiss_all_refused_relationships`);

/** Calls `handler` with every conflict notification the daemon reports; resolves to the unsubscribe function. */
export function onConflict(handler: (conflict: ConflictEvent) => void): Promise<UnlistenFn> {
  return listen<ConflictEvent>(CONFLICT_EVENT, (event) => handler(event.payload));
}

/** Calls `handler` with every status the daemon reports; resolves to the unsubscribe function. */
export function onStatus(handler: (status: SyncStatus) => void): Promise<UnlistenFn> {
  return listen<SyncStatus>(STATUS_EVENT, (event) => handler(event.payload));
}
