// The logic of the workspace-state screens, free of Svelte and Tauri so it is tested alone: the
// first-sync confirmation, the removed and suspended notices, and the conflict toast (ADR-096
// sections 5 and 7, ADR-068 section 6, the error-handling doc's message table). The account
// card's own states (sign-in, bind failures, "Sign in again") stay in account.ts. Nothing here
// asks for an email address or a password, and nothing names an identity provider.
import type { SyncStatus } from './account';

// ─── The texts ───────────────────────────────────────────────────────────────────────────

/** What the person sees once removed (ADR-096 section 7); the daemon reports the same text. */
export const REMOVED_MESSAGE = 'You have been removed from this workspace.';
/** What the person sees while the workspace is suspended (ADR-096 section 7); the daemon reports the same text. */
export const SUSPENDED_MESSAGE = 'Sync is suspended. Please contact your admin or owner.';
export const REMOVED_NOTE = 'Sync for this workspace has stopped, and the data that came from the workspace is removed from this computer; your local-only content stays. Sign out and unbind to disconnect this database from the workspace; a person who is added again can sign in and rebind. Notes you wrote that had not been synced yet are saved on this device.';
export const SUSPENDED_NOTE = 'Your local database keeps working. Sync checks again every few minutes and resumes by itself when the workspace is active.';

/** The conflict toast's texts: the error-handling doc's rows for an OCC conflict and an RLS rejection. */
export const CONFLICT_TEXT = 'A conflict was detected. The later edit of this node was kept and the other was replaced.';
export const CONFLICT_TEXT_MANY = (count: number) => `${count} conflicts were detected. The later edit of each node was kept and the other was replaced.`;
export const DELETED_TEXT = 'A node you edited was deleted by someone else. The deletion was kept.';
export const DELETED_TEXT_MANY = (count: number) => `${count} nodes you edited were deleted by someone else. The deletions were kept.`;
export const PUSHED_LOST_TEXT = 'A note you edited was deleted on another device. Your edit is kept in Saved copies (Settings, Sync).';
export const PUSHED_LOST_TEXT_MANY = (count: number) => `${count} notes you edited were deleted on another device. Your edits are kept in Saved copies (Settings, Sync).`;
export const REFUSED_TEXT = "You don't have permission to edit this node. The workspace's version replaced it.";
export const UNSYNCED_TEXT = 'A note you wrote was not yet synced when you were removed from the workspace. It is saved on this device.';
export const UNSYNCED_TEXT_MANY = (count: number) => `${count} notes you wrote were not yet synced when you were removed from the workspace. They are saved on this device.`;
export const REFUSED_TEXT_MANY = (count: number) => `You don't have permission to edit ${count} nodes. The workspace's versions replaced them.`;

// ─── The first-sync confirmation ─────────────────────────────────────────────────────────

export const FIRST_SYNC_TITLE = 'Share this database with your team?';
/** Says what Not now does, because the daemon keeps the database bound and asks again at the next start. */
export const FIRST_SYNC_NOT_NOW_NOTE = 'If you choose Not now, none of your content is shared. The database stays connected to the workspace and you are asked again the next time Sync starts.';

/** What the confirmation shows: from the daemon's status, never from a hard-coded number. */
export type FirstSyncPrompt = { workspaceName: string; nodeCount: number | null; ownerDetails: OwnerDetails | null };

/** The owner's name and email, as the form holds and the daemon receives them. */
export type OwnerDetails = { first_name: string; last_name: string; email: string };

/** Said under the form: why the details are asked for and what confirming does with them. */
export const OWNER_ATTRIBUTION_NOTE =
  'The work already in this database has no author. When you confirm, all of it is recorded as written by you, so your team sees it as yours. Cancelling changes nothing.';

/** Why the details cannot be sent yet, or `null` when they can. All three are required and the email must look like an address. */
export function ownerDetailsError(details: OwnerDetails): string | null {
  if (!details.first_name.trim()) return 'Enter your first name to continue.';
  if (!details.last_name.trim()) return 'Enter your last name to continue.';
  const email = details.email.trim();
  if (!email) return 'Enter your email to continue.';
  if (!(email.includes('@') && email.includes('.'))) return 'Enter a valid email address.';
  return null;
}

/** The prompt of a status that awaits the confirmation, or `null` for any other status. */
export function firstSyncPromptOf(status: SyncStatus | null): FirstSyncPrompt | null {
  if (!status || status.state_name !== 'AWAITING_FIRST_SYNC_CONFIRMATION') return null;
  const first = status.first_sync;
  const owner = first?.owner_details;
  return {
    workspaceName: first?.workspace_name ?? '',
    nodeCount: first && Number.isFinite(first.node_count) ? first.node_count : null,
    ownerDetails: owner ? { first_name: owner.first_name ?? '', last_name: owner.last_name ?? '', email: owner.email ?? '' } : null
  };
}

/** "1 node", "2,431 nodes". */
export function nodeCountText(count: number): string {
  return `${count.toLocaleString('en-US')} ${count === 1 ? 'node' : 'nodes'}`;
}

/** The sentence under the title: the workspace name and the number of nodes about to be shared. */
export function firstSyncDescription(prompt: FirstSyncPrompt): string {
  const where = prompt.workspaceName ? `the workspace "${prompt.workspaceName}"` : 'this workspace';
  // The daemon's count is the person's own content: core's built-in items stay on the device.
  const what = prompt.nodeCount === null ? 'your own content' : `${nodeCountText(prompt.nodeCount)} of your own content`;
  return `You are about to share ${what} from this computer with the team in ${where}. None of your content is shared until you confirm.`;
}

/** The window event the account card dispatches to bring the confirmation back after Not now. */
export const REVIEW_FIRST_SYNC_EVENT = 'nodespace-sync:review-first-sync';

export type FirstSyncState = {
  prompt: FirstSyncPrompt | null;
  /** What the person has typed in the owner form; set from the prompt's prefill the first time it arrives. */
  details: OwnerDetails;
  /** The person chose Not now (or closed the dialog) for this wait. */
  dismissed: boolean;
  confirming: boolean;
  /** The confirmation went through; the dialog stays closed until the daemon leaves the wait. */
  confirmed: boolean;
  error: string | null;
};

const noDetails: OwnerDetails = { first_name: '', last_name: '', email: '' };
export const initialFirstSync: FirstSyncState = { prompt: null, details: noDetails, dismissed: false, confirming: false, confirmed: false, error: null };

/** A status event. Leaving the wait resets everything, so the next bind asks afresh. */
export function firstSyncOnStatus(state: FirstSyncState, status: SyncStatus | null): FirstSyncState {
  const prompt = firstSyncPromptOf(status);
  if (!prompt) return initialFirstSync;
  // The prefill is taken once per wait: a repeated status must not overwrite what the person typed.
  const details = state.prompt ? state.details : (prompt.ownerDetails ?? noDetails);
  return { ...state, prompt, details };
}

/** The person edited a field of the owner form. */
export function firstSyncOnDetails(state: FirstSyncState, patch: Partial<OwnerDetails>): FirstSyncState {
  return state.confirming ? state : { ...state, details: { ...state.details, ...patch }, error: null };
}

/** The details to send with the confirmation, or `undefined` when the prompt did not ask for any. */
export function firstSyncDetailsToSend(state: FirstSyncState): OwnerDetails | undefined {
  if (!state.prompt?.ownerDetails) return undefined;
  const { first_name, last_name, email } = state.details;
  return { first_name: first_name.trim(), last_name: last_name.trim(), email: email.trim() };
}

/** Confirm is allowed unless the prompt asked for the owner's details and they are not complete. */
export function firstSyncCanConfirm(state: FirstSyncState): boolean {
  return !state.prompt?.ownerDetails || ownerDetailsError(state.details) === null;
}

/** Not now, Escape or the close button. Ignored while the confirmation is being sent. */
export function firstSyncOnDismiss(state: FirstSyncState): FirstSyncState {
  return state.confirming ? state : { ...state, dismissed: true, error: null };
}

/** The card's "Review" button: the dialog opens again for the same wait. */
export function firstSyncOnReview(state: FirstSyncState): FirstSyncState {
  return state.prompt && !state.confirmed ? { ...state, dismissed: false, error: null } : state;
}

export function firstSyncOnConfirmStarted(state: FirstSyncState): FirstSyncState {
  return { ...state, confirming: true, error: null };
}

export function firstSyncOnConfirmEnded(state: FirstSyncState, error: string | null): FirstSyncState {
  // The daemon may have left the wait before the call returned; that reset must stand.
  if (state.prompt === null) return state;
  return { ...state, confirming: false, confirmed: error === null, error };
}

export function firstSyncDialogOpen(state: FirstSyncState): boolean {
  return state.prompt !== null && !state.dismissed && !state.confirmed;
}

// ─── The bind choice (ADR-106) ───────────────────────────────────────────────────────────

/** What the choice shows: from the daemon's status. */
export type BindChoicePrompt = { workspaceName: string; ownerFirstBind: boolean; currentDatabaseName: string };

/** The answers the daemon accepts (the plugin's `confirm_bind`). */
export type BindChoice = 'use_current' | 'start_fresh';

/** The prompt of a status that awaits the choice, or `null` for any other status. */
export function bindChoicePromptOf(status: SyncStatus | null): BindChoicePrompt | null {
  if (!status || status.state_name !== 'AWAITING_BIND_CHOICE') return null;
  const choice = status.bind_choice;
  return { workspaceName: choice?.workspace_name ?? '', ownerFirstBind: choice?.owner_first_bind ?? false, currentDatabaseName: choice?.current_database_name ?? '' };
}

const workspaceLabel = (prompt: BindChoicePrompt) => (prompt.workspaceName ? `the workspace "${prompt.workspaceName}"` : 'this workspace');
/** The dialog's title. */
export function bindChoiceTitle(prompt: BindChoicePrompt): string {
  return prompt.ownerFirstBind ? 'Which database starts this workspace?' : 'Create a new database for this workspace?';
}

/** The sentence under the title. Names the workspace and says the current database is kept. */
export function bindChoiceDescription(prompt: BindChoicePrompt): string {
  if (prompt.ownerFirstBind) {
    return `You can start ${workspaceLabel(prompt)} from the database on this computer, or from a new empty one. Nothing is shared until you confirm.`;
  }
  return `Joining ${workspaceLabel(prompt)} creates a new, empty database on this computer that fills from the workspace.`;
}

/** What happens to the current database when a new one is created. */
export function bindChoiceKeptNote(prompt: BindChoicePrompt): string {
  const which = prompt.currentDatabaseName ? `the database "${prompt.currentDatabaseName}"` : 'your current database';
  const listed = 'It stays in the Databases list, named after it with "(local copy)" (a number is added if that name is taken)';
  const tail = `${listed}. It is not connected to the workspace, nothing in it is shared, merged or deleted, and you can switch to it from the Databases list at any time.`;
  if (prompt.ownerFirstBind) return `If you create a new database, ${which} is kept as it is. ${tail}`;
  return `${which.charAt(0).toUpperCase()}${which.slice(1)} is kept as it is. ${tail}`;
}

/** The window event the account card dispatches to bring the choice back after Not now. */
export const REVIEW_BIND_CHOICE_EVENT = 'nodespace-sync:review-bind-choice';

export type BindChoiceState = {
  prompt: BindChoicePrompt | null;
  dismissed: boolean;
  confirming: boolean;
  /** The answer went through; the dialog stays closed until the daemon leaves the wait. */
  confirmed: boolean;
  error: string | null;
};

export const initialBindChoice: BindChoiceState = { prompt: null, dismissed: false, confirming: false, confirmed: false, error: null };

/** A status event. Leaving the wait resets everything, so the next bind asks afresh. */
export function bindChoiceOnStatus(state: BindChoiceState, status: SyncStatus | null): BindChoiceState {
  const prompt = bindChoicePromptOf(status);
  return prompt ? { ...state, prompt } : initialBindChoice;
}

/** Not now, Escape or the close button. Ignored while the answer is being sent. */
export function bindChoiceOnDismiss(state: BindChoiceState): BindChoiceState {
  return state.confirming ? state : { ...state, dismissed: true, error: null };
}

export function bindChoiceOnReview(state: BindChoiceState): BindChoiceState {
  return state.prompt && !state.confirmed ? { ...state, dismissed: false, error: null } : state;
}

export function bindChoiceOnConfirmStarted(state: BindChoiceState): BindChoiceState {
  return { ...state, confirming: true, error: null };
}

export function bindChoiceOnConfirmEnded(state: BindChoiceState, error: string | null): BindChoiceState {
  if (state.prompt === null) return state;
  return { ...state, confirming: false, confirmed: error === null, error };
}

export function bindChoiceDialogOpen(state: BindChoiceState): boolean {
  return state.prompt !== null && !state.dismissed && !state.confirmed;
}

// ─── Removed and suspended ───────────────────────────────────────────────────────────────

export type Notice = {
  kind: 'removed' | 'suspended';
  /** The daemon's text for the state (the docs' wording when it sent none). */
  message: string;
  note: string;
};

/** The notice a status calls for. Driven by the daemon's stream only: nothing polls. */
export function noticeOf(status: SyncStatus | null): Notice | null {
  if (!status) return null;
  // The typed reason, never the daemon's wording, says which stop it is.
  switch (status.reason_name) {
    case 'REMOVED':
      return { kind: 'removed', message: status.detail || REMOVED_MESSAGE, note: REMOVED_NOTE };
    case 'SUSPENDED':
      return { kind: 'suspended', message: status.detail || SUSPENDED_MESSAGE, note: SUSPENDED_NOTE };
    default:
      return null;
  }
}

// ─── The conflict toast ──────────────────────────────────────────────────────────────────

/** What the plugin's `sync:conflict` event carries (app/plugin commands.rs `Conflict`). */
export type ConflictEvent = {
  node_id: string;
  /** `OCC`, `DELETE_WINS`, `RLS`, `UNSYNCED_AT_REMOVAL`, `PUSHED_EDIT_LOST`, or `UNSPECIFIED`. */
  cause: string;
  detected_at: string;
};

/** Events closer together than this (to the latest one) are one burst and one toast. */
export const BURST_GAP_MS = 10_000;
/** A toast hides itself this long after the latest event of its burst. */
export const TOAST_VISIBLE_MS = 8_000;

export type ConflictToaster = {
  /** When the latest event of the burst arrived; `null` before any. */
  lastAt: number | null;
  /** The toast is on screen. A dismissed toast stays dismissed for the rest of its burst. */
  visible: boolean;
  /** The person closed the toast: the rest of the burst adds no new one (expiry does not set this). */
  dismissed: boolean;
  /** `node|cause|time` keys of the events counted in this burst: a repeated event is not counted twice. */
  keys: string[];
  /** Distinct nodes per kind of conflict. */
  superseded: string[];
  deleted: string[];
  /** Notes another device deleted after this device pushed an edit; the edit is kept in Saved copies. */
  pushedLost: string[];
  refused: string[];
  /** Notes the person wrote that were not yet synced when they were removed; saved in the local journal. */
  unsynced: string[];
};

export const initialToaster: ConflictToaster = { lastAt: null, visible: false, dismissed: false, keys: [], superseded: [], deleted: [], pushedLost: [], refused: [], unsynced: [] };

const addUnique = (list: string[], value: string) => (list.includes(value) ? list : [...list, value]);

/** A conflict event at time `now` (ms). */
export function onConflictEvent(state: ConflictToaster, event: ConflictEvent, now: number): ConflictToaster {
  const burst = state.lastAt !== null && now - state.lastAt <= BURST_GAP_MS;
  const base = burst ? state : { ...initialToaster, visible: true };
  const key = `${event.node_id}|${event.cause}|${event.detected_at}`;
  if (burst && base.keys.includes(key)) return state;
  // A toast that expired inside its burst comes back with the next event; a dismissed one does not.
  const next = { ...base, visible: !base.dismissed, lastAt: now, keys: [...base.keys, key] };
  switch (event.cause) {
    case 'PUSHED_EDIT_LOST':
      return { ...next, pushedLost: addUnique(next.pushedLost, event.node_id) };
    case 'DELETE_WINS':
      return { ...next, deleted: addUnique(next.deleted, event.node_id) };
    case 'RLS':
      return { ...next, refused: addUnique(next.refused, event.node_id) };
    case 'UNSYNCED_AT_REMOVAL':
      return { ...next, unsynced: addUnique(next.unsynced, event.node_id) };
    default:
      return { ...next, superseded: addUnique(next.superseded, event.node_id) };
  }
}

/** The person closed the toast: the rest of this burst adds no new one. */
export function dismissToast(state: ConflictToaster): ConflictToaster {
  return { ...state, visible: false, dismissed: true };
}

/** Hides the toast once its burst has been quiet for `TOAST_VISIBLE_MS`. */
export function expireToast(state: ConflictToaster, now: number): ConflictToaster {
  return state.visible && state.lastAt !== null && now - state.lastAt >= TOAST_VISIBLE_MS ? { ...state, visible: false } : state;
}

/** The lines of the toast, one per kind of conflict in the burst. */
export function toastLines(state: ConflictToaster): string[] {
  const lines: string[] = [];
  if (state.superseded.length) lines.push(state.superseded.length === 1 ? CONFLICT_TEXT : CONFLICT_TEXT_MANY(state.superseded.length));
  if (state.deleted.length) lines.push(state.deleted.length === 1 ? DELETED_TEXT : DELETED_TEXT_MANY(state.deleted.length));
  if (state.pushedLost.length) lines.push(state.pushedLost.length === 1 ? PUSHED_LOST_TEXT : PUSHED_LOST_TEXT_MANY(state.pushedLost.length));
  if (state.refused.length) lines.push(state.refused.length === 1 ? REFUSED_TEXT : REFUSED_TEXT_MANY(state.refused.length));
  if (state.unsynced.length) lines.push(state.unsynced.length === 1 ? UNSYNCED_TEXT : UNSYNCED_TEXT_MANY(state.unsynced.length));
  return lines;
}
