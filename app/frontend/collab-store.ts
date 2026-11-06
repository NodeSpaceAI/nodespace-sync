// The shared state of the collaboration interface (sync#535): what the database said each collection
// allows the caller (read by the tree-row lock button and its `when()`), and which collection's
// roster is open (read by the roster dialog). Reactive through `svelte/reactivity`, so a host
// `when()` that reads it re-runs when an answer arrives. Nothing here runs at import time.
import { SvelteMap } from 'svelte/reactivity';
import { controlsOf, type CollectionAdminState, type CollectionRoster, type DirectoryEntry } from './collection-admin';
import { collectionAdminState, failureText } from './sync-api';

/** `at` is when the database last answered (or failed to), for the revalidation below. */
export type StateEntry =
  | { phase: 'loading' }
  | { phase: 'ready'; state: CollectionAdminState; at: number }
  | { phase: 'failed'; message: string; at: number };

/** How long an answer is trusted before it is asked again, and how soon a failed question is retried. */
export const READY_TTL_MS = 120_000;
export const FAILED_TTL_MS = 30_000;

const entries = new SvelteMap<string, StateEntry>();
/** Whether the session is down: the collection screens then show what was last known and change nothing. */
const connection = new SvelteMap<'offline', true>();
/** The roster and workspace directory each collection's dialog last read, kept to show while offline. */
export type RememberedRoster = { roster: CollectionRoster; directory: DirectoryEntry[]; directoryFailure: string };
const rosters = new Map<string, RememberedRoster>();
const open = new SvelteMap<'collection', string>();
/** Bumped when the cache is dropped, so an answer to an older question is not stored. */
let epoch = 0;
/** The newest question per collection: when two overlap, only the later one's answer is stored. */
const newest = new Map<string, number>();
let questions = 0;

export const entryOf = (collectionId: string): StateEntry | undefined => entries.get(collectionId);

/** Whether the session is down. While it is, the collection screens are read-only and say so. */
export const isOffline = (): boolean => connection.has('offline');

export const rememberRoster = (collectionId: string, remembered: RememberedRoster): void => void rosters.set(collectionId, remembered);
export const rememberedRoster = (collectionId: string): RememberedRoster | undefined => rosters.get(collectionId);

/**
 * Whether the lock button may show on a tree row. Unknown and loading say yes, so the button's
 * component is mounted and asks; a failed or refused answer, or one that offers nothing, says no.
 */
export function lockMayShow(collectionId: string): boolean {
  const entry = entries.get(collectionId);
  if (!entry || entry.phase === 'loading') return true;
  return entry.phase === 'ready' && controlsOf(entry.state).lock;
}

/** Collections with a question in flight in the current epoch, however it was started: a waiting first question is not sent on top of it (a question of a dropped epoch does not count). */
const asking = new Map<string, number>();

async function ask(collectionId: string): Promise<CollectionAdminState | null> {
  const mine = epoch;
  const question = ++questions;
  newest.set(collectionId, question);
  const key = `${mine}|${collectionId}`;
  asking.set(key, (asking.get(key) ?? 0) + 1);
  const current = () => mine === epoch && newest.get(collectionId) === question;
  try {
    const state = await collectionAdminState(collectionId);
    if (current()) entries.set(collectionId, { phase: 'ready', state, at: Date.now() });
    return state;
  } catch (error) {
    if (current()) {
      const before = entries.get(collectionId);
      // A refresh that fails keeps the last answer (a hiccup must not take the lock away); it is asked again later.
      entries.set(
        collectionId,
        before?.phase === 'ready' ? { ...before, at: Date.now() } : { phase: 'failed', message: failureText(error), at: Date.now() }
      );
    }
    return null;
  } finally {
    const left = (asking.get(key) ?? 1) - 1;
    if (left > 0) asking.set(key, left);
    else asking.delete(key);
  }
}

/**
 * How many first questions are in flight at once. A tree that mounts with many collection rows would otherwise send one
 * `collection_admin_state` call per row in the same moment; the rest wait their turn (a row shows no lock until its answer).
 */
export const MAX_PARALLEL_QUESTIONS = 4;
const waiting: { id: string; epoch: number }[] = [];
let running = 0;

function pump(): void {
  while (running < MAX_PARALLEL_QUESTIONS && waiting.length > 0) {
    const next = waiting.shift()!;
    // Dropped meanwhile (the session changed), or taken up by a refresh that did not wait its turn (answered, or still on its way).
    if (next.epoch !== epoch || entries.get(next.id)?.phase !== 'loading' || asking.has(`${epoch}|${next.id}`)) continue;
    running++;
    void ask(next.id).finally(() => {
      running--;
      pump();
    });
  }
}

/** Asks once per collection until the cache is dropped; a pending or answered question is not asked again. */
export function ensureState(collectionId: string): void {
  if (entries.has(collectionId)) return;
  entries.set(collectionId, { phase: 'loading' });
  waiting.push({ id: collectionId, epoch });
  pump();
}

/** Asks again (the roster opening, or after a change); resolves to the answer, or `null` when it failed. */
export function refreshState(collectionId: string): Promise<CollectionAdminState | null> {
  return ask(collectionId);
}

/** Drops every answer (the workspace or the session changed); the rows that still show the lock ask again. */
export function invalidateStates(): void {
  epoch++;
  newest.clear();
  entries.clear();
  rosters.clear();
}

let lastUser: string | null = null;
/** The workspace the answers were read in; `null` until a status names one (an older daemon never does). */
let lastWorkspace: string | null = null;
let lastUp: boolean | null = null;

/**
 * Follows the daemon's status. A change of who is signed in drops every answer (they belong to the other person),
 * and so does a change of workspace: the same person on the same database can sign in to another workspace, whose
 * roster and rights are another's. A status that names no workspace (signing in, or a daemon that does not report
 * one) leaves what is remembered alone.
 * The session going down or coming back keeps the answers: while it is down they are shown as the last known state
 * and nothing can be changed, and when it is back every answer is asked again.
 */
export function onSessionStatus(status: { state_name?: string; user_email?: string; workspace?: string } | null | undefined): void {
  const up = status?.state_name === 'CONNECTED' || status?.state_name === 'SYNCING';
  const user = status?.user_email ?? '';
  const workspace = status?.workspace ?? '';
  if (user !== lastUser) {
    lastUser = user;
    lastWorkspace = null;
    invalidateStates();
  }
  if (workspace !== '') {
    if (lastWorkspace !== null && workspace !== lastWorkspace) invalidateStates();
    lastWorkspace = workspace;
  }
  if (up === lastUp) return;
  const wasDown = lastUp === false;
  lastUp = up;
  if (up) connection.delete('offline');
  else connection.set('offline', true);
  if (up && wasDown) void isolated('refreshing the collection answers after a reconnect', () => refreshAll(), undefined);
}

/** Forgets what the status handler remembered (the extension stops). */
export function forgetSession(): void {
  lastUser = null;
  lastWorkspace = null;
  lastUp = null;
  connection.delete('offline');
}

/** Asks every answer again, one after the other (the session is back after a drop). */
export async function refreshAll(): Promise<void> {
  const mine = epoch;
  for (const [id, entry] of [...entries.entries()]) {
    if (mine !== epoch) break;
    if (entry.phase !== 'loading') await ask(id);
  }
}

let revalidating = false;

/**
 * Asks again every answer older than its time limit, one after the other: what a person may do on a collection changes
 * through other people's edits, which no status event announces. A failed question is retried sooner. Run from the
 * extension's lifecycle (a timer while the window is visible, and when it gets focus).
 */
export async function revalidateStale(now: number = Date.now()): Promise<void> {
  if (revalidating) return;
  revalidating = true;
  const mine = epoch;
  try {
    for (const [id, entry] of [...entries.entries()]) {
      // The answers were dropped meanwhile: what is left of this round belongs to the old session.
      if (mine !== epoch) break;
      if (entry.phase === 'loading') continue;
      if (now - entry.at >= (entry.phase === 'ready' ? READY_TTL_MS : FAILED_TTL_MS)) await ask(id);
    }
  } finally {
    revalidating = false;
  }
}

export const openRoster = (collectionId: string) => void open.set('collection', collectionId);
export const closeRoster = () => void open.delete('collection');
export const rosterTarget = (): string | undefined => open.get('collection');

// ─── Isolation ───────────────────────────────────────────────────────────────────────────────────

const reported = new Set<string>();

/**
 * Runs a contribution's own code so that a throw cannot reach the host UI: it answers `fallback`
 * and is logged once per `label` (and again only after it has worked in between).
 */
export function isolated<T>(label: string, run: () => T, fallback: T): T {
  try {
    const value = run();
    reported.delete(label);
    return value;
  } catch (error) {
    if (!reported.has(label)) {
      reported.add(label);
      console.error(`nodespace-sync: ${label} threw and was skipped`, error);
    }
    return fallback;
  }
}

/** For tests: forget what was logged. */
export function resetIsolationLog(): void {
  reported.clear();
}
