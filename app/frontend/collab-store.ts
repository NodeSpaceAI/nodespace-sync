// The shared state of the collaboration interface (sync#535): what the database said each collection
// allows the caller (read by the tree-row lock button and its `when()`), and which collection's
// roster is open (read by the roster dialog). Reactive through `svelte/reactivity`, so a host
// `when()` that reads it re-runs when an answer arrives. Nothing here runs at import time.
import { SvelteMap } from 'svelte/reactivity';
import { controlsOf, type CollectionAdminState } from './collection-admin';
import { collectionAdminState } from './sync-api';

export type StateEntry = { phase: 'loading' } | { phase: 'ready'; state: CollectionAdminState } | { phase: 'failed'; message: string };

const entries = new SvelteMap<string, StateEntry>();
const open = new SvelteMap<'collection', string>();
/** Bumped when the cache is dropped, so an answer to an older question is not stored. */
let epoch = 0;

export const entryOf = (collectionId: string): StateEntry | undefined => entries.get(collectionId);

/**
 * Whether the lock button may show on a tree row. Unknown and loading say yes, so the button's
 * component is mounted and asks; a failed or refused answer, or one that offers nothing, says no.
 */
export function lockMayShow(collectionId: string): boolean {
  const entry = entries.get(collectionId);
  if (!entry || entry.phase === 'loading') return true;
  return entry.phase === 'ready' && controlsOf(entry.state).lock;
}

async function ask(collectionId: string): Promise<CollectionAdminState | null> {
  const mine = epoch;
  try {
    const state = await collectionAdminState(collectionId);
    if (mine === epoch) entries.set(collectionId, { phase: 'ready', state });
    return state;
  } catch (error) {
    if (mine === epoch) entries.set(collectionId, { phase: 'failed', message: typeof error === 'string' ? error : String(error) });
    return null;
  }
}

/** Asks once per collection until the cache is dropped; a pending or answered question is not asked again. */
export function ensureState(collectionId: string): void {
  if (entries.has(collectionId)) return;
  entries.set(collectionId, { phase: 'loading' });
  void ask(collectionId);
}

/** Asks again (the roster opening, or after a change); resolves to the answer, or `null` when it failed. */
export function refreshState(collectionId: string): Promise<CollectionAdminState | null> {
  return ask(collectionId);
}

/** Drops every answer (the workspace or the session changed); the rows that still show the lock ask again. */
export function invalidateStates(): void {
  epoch++;
  entries.clear();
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
