// The shared state of the collaboration interface: what the lock may show while an answer is
// pending, refused or in, the dropping of answers, and the isolation of a throwing contribution.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { mockTauriCore } from '@nodespace/extension-api/testing';
import type { CollectionAdminState } from './collection-admin';
import { closeRoster, ensureState, entryOf, invalidateStates, isolated, lockMayShow, openRoster, resetIsolationLog, rosterTarget } from './collab-store';
import extensions from './index';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));
let emitStatus: (payload: { state_name?: string; user_email?: string }) => void = () => {};
const stopListening = vi.fn();
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (_event: string, handler: (e: { payload: unknown }) => void) => {
    emitStatus = (payload) => handler({ payload });
    return stopListening;
  })
}));

const P = 'plugin:nodespace-sync|';
const adminState = (over: Partial<CollectionAdminState> = {}): CollectionAdminState => ({
  caller_is_admin: true, has_active_admin: true, is_restricted: true, is_private: false, caller_may_restrict: true, caller_is_backstop: false, ...over
});
const settle = () => new Promise((resolve) => setTimeout(resolve, 10));
const calls = () => mockInvoke.mock.calls.filter((c) => c[0] === `${P}collection_admin_state`);

describe('the answers per collection', () => {
  beforeEach(() => {
    mockInvoke.mockReset();
    invalidateStates();
    closeRoster();
  });

  it('lets the lock mount while the answer is unknown or pending, and asks once per collection', async () => {
    mockInvoke.mockImplementation(async () => adminState());
    expect(lockMayShow('c-1')).toBe(true);
    ensureState('c-1');
    ensureState('c-1');
    expect(lockMayShow('c-1')).toBe(true);
    await settle();
    expect(calls()).toHaveLength(1);
    expect(entryOf('c-1')?.phase).toBe('ready');
    expect(lockMayShow('c-1')).toBe(true);
  });

  it('stops offering the lock when the database says the caller may do nothing here', async () => {
    mockInvoke.mockImplementation(async () => adminState({ caller_is_admin: false, caller_may_restrict: false }));
    ensureState('c-2');
    await settle();
    expect(lockMayShow('c-2')).toBe(false);
  });

  it('stops offering the lock when the question fails (a daemon without the call, signed out)', async () => {
    mockInvoke.mockRejectedValue('This version of NodeSpace Sync does not support that yet. Update NodeSpace Sync and try again.');
    ensureState('c-3');
    await settle();
    expect(entryOf('c-3')).toMatchObject({ phase: 'failed' });
    expect(lockMayShow('c-3')).toBe(false);
  });

  it('drops every answer when the session changes, and ignores an answer to the older question', async () => {
    let release: (s: CollectionAdminState) => void = () => {};
    mockInvoke.mockImplementationOnce(() => new Promise((resolve) => (release = resolve)));
    ensureState('c-4');
    invalidateStates();
    expect(entryOf('c-4')).toBeUndefined();
    release(adminState());
    await settle();
    expect(entryOf('c-4')).toBeUndefined();
  });

  it('holds which roster is open', () => {
    expect(rosterTarget()).toBeUndefined();
    openRoster('c-5');
    expect(rosterTarget()).toBe('c-5');
    closeRoster();
    expect(rosterTarget()).toBeUndefined();
  });
});

describe('isolation of a throwing contribution', () => {
  let error: ReturnType<typeof vi.spyOn>;
  beforeEach(() => {
    resetIsolationLog();
    error = vi.spyOn(console, 'error').mockImplementation(() => {});
  });
  afterEach(() => error.mockRestore());

  it('answers the fallback and logs once, then again only after it worked in between', () => {
    const boom = () => {
      throw new Error('boom');
    };
    expect(isolated('x', boom, false)).toBe(false);
    expect(isolated('x', boom, false)).toBe(false);
    expect(error).toHaveBeenCalledTimes(1);
    expect(isolated('x', () => true, false)).toBe(true);
    expect(isolated('x', boom, false)).toBe(false);
    expect(error).toHaveBeenCalledTimes(2);
  });

  it("the lock's when() never throws into the host, whatever the store does", () => {
    const [lock] = extensions[0].treeItemActions!;
    // A row whose item is malformed makes the predicate throw inside: the host sees `false`.
    expect(() => lock.when!(null as never)).not.toThrow();
    expect(lock.when!(null as never)).toBe(false);
  });

  it('shows the lock only on collections, never on the default collection or other nodes', () => {
    const [lock] = extensions[0].treeItemActions!;
    expect(lock.when!({ nodeId: 'c-1', nodeType: 'collection' })).toBe(true);
    expect(lock.when!({ nodeId: 'c-1', nodeType: 'sync-collection' })).toBe(true);
    expect(lock.when!({ nodeId: 'n-1', nodeType: 'text' })).toBe(false);
    expect(lock.when!({ nodeId: 'c0000000-0000-0000-0000-000000000001', nodeType: 'collection' })).toBe(false);
  });
});

describe("the extension's lifecycle drops the answers when the session changes", () => {
  beforeEach(() => {
    mockInvoke.mockReset();
    mockInvoke.mockImplementation(async () => adminState());
    invalidateStates();
    stopListening.mockReset();
  });

  it('drops them when someone signs in or out or the session goes up or down, not on every status event', async () => {
    const stop = (await extensions[0].lifecycle!.start!()) as () => void;
    ensureState('c-1');
    await settle();
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com' });
    expect(entryOf('c-1')).toBeUndefined();
    ensureState('c-1');
    await settle();
    // Syncing and connected are both "up" for the same person: the answers stay.
    emitStatus({ state_name: 'SYNCING', user_email: 'me@example.com' });
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com' });
    expect(entryOf('c-1')?.phase).toBe('ready');
    emitStatus({ state_name: 'AUTH_REQUIRED', user_email: '' });
    expect(entryOf('c-1')).toBeUndefined();
    ensureState('c-1');
    await settle();
    emitStatus({ state_name: 'CONNECTED', user_email: 'someone-else@example.com' });
    expect(entryOf('c-1')).toBeUndefined();
    stop();
    expect(stopListening).toHaveBeenCalled();
  });

  it('drops them when another database becomes the active one', async () => {
    ensureState('c-2');
    await settle();
    extensions[0].lifecycle!.onDatabaseActivated!('db-2');
    expect(entryOf('c-2')).toBeUndefined();
  });
});
