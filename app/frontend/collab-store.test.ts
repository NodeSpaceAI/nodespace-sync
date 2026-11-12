// The shared state of the collaboration interface: what the lock may show while an answer is
// pending, refused or in, the dropping of answers, and the isolation of a throwing contribution.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { mockTauriCore } from '@nodespace/extension-api/testing';
import type { CollectionAdminState } from './collection-admin';
import { closeRoster, ensureState, forgetSession, isOffline, rememberRoster, rememberedRoster, MAX_PARALLEL_QUESTIONS, entryOf, FAILED_TTL_MS, invalidateStates, isolated, lockMayShow, openRoster, READY_TTL_MS, refreshState, resetIsolationLog, revalidateStale, rosterTarget } from './collab-store';
import extensions from './index';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));
let emitStatus: (payload: { state_name?: string; user_email?: string; workspace?: string }) => void = () => {};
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

  it('keeps the text of a failed question when the plugin rejects with { message, marker }', async () => {
    mockInvoke.mockRejectedValue({ message: 'the database said no', marker: 'access_refused' });
    ensureState('c-obj');
    await settle();
    expect(entryOf('c-obj')).toMatchObject({ phase: 'failed', message: 'the database said no' });
  });

  describe('a burst of first questions', () => {
    /** Questions that wait until the test lets them answer. */
    function held() {
      const waiting: { id: string; release: () => void }[] = [];
      mockInvoke.mockImplementation(
        (_c: string, args: { collectionId: string }) =>
          new Promise((resolve) => waiting.push({ id: args.collectionId, release: () => resolve(adminState()) }))
      );
      return waiting;
    }
    const ids = (n: number) => Array.from({ length: n }, (_, i) => `b-${i}`);

    it('sends only a few at once and the rest as the first ones are answered', async () => {
      const waiting = held();
      const all = ids(MAX_PARALLEL_QUESTIONS + 3);
      for (const id of all) ensureState(id);
      await settle();
      expect(calls()).toHaveLength(MAX_PARALLEL_QUESTIONS);
      expect(all.slice(MAX_PARALLEL_QUESTIONS).map((id) => entryOf(id)?.phase)).toEqual(['loading', 'loading', 'loading']);
      waiting[0].release();
      await settle();
      expect(calls()).toHaveLength(MAX_PARALLEL_QUESTIONS + 1);
      for (const w of waiting) w.release();
      await settle();
      for (const w of waiting) w.release();
      await settle();
      expect(calls().map((c) => c[1].collectionId).sort()).toEqual([...all].sort());
      expect(all.map((id) => entryOf(id)?.phase)).toEqual(all.map(() => 'ready'));
    });

    it('does not ask a waiting collection a second time when a refresh already answered it', async () => {
      const waiting = held();
      const all = ids(MAX_PARALLEL_QUESTIONS + 1);
      for (const id of all) ensureState(id);
      await settle();
      const last = all[all.length - 1];
      void refreshState(last); // the roster opened on it: asked at once, not in turn
      await settle();
      expect(calls().filter((c) => c[1].collectionId === last)).toHaveLength(1);
      // The first questions are answered and free their places while the refresh is still on its way.
      for (let round = 0; round < 3; round++) {
        for (const w of waiting.filter((w) => w.id !== last)) w.release();
        await settle();
      }
      expect(calls().filter((c) => c[1].collectionId === last)).toHaveLength(1);
      // And once the refresh is answered, the waiting turn is not taken either.
      for (const w of waiting.filter((w) => w.id === last)) w.release();
      await settle();
      expect(calls().filter((c) => c[1].collectionId === last)).toHaveLength(1);
      expect(entryOf(last)?.phase).toBe('ready');
    });

    it('keeps a waiting collection out of the queue while any of its overlapping refreshes is still on its way', async () => {
      const waiting = held();
      const all = ids(MAX_PARALLEL_QUESTIONS + 1);
      for (const id of all) ensureState(id);
      await settle();
      const last = all[all.length - 1];
      void refreshState(last);
      void refreshState(last); // a second one overlaps the first
      await settle();
      const mine = waiting.filter((w) => w.id === last);
      expect(mine).toHaveLength(2);
      mine[0].release(); // the older one is answered; the newer is still on its way
      await settle();
      for (const w of waiting.filter((w) => w.id !== last)) w.release();
      await settle();
      expect(calls().filter((c) => c[1].collectionId === last)).toHaveLength(2);
      mine[1].release();
      await settle();
      expect(entryOf(last)?.phase).toBe('ready');
    });

    it('still asks a collection whose refresh was in flight when the answers were dropped', async () => {
      const waiting = held();
      const all = ids(MAX_PARALLEL_QUESTIONS + 1);
      for (const id of all) ensureState(id);
      await settle();
      const last = all[all.length - 1];
      void refreshState(last);
      await settle();
      invalidateStates();
      ensureState(last); // the row that is still mounted asks again
      // The old first questions free their places while the old refresh is still on its way.
      for (let round = 0; round < 3; round++) {
        for (const w of waiting.filter((w) => w.id !== last)) w.release();
        await settle();
      }
      for (const w of waiting) w.release();
      await settle();
      for (const w of waiting) w.release();
      await settle();
      expect(entryOf(last)?.phase).toBe('ready');
    });

    it('drops the questions still waiting when the answers are dropped', async () => {
      const waiting = held();
      const all = ids(MAX_PARALLEL_QUESTIONS + 2);
      for (const id of all) ensureState(id);
      await settle();
      invalidateStates();
      for (let round = 0; round < 3; round++) {
        for (const w of waiting) w.release();
        await settle();
      }
      expect(calls()).toHaveLength(MAX_PARALLEL_QUESTIONS);
      expect(entryOf(all[all.length - 1])).toBeUndefined();
    });

    it('asks a collection once, not twice, when it asks again after the answers were dropped while it was waiting', async () => {
      const waiting = held();
      const all = ids(MAX_PARALLEL_QUESTIONS + 1);
      for (const id of all) ensureState(id);
      await settle();
      const last = all[all.length - 1];
      invalidateStates();
      ensureState(last); // the row that is still mounted asks again
      for (let round = 0; round < 4; round++) {
        for (const w of waiting) w.release();
        await settle();
      }
      expect(calls().filter((c) => c[1].collectionId === last)).toHaveLength(1);
    });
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

  it('keeps the last answer when a later question fails, so a hiccup does not take the lock away', async () => {
    mockInvoke.mockImplementation(async () => adminState());
    ensureState('c-6');
    await settle();
    mockInvoke.mockRejectedValue('The request timed out. Try again.');
    expect(await refreshState('c-6')).toBeNull();
    expect(entryOf('c-6')?.phase).toBe('ready');
    expect(lockMayShow('c-6')).toBe(true);
  });

  it('stores the answer of the newest question when two overlap', async () => {
    const answers: ((s: CollectionAdminState) => void)[] = [];
    mockInvoke.mockImplementation(() => new Promise((resolve) => answers.push(resolve)));
    const first = refreshState('c-7');
    const second = refreshState('c-7');
    answers[1](adminState({ caller_is_admin: false, caller_may_restrict: false }));
    await second;
    answers[0](adminState());
    await first;
    expect(entryOf('c-7')).toMatchObject({ phase: 'ready', state: { caller_is_admin: false } });
  });

  it('asks again what is old, a failed question sooner than an answer, and nothing that is fresh', async () => {
    mockInvoke.mockImplementation(async () => adminState());
    ensureState('c-old');
    await settle();
    mockInvoke.mockReset();
    mockInvoke.mockImplementation(async () => adminState({ caller_is_admin: false, caller_may_restrict: false }));
    await revalidateStale(Date.now() + 1000);
    expect(calls()).toHaveLength(0);
    await revalidateStale(Date.now() + READY_TTL_MS + 1000);
    expect(calls()).toHaveLength(1);
    expect(lockMayShow('c-old')).toBe(false);
    // A failed question is retried after the shorter limit.
    invalidateStates();
    mockInvoke.mockReset();
    mockInvoke.mockRejectedValue('not connected');
    ensureState('c-bad');
    await settle();
    expect(entryOf('c-bad')?.phase).toBe('failed');
    mockInvoke.mockReset();
    mockInvoke.mockImplementation(async () => adminState());
    await revalidateStale(Date.now() + FAILED_TTL_MS + 1000);
    expect(entryOf('c-bad')?.phase).toBe('ready');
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
    expect(lock.when!({ nodeId: 'c-1', nodeType: 'sync-collection' })).toBe(false);
    expect(lock.when!({ nodeId: 'n-1', nodeType: 'text' })).toBe(false);
    expect(lock.when!({ nodeId: 'c0000000-0000-0000-0000-000000000001', nodeType: 'collection' })).toBe(false);
  });
});

describe("the extension's lifecycle drops the answers when the session changes", () => {
  beforeEach(() => {
    mockInvoke.mockReset();
    mockInvoke.mockImplementation(async () => adminState());
    invalidateStates();
    forgetSession();
    stopListening.mockReset();
  });

  it('drops them when someone signs in or out, not on every status event', async () => {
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

  it('keeps them while the connection is down, as the last known state, and asks them again when it is back', async () => {
    const stop = (await extensions[0].lifecycle!.start!()) as () => void;
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com' });
    expect(isOffline()).toBe(false);
    ensureState('c-1');
    await settle();
    emitStatus({ state_name: 'CONNECTING', user_email: 'me@example.com' });
    expect(isOffline()).toBe(true);
    expect(entryOf('c-1')?.phase).toBe('ready');
    expect(lockMayShow('c-1')).toBe(true);
    emitStatus({ state_name: 'DISCONNECTED', user_email: 'me@example.com' });
    expect(entryOf('c-1')?.phase).toBe('ready');
    const before = calls().length;
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com' });
    expect(isOffline()).toBe(false);
    await settle();
    expect(calls()).toHaveLength(before + 1);
    // Signing out while down still drops them: they belong to the person who left.
    emitStatus({ state_name: 'DISCONNECTED', user_email: 'me@example.com' });
    emitStatus({ state_name: 'AUTH_REQUIRED', user_email: '' });
    expect(entryOf('c-1')).toBeUndefined();
    stop();
    expect(isOffline()).toBe(false);
  });

  it('asks what is old again on a timer while the window is visible, and on focus, and stops when stopped', async () => {
    vi.useFakeTimers();
    try {
      const stop = (await extensions[0].lifecycle!.start!()) as () => void;
      mockInvoke.mockImplementation(async () => adminState());
      ensureState('c-t');
      await vi.advanceTimersByTimeAsync(10);
      expect(calls()).toHaveLength(1);
      // Older than its limit: the timer asks again.
      await vi.advanceTimersByTimeAsync(READY_TTL_MS + 60_000);
      expect(calls().length).toBeGreaterThan(1);
      const asked = calls().length;
      stop();
      await vi.advanceTimersByTimeAsync(READY_TTL_MS * 3);
      expect(calls()).toHaveLength(asked);
    } finally {
      vi.useRealTimers();
    }
  });

  it('drops the answers and the remembered rosters when the same person signs in to another workspace on the same database', async () => {
    const stop = (await extensions[0].lifecycle!.start!()) as () => void;
    mockInvoke.mockImplementation(async () => adminState());
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com', workspace: 'tenant_a' });
    ensureState('c-1');
    await settle();
    rememberRoster('c-1', { roster: { members: [], is_restricted: true } as never, directory: [], directoryFailure: '' });
    expect(entryOf('c-1')?.phase).toBe('ready');

    // The session goes down and comes back on the same workspace: everything is kept.
    emitStatus({ state_name: 'CONNECTING', user_email: 'me@example.com', workspace: 'tenant_a' });
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com', workspace: 'tenant_a' });
    expect(rememberedRoster('c-1')).toBeDefined();

    // The same person, the same database, another workspace: the old answers are not shown.
    emitStatus({ state_name: 'CONNECTING', user_email: 'me@example.com', workspace: 'tenant_b' });
    expect(entryOf('c-1')).toBeUndefined();
    expect(rememberedRoster('c-1')).toBeUndefined();
    stop();
  });

  it('keeps the answers across statuses that do not name a workspace, and across a first report of one', async () => {
    const stop = (await extensions[0].lifecycle!.start!()) as () => void;
    mockInvoke.mockImplementation(async () => adminState());
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com' });
    ensureState('c-1');
    await settle();
    // An older daemon reports no workspace; a status between two reports of the same one may omit it.
    emitStatus({ state_name: 'CONNECTING', user_email: 'me@example.com', workspace: '' });
    expect(entryOf('c-1')?.phase).toBe('ready');
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com', workspace: 'tenant_a' });
    expect(entryOf('c-1')?.phase).toBe('ready');
    emitStatus({ state_name: 'CONNECTING', user_email: 'me@example.com', workspace: '' });
    emitStatus({ state_name: 'CONNECTED', user_email: 'me@example.com', workspace: 'tenant_a' });
    expect(entryOf('c-1')?.phase).toBe('ready');
    stop();
  });

  it('drops them when another database becomes the active one', async () => {
    ensureState('c-2');
    await settle();
    extensions[0].lifecycle!.onDatabaseActivated!('db-2');
    expect(entryOf('c-2')).toBeUndefined();
  });
});
