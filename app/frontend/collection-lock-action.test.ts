// The lock on a collection's tree row, with the plugin mocked at the Tauri boundary. The tests act
// as each kind of caller: what the lock shows follows the database's answer for that collection.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import { nodes } from '@nodespace/extension-api';
import Lock from './collection-lock-action.svelte';
import type { CollectionAdminState } from './collection-admin';
import { closeRoster, invalidateStates, MAX_PARALLEL_QUESTIONS, rosterTarget } from './collab-store';
import extensions from './index';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));
vi.mock('@tauri-apps/api/event', () => ({ listen: vi.fn(async () => () => {}) }));

const P = 'plugin:nodespace-sync|';
const base: CollectionAdminState = { caller_is_admin: false, has_active_admin: true, is_restricted: true, is_private: false, caller_may_restrict: false, caller_is_backstop: false };
const answer = (over: Partial<CollectionAdminState>) => mockInvoke.mockImplementation(async (c: string) => (c === `${P}collection_admin_state` ? { ...base, ...over } : undefined));

async function mountLock(id = 'c-1') {
  render(Lock, { nodeId: id, nodeType: 'collection' });
  // The component asks the database, then renders.
  await waitFor(() => expect(mockInvoke).toHaveBeenCalled());
  await new Promise((resolve) => setTimeout(resolve, 20));
}
const lock = () => screen.queryByTestId('collection-lock');

describe('the lock on a collection row', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    invalidateStates();
    closeRoster();
  });

  it("asks the database about this collection and shows the lock to the collection's admin", async () => {
    answer({ caller_is_admin: true, caller_may_restrict: true });
    await mountLock('c-77');
    expect(mockInvoke).toHaveBeenCalledWith(`${P}collection_admin_state`, { collectionId: 'c-77' });
    expect(lock()).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Who can use this collection' })).toBeTruthy();
  });

  it("names the collection in the lock's label, so each row's lock is told apart", async () => {
    const names: Record<string, string> = { 'c-a': 'Plans', 'c-b': 'Notes' };
    const spy = vi.spyOn(nodes, 'getNode').mockImplementation(((id: string) => (names[id] ? { id, content: names[id] } : undefined)) as typeof nodes.getNode);
    try {
      answer({ caller_is_admin: true, caller_may_restrict: true });
      await mountLock('c-a');
      await mountLock('c-b');
      const labels = screen.getAllByTestId('collection-lock').map((b) => b.getAttribute('aria-label'));
      expect(labels).toEqual(['Who can use "Plans"', 'Who can use "Notes"']);
      expect(screen.getAllByTestId('collection-lock').map((b) => b.getAttribute('title'))).toEqual(labels);
    } finally {
      spy.mockRestore();
    }
  });

  it('falls back to a plain label for a collection whose name the host does not have', async () => {
    answer({ caller_is_admin: true, caller_may_restrict: true });
    await mountLock('c-unnamed');
    expect(screen.getByTestId('collection-lock').getAttribute('aria-label')).toBe('Who can use this collection');
  });

  it('asks the database about only a few collections at a time when many rows mount at once, and then about all of them', async () => {
    const rows = MAX_PARALLEL_QUESTIONS * 3;
    let inFlight = 0;
    let peak = 0;
    const asked: string[] = [];
    mockInvoke.mockImplementation(async (c: string, args: { collectionId: string }) => {
      if (c !== `${P}collection_admin_state`) return undefined;
      inFlight++;
      peak = Math.max(peak, inFlight);
      asked.push(args.collectionId);
      await new Promise((resolve) => setTimeout(resolve, 15));
      inFlight--;
      return { ...base, caller_is_admin: true, caller_may_restrict: true };
    });
    for (let i = 0; i < rows; i++) render(Lock, { nodeId: `c-${i}`, nodeType: 'collection' });
    await waitFor(() => expect(screen.getAllByTestId('collection-lock')).toHaveLength(rows), { timeout: 4000 });
    expect(MAX_PARALLEL_QUESTIONS).toBeGreaterThan(1); // a few at once, not one at a time
    expect(MAX_PARALLEL_QUESTIONS).toBeLessThanOrEqual(6);
    expect(peak).toBe(MAX_PARALLEL_QUESTIONS);
    expect(new Set(asked).size).toBe(rows);
    expect(asked).toHaveLength(rows);
  });

  it('hides the lock from an Editor or a Viewer of a restricted collection', async () => {
    answer({ caller_is_admin: false, caller_may_restrict: false });
    await mountLock();
    expect(lock()).toBeNull();
  });

  it('shows the owner the lock as the backstop only when the collection has no active admin', async () => {
    answer({ caller_is_backstop: true, has_active_admin: false, caller_may_restrict: true });
    await mountLock();
    expect(lock()).toBeTruthy();
  });

  it('hides it from the owner on a collection that has an active admin', async () => {
    answer({ caller_is_backstop: true, has_active_admin: true, caller_may_restrict: true });
    await mountLock();
    expect(lock()).toBeNull();
  });

  it('never shows it on a private collection, to its admin or to the owner', async () => {
    answer({ is_private: true, caller_is_admin: true, caller_may_restrict: true, caller_is_backstop: true, has_active_admin: false });
    await mountLock();
    expect(lock()).toBeNull();
  });

  it('shows it on an open collection to someone the database lets restrict it, and hides it from anyone else', async () => {
    answer({ is_restricted: false, has_active_admin: false, caller_may_restrict: true });
    await mountLock('open-1');
    expect(lock()).toBeTruthy();
    cleanup();
    invalidateStates();
    answer({ is_restricted: false, has_active_admin: false, caller_may_restrict: false });
    await mountLock('open-2');
    expect(lock()).toBeNull();
  });

  it('asks again, in the row that is still mounted, after the answers were dropped (the session changed)', async () => {
    answer({ caller_is_admin: false, caller_may_restrict: false });
    await mountLock('c-8');
    expect(lock()).toBeNull();
    answer({ caller_is_admin: true, caller_may_restrict: true });
    invalidateStates();
    await waitFor(() => expect(lock()).toBeTruthy());
    expect(mockInvoke.mock.calls.filter((c) => c[0] === `${P}collection_admin_state`)).toHaveLength(2);
  });

  it('shows nothing when the question fails, rather than a control that may be refused', async () => {
    mockInvoke.mockRejectedValue('This version of NodeSpace Sync does not support that yet. Update NodeSpace Sync and try again.');
    await mountLock();
    expect(lock()).toBeNull();
  });

  it('opens that collection\'s roster when clicked, and is reachable by keyboard', async () => {
    answer({ caller_is_admin: true, caller_may_restrict: true });
    await mountLock('c-5');
    const button = screen.getByRole('button', { name: 'Who can use this collection' }) as HTMLButtonElement;
    expect(button.tabIndex).toBe(0);
    expect(button.type).toBe('button');
    await fireEvent.click(button);
    expect(rosterTarget()).toBe('c-5');
  });

  it("is a tree-item action of the Sync extension that the tree's when() asks per row", () => {
    const [action] = extensions[0].treeItemActions!;
    expect(action.id).toBe('collection-lock');
    expect(action.when!({ nodeId: 'c-1', nodeType: 'collection' })).toBe(true);
    expect(action.when!({ nodeId: 'x', nodeType: 'task' })).toBe(false);
  });
});
