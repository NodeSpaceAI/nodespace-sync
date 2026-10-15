// The lock on a collection's tree row, with the plugin mocked at the Tauri boundary. The tests act
// as each kind of caller: what the lock shows follows the database's answer for that collection.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import Lock from './collection-lock-action.svelte';
import type { CollectionAdminState } from './collection-admin';
import { closeRoster, invalidateStates, rosterTarget } from './collab-store';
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
