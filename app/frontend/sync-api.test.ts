// The collection admin wrappers of sync-api.ts: each calls its plugin command by name with the
// camelCase argument keys Tauri maps to the plugin's snake_case parameters, and hands back
// whatever the plugin answered (or its rejection text). The plugin is mocked at the Tauri
// boundary, so nothing is sent.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { mockTauriCore } from '@nodespace/extension-api/testing';
import { collectionAdminState, listMembers, openCollectionToEveryone, removeMember, setMember } from './sync-api';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const P = 'plugin:nodespace-sync|';

describe('the collection admin wrappers', () => {
  beforeEach(() => mockInvoke.mockReset());

  it('list_members passes the collection and returns the roster', async () => {
    const roster = { members: [{ person_id: 'p1', permission: 'admin' }], stakeholder_gate_allows_caller: null };
    mockInvoke.mockResolvedValue(roster);
    expect(await listMembers('c1')).toEqual(roster);
    expect(mockInvoke).toHaveBeenCalledWith(`${P}list_members`, { collectionId: 'c1' });
  });

  it('set_member passes collection, person and tier', async () => {
    mockInvoke.mockResolvedValue(undefined);
    await setMember('c1', 'p2', 'modify');
    expect(mockInvoke).toHaveBeenCalledWith(`${P}set_member`, { collectionId: 'c1', personId: 'p2', permission: 'modify' });
  });

  it('remove_member passes collection and person', async () => {
    mockInvoke.mockResolvedValue(undefined);
    await removeMember('c1', 'p2');
    expect(mockInvoke).toHaveBeenCalledWith(`${P}remove_member`, { collectionId: 'c1', personId: 'p2' });
  });

  it('open_collection_to_everyone passes the collection', async () => {
    mockInvoke.mockResolvedValue(undefined);
    await openCollectionToEveryone('c9');
    expect(mockInvoke).toHaveBeenCalledWith(`${P}open_collection_to_everyone`, { collectionId: 'c9' });
  });

  it('collection_admin_state passes the collection and returns the six flags', async () => {
    const state = {
      caller_is_admin: true,
      has_active_admin: false,
      is_restricted: true,
      is_private: false,
      caller_may_restrict: true,
      caller_is_backstop: false
    };
    mockInvoke.mockResolvedValue(state);
    expect(await collectionAdminState('c1')).toEqual(state);
    expect(mockInvoke).toHaveBeenCalledWith(`${P}collection_admin_state`, { collectionId: 'c1' });
  });

  it('a refusal rejects with the plugin text', async () => {
    mockInvoke.mockRejectedValueOnce('not authorized to open collection c1');
    let caught: unknown = null;
    try {
      await openCollectionToEveryone('c1');
    } catch (e) {
      caught = e;
    }
    expect(caught).toBe('not authorized to open collection c1');
  });
});
