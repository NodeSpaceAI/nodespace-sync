// The Databases settings badge: a row's database is shown as syncing to a workspace or local only
// from the registry the host holds. The registry is the host's `databases` object, read through its getter.
import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, render, screen } from '@nodespace/extension-api/testing';
import { databases } from '@nodespace/extension-api';
import Badge from './database-badge.svelte';
import { BADGE_LABELS, BOUND_SCHEMA_KEY, databaseBadge } from './database-badge';
import extensions from './index';

type Entry = { id: string; extensions: Record<string, string> };
// The key is written out: the daemon writes it (`REGISTRY_SCHEMA_KEY` in nodespaced-sync/src/sync_settings.rs), so a rename there must fail here.
const connected: Entry = { id: 'db-connected', extensions: { sync_bound_tenant_schema: 'tenant_a', sync_bound_tenant_collection: 'c-1' } };
const local: Entry = { id: 'db-local', extensions: {} };
const unbound: Entry = { id: 'db-blank', extensions: { [BOUND_SCHEMA_KEY]: '  ' } };

function registry(list: Entry[]) {
  return vi.spyOn(databases, 'list', 'get').mockReturnValue(list as unknown as typeof databases.list);
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe('the badge of a database row (the logic)', () => {
  it('says a bound database syncs to the workspace and a local one is local only', () => {
    expect(databaseBadge('db-connected', [connected, local])).toEqual({ state: 'syncs', label: 'Syncs to workspace' });
    expect(databaseBadge('db-local', [connected, local])).toEqual({ state: 'local', label: 'Local only' });
  });

  it('reads an empty binding as local', () => {
    expect(databaseBadge('db-blank', [unbound])?.state).toBe('local');
  });

  it('says nothing for a database the registry does not hold', () => {
    expect(databaseBadge('db-missing', [connected, local])).toBeNull();
    expect(databaseBadge('db-connected', [])).toBeNull();
  });

  it('reads the registry key the daemon writes', () => {
    expect(BOUND_SCHEMA_KEY).toBe('sync_bound_tenant_schema');
  });

  it('uses exactly the two documented sentences', () => {
    expect(BADGE_LABELS).toEqual({ syncs: 'Syncs to workspace', local: 'Local only' });
  });
});

describe('the badge component', () => {
  it('shows "Syncs to workspace" on a connected row', () => {
    registry([connected, local]);
    render(Badge, { databaseId: 'db-connected' });
    const badge = screen.getByTestId('database-sync-badge');
    expect(badge.textContent?.trim()).toBe('Syncs to workspace');
    expect(badge.getAttribute('data-state')).toBe('syncs');
    expect(badge.getAttribute('data-database-id')).toBe('db-connected');
  });

  it('shows "Local only" on a local row', () => {
    registry([connected, local]);
    render(Badge, { databaseId: 'db-local' });
    expect(screen.getByTestId('database-sync-badge').textContent?.trim()).toBe('Local only');
  });

  it('shows nothing for a row whose state is unknown', () => {
    registry([connected]);
    render(Badge, { databaseId: 'db-unknown' });
    expect(screen.queryByTestId('database-sync-badge')).toBeNull();
  });
});

describe('the contribution', () => {
  it("is registered in core's database.row slot and loads the component", async () => {
    expect(extensions[0].settingsSlots?.map((s) => [s.id, s.slot])).toEqual([['database-sync-badge', 'database.row']]);
    expect((await extensions[0].settingsSlots![0].load()).default).toBeTruthy();
  });
});
