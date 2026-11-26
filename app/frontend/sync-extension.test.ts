// Runs under core's vitest: core's vitest.config.ts adds this entry's directory to its include
// set when NODESPACE_EXTENSIONS names this directory's index.ts, so these tests run in core's
// environment (its setup files, rune mocks and the @nodespace/extension-api alias).
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import extensions, { LEGACY_DEFAULT_COLLECTION_ID, SYNC_EXTENSION_ID } from './index';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

vi.mock('@tauri-apps/api/event', () => ({ listen: vi.fn(async () => () => {}) }));

const callsAtImport = mockInvoke.mock.calls.length;

async function loadSection() {
  const { default: Section } = await extensions[0].settingsSections![0].load();
  return Section;
}

describe('the Sync frontend extension', () => {
  beforeEach(() => mockInvoke.mockReset());

  it('registers one extension with the account section, the collaboration entry and the chrome (first-launch prompt, first-sync dialog, bind-choice dialog, state notices)', () => {
    expect(extensions).toHaveLength(1);
    expect(extensions[0].id).toBe(SYNC_EXTENSION_ID);
    expect(extensions[0].settingsSections?.map((s) => s.id)).toEqual(['sync']);
    expect(extensions[0].replaceableSlots?.map((s) => [s.id, s.slot])).toEqual([['account', 'collaboration.entry']]);
    expect(extensions[0].settingsSlots?.map((s) => [s.id, s.slot])).toEqual([['database-sync-badge', 'database.row']]);
    expect(extensions[0].treeItemActions?.map((a) => a.id)).toEqual(['collection-lock']);
    expect(extensions[0].chrome?.map((c) => [c.id, c.slot])).toEqual([
      ['collection-roster', 'app-shell-modal'],
      ['first-launch-prompt', 'app-shell-modal'],
      ['first-sync-dialog', 'app-shell-modal'],
      ['bind-choice-dialog', 'app-shell-modal'],
      ['state-notices', 'app-shell-overlay']
    ]);
  });

  it("hides the retired default collection a device may still hold locally, so what is filed under it shows at the top level", () => {
    expect(LEGACY_DEFAULT_COLLECTION_ID).toBe('c0000000-0000-0000-0000-000000000001');
    expect(extensions[0].collectionTreeRoots?.()).toEqual([LEGACY_DEFAULT_COLLECTION_ID]);
  });

  it('calls nothing at import time', () => {
    // Counted at module scope, right after the entry was imported and before any beforeEach
    // reset; an invoke made while importing would also fail the file (the mock is not built yet).
    expect(callsAtImport).toBe(0);
  });

  it('its section shows the account card', async () => {
    mockInvoke.mockResolvedValue({ state: 6, state_name: 'CONNECTED', detail: '', user_email: 'me@example.com' });
    render(await loadSection(), { navigate: () => {} });
    await waitFor(() => expect(screen.getByTestId('account-email').textContent).toBe('me@example.com'));
    expect(mockInvoke).toHaveBeenCalledWith('plugin:nodespace-sync|current_status');
  });

  it('every contribution loads a component', async () => {
    const [entry] = extensions[0].replaceableSlots!;
    expect((await entry.load()).default).toBeTruthy();
    for (const chrome of extensions[0].chrome!) expect((await chrome.load()).default).toBeTruthy();
    for (const action of extensions[0].treeItemActions!) expect((await action.load()).default).toBeTruthy();
    for (const slot of extensions[0].settingsSlots!) expect((await slot.load()).default).toBeTruthy();
  });
});
