// Runs under core's vitest: core's vitest.config.ts adds this entry's directory to its include
// set when NODESPACE_EXTENSIONS names this directory's index.ts, so these tests run in core's
// environment (its setup files, rune mocks and the @nodespace/extension-api alias).
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import extensions, { SYNC_EXTENSION_ID } from './index';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const callsAtImport = mockInvoke.mock.calls.length;

async function loadSection() {
  const { default: Section } = await extensions[0].settingsSections![0].load();
  return Section;
}

describe('the Sync frontend extension', () => {
  beforeEach(() => mockInvoke.mockReset());

  it('registers one extension with one settings section', () => {
    expect(extensions).toHaveLength(1);
    expect(extensions[0].id).toBe(SYNC_EXTENSION_ID);
    expect(extensions[0].settingsSections?.map((s) => s.id)).toEqual(['sync']);
  });

  it('calls nothing at import time', () => {
    // Counted at module scope, right after the entry was imported and before any beforeEach
    // reset; an invoke made while importing would also fail the file (the mock is not built yet).
    expect(callsAtImport).toBe(0);
  });

  it('its section shows the status the Sync plugin reports', async () => {
    mockInvoke.mockResolvedValue({ state: 6, state_name: 'CONNECTED', detail: '', user_email: 'me@example.com' });
    render(await loadSection(), { navigate: () => {} });
    await waitFor(() => expect(screen.getByTestId('sync-status').textContent).toBe('CONNECTED (me@example.com)'));
    expect(mockInvoke).toHaveBeenCalledWith('plugin:nodespace-sync|current_status');
  });

  it('its section says so when the daemon reports no status', async () => {
    mockInvoke.mockResolvedValue(null);
    render(await loadSection(), { navigate: () => {} });
    await waitFor(() => expect(screen.getByTestId('sync-status').textContent).toBe('Status unknown'));
  });

  it('its section shows the plugin error instead of throwing', async () => {
    mockInvoke.mockRejectedValueOnce('the Sync daemon is not connected yet');
    render(await loadSection(), { navigate: () => {} });
    await waitFor(() => expect(screen.getByTestId('sync-status-failure').textContent).toContain('not connected'));
  });
});
