// Runs under core's vitest: core's vitest.config.ts adds this entry's directory to
// its include set when NODESPACE_EXTENSIONS names this directory's index.ts.
import { describe, expect, it, vi } from 'vitest';
import { mockTauriCore, render, screen, fireEvent, waitFor } from '@nodespace/extension-api/testing';
import extensions from './index';

const mockInvoke = vi.fn(async (..._args: unknown[]) => 'pong from the NodeSpace Sync plugin');
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

describe('the Sync frontend extension', () => {
  it('contributes one settings section', () => {
    expect(extensions).toHaveLength(1);
    expect(extensions[0].id).toBe('nodespace-sync');
    expect(extensions[0].settingsSections?.map((s) => s.id)).toEqual(['sync-spike']);
  });

  it('its section calls the Sync plugin command', async () => {
    const { default: Section } = await extensions[0].settingsSections![0].load();
    render(Section, { navigate: () => {} });
    await fireEvent.click(screen.getByText('Ping the Sync plugin'));
    await waitFor(() => expect(screen.getByText('pong from the NodeSpace Sync plugin')).toBeTruthy());
    expect(mockInvoke).toHaveBeenCalledWith('plugin:nodespace-sync|ping');
  });
});
