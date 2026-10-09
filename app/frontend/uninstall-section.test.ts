// The uninstall section: the command opens a confirmation, and only its Uninstall button calls
// the plugin. The plugin is mocked at the Tauri boundary, so nothing is ever removed.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen } from '@nodespace/extension-api/testing';
import UninstallSection from './uninstall-section.svelte';
import { UNINSTALL_DONE_TEXT, UNINSTALL_KEEPS, UNINSTALL_NOTHING_TEXT } from './uninstall';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const COMMAND = 'plugin:nodespace-sync|uninstall_sync';
const calls = () => mockInvoke.mock.calls.filter((c) => c[0] === COMMAND);

describe('the uninstall section', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    mockInvoke.mockResolvedValue({ outcome: 'removed', signed_out: true, sign_out_error: null, detail: '' });
  });

  it('the command shows what is kept and removed and calls nothing', async () => {
    render(UninstallSection);
    await fireEvent.click(screen.getByRole('button', { name: 'Uninstall NodeSpace Sync...' }));

    expect(screen.getByTestId('uninstall-keeps').textContent).toContain(UNINSTALL_KEEPS[0]);
    expect(screen.getByTestId('uninstall-removes').textContent).toContain('saved sign-ins');
    expect(calls()).toHaveLength(0);
  });

  it('Cancel closes the confirmation without calling the plugin', async () => {
    render(UninstallSection);
    await fireEvent.click(screen.getByRole('button', { name: 'Uninstall NodeSpace Sync...' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));

    expect(screen.queryByTestId('uninstall-confirm')).toBeNull();
    expect(calls()).toHaveLength(0);
  });

  it('Uninstall calls the plugin once with no arguments and reports the result', async () => {
    render(UninstallSection);
    await fireEvent.click(screen.getByRole('button', { name: 'Uninstall NodeSpace Sync...' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Uninstall' }));

    expect((await screen.findByTestId('uninstall-done')).textContent).toBe(UNINSTALL_DONE_TEXT);
    expect(calls()).toEqual([[COMMAND]]);
  });

  it('says nothing was removed, and not that Sync was removed, when there was nothing to remove', async () => {
    mockInvoke.mockResolvedValue({ outcome: 'nothing_to_remove', signed_out: true, sign_out_error: null, detail: UNINSTALL_NOTHING_TEXT });
    render(UninstallSection);
    await fireEvent.click(screen.getByRole('button', { name: 'Uninstall NodeSpace Sync...' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Uninstall' }));

    expect((await screen.findByTestId('uninstall-nothing')).textContent).toBe(UNINSTALL_NOTHING_TEXT);
    expect(screen.queryByTestId('uninstall-done')).toBeNull();
  });
});
