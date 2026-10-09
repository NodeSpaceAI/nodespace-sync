// The removed and suspended notices and the conflict toast, with the plugin mocked at the Tauri boundary.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import StateNotices from './state-notices.svelte';
import type { SyncStatus } from './account';
import { CONFLICT_TEXT, CONFLICT_TEXT_MANY, REFUSED_TEXT, REMOVED_MESSAGE, SUSPENDED_MESSAGE, TOAST_VISIBLE_MS, type ConflictEvent } from './workspace-state';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));
const handlers: Record<string, (payload: unknown) => void> = {};
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (event: string, handler: (e: { payload: unknown }) => void) => {
    handlers[event] = (payload) => handler({ payload });
    return () => {};
  })
}));

const P = 'plugin:nodespace-sync|';
const status = (state_name: string, extra: Partial<SyncStatus> = {}): SyncStatus => ({ state: 0, state_name, detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: 'me@example.com', ...extra });
const conflict = (node_id: string, cause = 'OCC', detected_at = '2026-10-08T09:00:00Z'): ConflictEvent => ({ node_id, cause, detected_at });
const emitStatus = (s: SyncStatus) => handlers['sync:status'](s);
const emitConflict = (c: ConflictEvent) => handlers['sync:conflict'](c);

function plugin(current: SyncStatus | null, overrides: Record<string, () => unknown> = {}) {
  mockInvoke.mockImplementation(async (command: string) => {
    if (overrides[command]) return overrides[command]();
    return command === `${P}current_status` ? current : undefined;
  });
}
const calls = (command: string) => mockInvoke.mock.calls.filter((c) => c[0] === `${P}${command}`);
const ready = () => waitFor(() => expect(handlers['sync:conflict']).toBeTruthy());

describe('the workspace-state notices', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    for (const k of Object.keys(handlers)) delete handlers[k];
  });

  it('renders nothing, not even an empty box, while all is well', async () => {
    plugin(status('CONNECTED'));
    render(StateNotices);
    await ready();
    await waitFor(() => expect(calls('current_status')).toHaveLength(1));
    expect(screen.queryByTestId('sync-state-notices')).toBeNull();
  });

  it('subscribes to the status and the conflict streams through the plugin', async () => {
    plugin(status('CONNECTED'));
    render(StateNotices);
    await waitFor(() => expect(calls('subscribe_conflicts')).toHaveLength(1));
    expect(calls('subscribe_status')).toHaveLength(1);
  });

  describe('removed', () => {
    it('shows the removal message and Sign out and unbind, and the unbind goes through the plugin', async () => {
      plugin(status('EVICTED', { reason_name: 'REMOVED', detail: REMOVED_MESSAGE }));
      render(StateNotices);

      const notice = await screen.findByTestId('workspace-notice');
      expect(notice.getAttribute('data-kind')).toBe('removed');
      expect(screen.getByTestId('workspace-notice-message').textContent?.trim()).toBe('You have been removed from this workspace.');
      expect(screen.getByTestId('workspace-notice-message').getAttribute('role')).toBe('alert');
      expect(screen.queryByRole('button', { name: 'Dismiss' })).toBeNull();

      // It asks first, with the account card's words, and calls nothing until confirmed.
      await fireEvent.click(screen.getByRole('button', { name: 'Sign out and unbind' }));
      expect(screen.getByTestId('unbind-confirm-text').textContent?.replace(/\s+/g, ' ')).toContain('stay on this device');
      expect(calls('sign_out_and_unbind')).toHaveLength(0);
      await fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
      expect(calls('sign_out_and_unbind')).toHaveLength(0);
      await fireEvent.click(screen.getByRole('button', { name: 'Sign out and unbind' }));
      await fireEvent.click(screen.getByRole('button', { name: 'Sign out and unbind' }));
      await waitFor(() => expect(calls('sign_out_and_unbind')).toHaveLength(1));
    });

    it('falls back to the docs text when the daemon sent none, and appears from a status event', async () => {
      plugin(status('CONNECTED'));
      render(StateNotices);
      await ready();
      emitStatus(status('EVICTED', { reason_name: 'REMOVED' }));
      expect((await screen.findByTestId('workspace-notice-message')).textContent?.trim()).toBe(REMOVED_MESSAGE);
    });

    it('a failed unbind shows the reason and allows a retry', async () => {
      plugin(status('EVICTED', { reason_name: 'REMOVED' }), { [`${P}sign_out_and_unbind`]: () => { throw 'BindTenant (unbind) failed: x'; } });
      render(StateNotices);
      await fireEvent.click(await screen.findByRole('button', { name: 'Sign out and unbind' }));
      await fireEvent.click(screen.getByRole('button', { name: 'Sign out and unbind' }));

      expect((await screen.findByTestId('workspace-notice-error')).textContent).toContain('failed: x');
      expect((screen.getByRole('button', { name: 'Sign out and unbind' }) as HTMLButtonElement).disabled).toBe(false);
    });

    it('an unbind error does not come back with a later removal', async () => {
      plugin(status('EVICTED', { reason_name: 'REMOVED' }), { [`${P}sign_out_and_unbind`]: () => { throw 'BindTenant (unbind) failed: x'; } });
      render(StateNotices);
      await fireEvent.click(await screen.findByRole('button', { name: 'Sign out and unbind' }));
      await fireEvent.click(screen.getByRole('button', { name: 'Sign out and unbind' }));
      await screen.findByTestId('workspace-notice-error');

      emitStatus(status('CONNECTED'));
      await waitFor(() => expect(screen.queryByTestId('workspace-notice')).toBeNull());
      emitStatus(status('EVICTED', { reason_name: 'REMOVED' }));

      await screen.findByTestId('workspace-notice');
      expect(screen.queryByTestId('workspace-notice-error')).toBeNull();
    });

    it('a status event that arrives while the first read is in flight is newer than the read', async () => {
      let answer: (s: SyncStatus) => void = () => {};
      plugin(null, { [`${P}current_status`]: () => new Promise<SyncStatus>((resolve) => (answer = resolve)) });
      render(StateNotices);
      await waitFor(() => expect(calls('current_status')).toHaveLength(1));

      emitStatus(status('CONNECTED'));
      answer(status('EVICTED', { reason_name: 'REMOVED' }));
      await new Promise((r) => setTimeout(r, 50));

      expect(screen.queryByTestId('workspace-notice')).toBeNull();
    });

    it('goes when the person unbinds and the daemon reports signed out', async () => {
      plugin(status('EVICTED', { reason_name: 'REMOVED' }));
      render(StateNotices);
      await screen.findByTestId('workspace-notice');
      emitStatus(status('AUTH_REQUIRED', { user_email: '' }));
      await waitFor(() => expect(screen.queryByTestId('workspace-notice')).toBeNull());
    });
  });

  describe('suspended', () => {
    it('shows the suspension message, that the local database keeps working and that Sync checks again', async () => {
      plugin(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED', detail: SUSPENDED_MESSAGE }));
      render(StateNotices);

      const notice = await screen.findByTestId('workspace-notice');
      expect(notice.getAttribute('data-kind')).toBe('suspended');
      expect(screen.getByTestId('workspace-notice-message').textContent?.trim()).toBe('Sync is suspended. Please contact your admin or owner.');
      const note = screen.getByTestId('workspace-notice-note').textContent ?? '';
      expect(note).toContain('Your local database keeps working.');
      expect(note).toContain('checks again');
      expect(screen.queryByRole('button', { name: 'Sign out and unbind' })).toBeNull();
    });

    it('clears when the status returns to active', async () => {
      plugin(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED' }));
      render(StateNotices);
      await screen.findByTestId('workspace-notice');
      emitStatus(status('SYNCING'));
      await waitFor(() => expect(screen.queryByTestId('workspace-notice')).toBeNull());
    });

    it('Dismiss hides it until the next suspension', async () => {
      plugin(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED' }));
      render(StateNotices);
      await fireEvent.click(await screen.findByRole('button', { name: 'Dismiss' }));
      await waitFor(() => expect(screen.queryByTestId('workspace-notice')).toBeNull());

      emitStatus(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED' }));
      await new Promise((r) => setTimeout(r, 30));
      expect(screen.queryByTestId('workspace-notice')).toBeNull();

      emitStatus(status('CONNECTED'));
      emitStatus(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED' }));
      expect(await screen.findByTestId('workspace-notice')).toBeTruthy();
    });
  });

  describe('the conflict toast', () => {
    it('shows the conflict wording and dismisses', async () => {
      plugin(status('CONNECTED'));
      render(StateNotices);
      await ready();
      emitConflict(conflict('n1'));

      expect((await screen.findByTestId('conflict-toast-line')).textContent).toBe(CONFLICT_TEXT);
      await fireEvent.click(screen.getByRole('button', { name: 'Dismiss' }));
      await waitFor(() => expect(screen.queryByTestId('conflict-toast')).toBeNull());
    });

    it('a burst is one toast that counts the nodes', async () => {
      plugin(status('CONNECTED'));
      render(StateNotices);
      await ready();
      for (const node of ['n1', 'n2', 'n3', 'n4']) emitConflict(conflict(node));

      await waitFor(() => expect(screen.getByTestId('conflict-toast-line').textContent).toBe(CONFLICT_TEXT_MANY(4)));
      expect(screen.getAllByTestId('conflict-toast')).toHaveLength(1);
    });

    it('an edit the database refused says so', async () => {
      plugin(status('CONNECTED'));
      render(StateNotices);
      await ready();
      emitConflict(conflict('n1', 'RLS'));
      expect((await screen.findByTestId('conflict-toast-line')).textContent).toBe(REFUSED_TEXT);
    });

    it('has no link to a journal viewer and no credential field', async () => {
      plugin(status('CONNECTED'));
      render(StateNotices);
      await ready();
      emitConflict(conflict('n1'));
      const toast = await screen.findByTestId('conflict-toast');
      expect(toast.querySelectorAll('a, input')).toHaveLength(0);
    });

    describe('timing', () => {
      afterEach(() => vi.useRealTimers());

      it('hides itself once the burst has been quiet', async () => {
        plugin(status('CONNECTED'));
        render(StateNotices);
        await ready();
        vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
        emitConflict(conflict('n1'));
        await vi.advanceTimersByTimeAsync(10);
        expect(screen.queryByTestId('conflict-toast')).toBeTruthy();

        await vi.advanceTimersByTimeAsync(TOAST_VISIBLE_MS + 50);

        expect(screen.queryByTestId('conflict-toast')).toBeNull();
      });
    });
  });
});
