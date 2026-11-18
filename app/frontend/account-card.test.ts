// The account card, one test per state, with the plugin mocked at the Tauri boundary: the
// invoke calls it makes and the `sync:status` events it listens to.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import AccountCard from './account-card.svelte';
import listWorkspacesReply from './fixtures/list-workspaces.json';
import { BIND_FAILURES, CONNECTING_HOLD_OFF_MS, SIGN_IN_EXPLANATION, SIGN_IN_NEEDS_SERVICE, SYNC_NO_ANSWER, SYNC_UNAVAILABLE_TEXT, type SyncStatus, type Workspace } from './account';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

let emit: (status: SyncStatus) => void = () => {};
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (_event: string, handler: (e: { payload: SyncStatus }) => void) => {
    emit = (payload) => handler({ payload });
    return () => {};
  })
}));

const P = 'plugin:nodespace-sync|';
const status = (state_name: string, extra: Partial<SyncStatus> = {}): SyncStatus => ({
  state: 0,
  state_name,
  detail: '',
  reason: 0,
  reason_name: 'REASON_UNSPECIFIED',
  user_email: '',
  ...extra
});
// The plugin's `list_workspaces` reply as the plugin crate's own test pins it (the same file),
// so the card is rendered from the real shape, not one this file made up.
const workspaces: Workspace[] = listWorkspacesReply;

/** Answers the plugin commands: `current` is the status read, `overrides` replace other commands. */
function plugin(current: SyncStatus | null, overrides: Record<string, () => unknown> = {}) {
  mockInvoke.mockImplementation(async (command: string) => {
    if (overrides[command]) return overrides[command]();
    switch (command) {
      case `${P}current_status`:
        return current;
      case `${P}subscribe_status`:
        return undefined;
      case `${P}list_workspaces`:
        return workspaces;
      case `${P}sign_in`:
        return 'attempt-1';
      default:
        return undefined;
    }
  });
}

const calls = (command: string) => mockInvoke.mock.calls.filter((c) => c[0] === `${P}${command}`);
const view = () => screen.getByTestId('sync-account-card').getAttribute('data-view');

describe('the Sync account card', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    emit = () => {};
  });

  it('signed out shows the local database, the explanation and a Sign in action, and no credential field', async () => {
    plugin(status('AUTH_REQUIRED', { detail: 'signed out' }));
    const { container } = render(AccountCard);

    await screen.findByTestId('account-signed-out');
    expect(screen.getByTestId('account-signed-out').textContent).toContain('local database');
    expect(screen.getByTestId('account-explanation').textContent).toBe(SIGN_IN_EXPLANATION);
    expect(SIGN_IN_EXPLANATION).toContain('owner or admin adds your email address in the app');
    expect(screen.getByRole('button', { name: 'Sign in' })).toBeTruthy();
    expect(container.querySelectorAll('input, textarea')).toHaveLength(0);
  });

  it('Sign in starts the browser sign-in through the plugin and shows the progress', async () => {
    plugin(status('AUTH_REQUIRED', { detail: 'signed out' }));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));

    await screen.findByTestId('account-signing-in');
    expect(calls('sign_in')).toHaveLength(1);
    // The call carries no arguments: no host, provider, email or password.
    expect(calls('sign_in')[0]).toEqual([`${P}sign_in`]);
    // The daemon repeating AUTH_REQUIRED while the browser is open does not end the wait.
    emit(status('AUTH_REQUIRED', { detail: 'no token — awaiting sign-in' }));
    await waitFor(() => expect(view()).toBe('signing-in'));
  });

  it('Cancel stops waiting and returns to the signed-out state', async () => {
    plugin(status('AUTH_REQUIRED', { detail: 'signed out' }));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));
    await fireEvent.click(await screen.findByRole('button', { name: 'Cancel' }));

    await screen.findByTestId('account-signed-out');
  });

  it('Cancel asks the daemon to cancel the sign-in, and only Cancel does', async () => {
    plugin(status('AUTH_REQUIRED', { detail: 'signed out' }));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));
    await screen.findByTestId('account-signing-in');
    expect(calls('cancel_sign_in')).toHaveLength(0);

    await fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));

    await screen.findByTestId('account-signed-out');
    expect(calls('cancel_sign_in')).toEqual([[`${P}cancel_sign_in`]]);
  });

  it('a Cancel the daemon refuses is reported while the card stops waiting', async () => {
    plugin(status('AUTH_REQUIRED'), {
      [`${P}cancel_sign_in`]: () => {
        throw 'CancelSignIn failed: the daemon is not running.';
      }
    });
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));
    await fireEvent.click(await screen.findByRole('button', { name: 'Cancel' }));

    await screen.findByTestId('account-signed-out');
    expect((await screen.findByTestId('account-action-error')).textContent).toContain('the daemon is not running');
  });

  it('Cancel works while the daemon reports the browser sign-in too', async () => {
    plugin(status('AUTH_REQUIRED'));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));
    emit(status('AUTHENTICATING', { detail: 'opening the browser to sign in' }));
    await fireEvent.click(await screen.findByRole('button', { name: 'Cancel' }));

    await screen.findByTestId('account-signed-out');
  });

  it('a sign-in the daemon could not start shows the reason with Try again, and the next try works', async () => {
    plugin(status('AUTH_REQUIRED'), {
      [`${P}sign_in`]: () => {
        throw 'InitiateOAuth failed: the sync host is not configured';
      }
    });
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));

    const failure = await screen.findByTestId('account-sign-in-failed');
    expect(failure.textContent).toContain('the sync host is not configured');
    expect(screen.getByRole('button', { name: 'Try again' })).toBeTruthy();

    plugin(status('AUTH_REQUIRED'));
    await fireEvent.click(screen.getByRole('button', { name: 'Try again' }));
    await screen.findByTestId('account-signing-in');
  });

  it('a browser sign-in that did not finish (closed browser, timeout, network) can be tried again', async () => {
    plugin(status('AUTH_REQUIRED'));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));
    await screen.findByTestId('account-signing-in');

    emit(status('ERROR', { detail: 'PKCE failed: the browser sign-in timed out', reason_name: 'SIGN_IN_FAILED' }));

    await screen.findByTestId('account-sign-in-failed');
    expect(screen.getByRole('button', { name: 'Try again' })).toBeTruthy();
    expect(screen.getByText(/local database is still in use/)).toBeTruthy();
  });

  it.each(Object.entries(BIND_FAILURES))('the %s bind failure shows its exact text and a retry', async (outcome, text) => {
    plugin(status('AUTH_REQUIRED'));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));
    await screen.findByTestId('account-signing-in');

    const reason_name = { uid_conflict: 'BIND_UID_CONFLICT', person_conflict: 'BIND_PERSON_CONFLICT', refused: 'BIND_REFUSED' }[outcome];
    emit(status('ERROR', { detail: text, reason_name }));

    const failure = await screen.findByTestId('account-bind-failed');
    expect(failure.textContent?.trim()).toBe(text);
    expect(failure.getAttribute('data-outcome')).toBe(outcome);
    expect(screen.getByRole('button', { name: 'Try again' })).toBeTruthy();
  });

  it('signed in shows the account, the workspace, the role and the status', async () => {
    plugin(status('CONNECTED', { user_email: 'me@example.com' }));
    render(AccountCard);

    await waitFor(() => expect(screen.getByTestId('account-workspace').textContent).toBe('Acme Inc'));
    expect(screen.getByTestId('account-email').textContent).toBe('me@example.com');
    expect(screen.getByTestId('account-role').textContent).toBe('Admin');
    expect(screen.getByTestId('account-status').textContent?.trim()).toBe('Connected');
  });

  it('names the workspace marked current when the person has identities in several', async () => {
    plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
      [`${P}list_workspaces`]: () => [...workspaces].reverse().map((w) => ({ ...w }))
    });
    render(AccountCard);

    await waitFor(() => expect(screen.getByTestId('account-workspace').textContent).toBe('Acme Inc'));
    expect(screen.getByTestId('account-role').textContent).toBe('Admin');
  });

  it('names no workspace when none is marked current', async () => {
    plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
      [`${P}list_workspaces`]: () => workspaces.map((w) => ({ ...w, current: false }))
    });
    render(AccountCard);

    await screen.findByTestId('account-email');
    await waitFor(() => expect(calls('list_workspaces')).toHaveLength(1));
    expect(screen.queryByTestId('account-workspace')).toBeNull();
  });

  it('keeps the last workspace rows when a later read fails while the session is down', async () => {
    let offline = false;
    plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
      [`${P}list_workspaces`]: () => {
        if (offline) throw 'cloud unreachable';
        return workspaces;
      }
    });
    render(AccountCard);
    await waitFor(() => expect(screen.getByTestId('account-workspace').textContent).toBe('Acme Inc'));

    offline = true;
    emit(status('CONNECTING', { user_email: 'me@example.com' }));
    await waitFor(() => expect(calls('list_workspaces')).toHaveLength(2));
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(screen.getByTestId('account-workspace').textContent).toBe('Acme Inc');
  });

  it('signed in still renders when the workspace cannot be read', async () => {
    plugin(status('SYNCING', { user_email: 'me@example.com' }), {
      [`${P}list_workspaces`]: () => {
        throw 'unknown command';
      }
    });
    render(AccountCard);

    await screen.findByTestId('account-email');
    await waitFor(() => expect(calls('list_workspaces')).toHaveLength(1));
    expect(screen.queryByTestId('account-workspace')).toBeNull();
    expect(screen.getByTestId('account-status').textContent?.trim()).toBe('Syncing');
  });

  describe('a person in two workspaces', () => {
    const two: Workspace[] = [
      { ...workspaces[0], database_id: 'db-acme', active: true },
      { ...workspaces[1], database_id: 'db-other', active: false }
    ];
    const rows = (overrides: Partial<Workspace>[] = []) => two.map((w, i) => ({ ...w, ...(overrides[i] ?? {}) }));

    it('shows the other workspace next to the current one', async () => {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }), { [`${P}list_workspaces`]: () => rows() });
      render(AccountCard);

      await waitFor(() => expect(screen.getByTestId('account-workspace').textContent).toBe('Acme Inc'));
      const list = await screen.findAllByTestId('account-workspace-row');
      expect(list).toHaveLength(1);
      expect(list[0].textContent).toContain('Other Co');
      expect(list[0].getAttribute('data-schema')).toBe('tenant_other');
    });

    it('Switch activates the database of that workspace and reads the workspaces again', async () => {
      let reads = 0;
      plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
        [`${P}list_workspaces`]: () => {
          reads += 1;
          return reads === 1 ? rows() : rows([{ current: false, active: false }, { current: true, active: true }]);
        }
      });
      render(AccountCard);
      await fireEvent.click(await screen.findByRole('button', { name: 'Switch' }));

      await waitFor(() => expect(calls('switch_workspace')).toHaveLength(1));
      expect(calls('switch_workspace')[0]).toEqual([`${P}switch_workspace`, { databaseId: 'db-other' }]);
      await waitFor(() => expect(screen.getByTestId('account-workspace').textContent).toBe('Other Co'));
      // The workspace left behind is now the one offered.
      expect(screen.getByTestId('account-workspace-row').textContent).toContain('Acme Inc');
    });

    it('a workspace with no database on this device is entered through the browser sign-in', async () => {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
        [`${P}list_workspaces`]: () => rows([{}, { database_id: '' }])
      });
      render(AccountCard);
      const row = await screen.findByTestId('account-workspace-row');
      expect(row.querySelector('button')?.textContent?.trim()).toBe('Sign in');
      await fireEvent.click(row.querySelector('button')!);

      await waitFor(() => expect(calls('sign_in')).toHaveLength(1));
      expect(calls('switch_workspace')).toHaveLength(0);
      // The first session keeps reporting while the browser is open: the card waits, with Cancel.
      await screen.findByTestId('account-signing-in');
      expect(screen.getByRole('button', { name: 'Cancel' })).toBeTruthy();
    });

    it('a workspace the person was removed from has no action', async () => {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
        [`${P}list_workspaces`]: () => rows([{}, { status: 'removed' }])
      });
      render(AccountCard);
      const row = await screen.findByTestId('account-workspace-row');

      expect(row.textContent).toContain('Removed');
      expect(row.querySelector('button')).toBeNull();
    });

    it('a refused switch is shown and the card stays where it was', async () => {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
        [`${P}list_workspaces`]: () => rows(),
        [`${P}switch_workspace`]: () => {
          throw 'unknown database db-other';
        }
      });
      render(AccountCard);
      await fireEvent.click(await screen.findByRole('button', { name: 'Switch' }));

      expect((await screen.findByTestId('account-action-error')).textContent).toContain('unknown database');
      expect(screen.getByTestId('account-workspace').textContent).toBe('Acme Inc');
    });

    it('shows no list for a person in one workspace', async () => {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }), { [`${P}list_workspaces`]: () => [rows()[0]] });
      render(AccountCard);

      await waitFor(() => expect(screen.getByTestId('account-workspace').textContent).toBe('Acme Inc'));
      expect(screen.queryByTestId('account-workspaces')).toBeNull();
    });
  });

  it('Sign in again appears after a rejected refresh, with the database still in use', async () => {
    plugin(status('AUTH_REQUIRED', { detail: 'refresh failed — awaiting re-sign-in', reason_name: 'SESSION_EXPIRED' }));
    render(AccountCard);

    const prompt = await screen.findByTestId('account-sign-in-again');
    expect(prompt.textContent).toContain('expired');
    expect(screen.getByText(/database keeps working on this device/)).toBeTruthy();
    // The person can also leave the workspace instead of signing in again.
    expect(screen.getByRole('button', { name: 'Sign out' })).toBeTruthy();
    await fireEvent.click(screen.getByRole('button', { name: 'Sign in again' }));
    await screen.findByTestId('account-signing-in');
    expect(calls('sign_in')).toHaveLength(1);
  });

  it('the live status events move the card: signed in, then signed out', async () => {
    plugin(status('AUTH_REQUIRED', { detail: 'signed out' }));
    render(AccountCard);
    await screen.findByTestId('account-signed-out');

    emit(status('CONNECTED', { user_email: 'me@example.com' }));
    await screen.findByTestId('account-email');
    emit(status('AUTH_REQUIRED', { detail: 'signed out' }));
    await screen.findByTestId('account-signed-out');
  });

  describe('a brief drop to Connecting', () => {
    afterEach(() => vi.useRealTimers());
    const shownStatus = () => screen.getByTestId('account-status').textContent?.trim();

    it('keeps the steady status for a moment, then shows Connecting if it lasts', async () => {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }));
      render(AccountCard);
      await screen.findByTestId('account-email');
      vi.useFakeTimers();
      emit(status('CONNECTING', { user_email: 'me@example.com' }));
      await vi.advanceTimersByTimeAsync(CONNECTING_HOLD_OFF_MS - 100);
      expect(shownStatus()).toBe('Connected');
      await vi.advanceTimersByTimeAsync(200);
      expect(shownStatus()).toBe('Connecting');
    });

    it('never shows Connecting when the session is back inside the wait', async () => {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }));
      render(AccountCard);
      await screen.findByTestId('account-email');
      vi.useFakeTimers();
      emit(status('CONNECTING', { user_email: 'me@example.com' }));
      await vi.advanceTimersByTimeAsync(300);
      emit(status('CONNECTED', { user_email: 'me@example.com' }));
      await vi.advanceTimersByTimeAsync(CONNECTING_HOLD_OFF_MS * 2);
      expect(shownStatus()).toBe('Connected');
    });

    it('shows the first Connecting of a card that was not steady at once', async () => {
      plugin(status('CONNECTING', { user_email: 'me@example.com' }));
      render(AccountCard);
      await screen.findByTestId('account-email');
      expect(shownStatus()).toBe('Connecting');
    });
  });

  it('Sign out calls the plugin and keeps the person on the card until the daemon reports', async () => {
    plugin(status('CONNECTED', { user_email: 'me@example.com' }));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign out' }));

    await waitFor(() => expect(calls('sign_out')).toHaveLength(1));
    expect(calls('sign_out_and_unbind')).toHaveLength(0);
  });

  it('Sign out and unbind asks first, then calls its own command', async () => {
    plugin(status('CONNECTED', { user_email: 'me@example.com' }));
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign out and unbind' }));

    expect(calls('sign_out_and_unbind')).toHaveLength(0);
    expect(screen.getByTestId('unbind-confirm-text').textContent?.replace(/\s+/g, ' ')).toContain('stay on this device');
    expect(screen.getByTestId('unbind-confirm-text').textContent).toContain('signed out of your other workspaces');
    await fireEvent.click(screen.getByRole('button', { name: 'Sign out and unbind' }));
    await waitFor(() => expect(calls('sign_out_and_unbind')).toHaveLength(1));
  });

  it('Sign out and unbind says how many unsent changes it will discard, and says nothing when there are none or the count cannot be read', async () => {
    const open = [{ state: 'pending' }, { state: 'needs_confirmation' }, { state: 'sending' }, { state: 'applied' }, { state: 'refused' }];
    plugin(status('CONNECTED', { user_email: 'me@example.com' }), { [`${P}list_intents`]: () => open });
    const first = render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign out and unbind' }));
    await waitFor(() => expect(screen.getByTestId('unbind-unsent').textContent).toBe('3 changes to the workspace have not been sent. Unbinding discards them: they will never be sent.'));
    first.unmount();
    cleanup();

    plugin(status('CONNECTED', { user_email: 'me@example.com' }), { [`${P}list_intents`]: () => [{ state: 'pending' }] });
    const second = render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign out and unbind' }));
    await waitFor(() => expect(screen.getByTestId('unbind-unsent').textContent).toContain('1 change to the workspace has not been sent.'));
    second.unmount();
    cleanup();

    for (const answer of [() => [{ state: 'applied' }], () => { throw 'no daemon'; }]) {
      plugin(status('CONNECTED', { user_email: 'me@example.com' }), { [`${P}list_intents`]: answer });
      const again = render(AccountCard);
      await fireEvent.click(await screen.findByRole('button', { name: 'Sign out and unbind' }));
      await screen.findByTestId('unbind-confirm');
      await new Promise((r) => setTimeout(r, 20));
      expect(screen.queryByTestId('unbind-unsent')).toBeNull();
      again.unmount();
      cleanup();
    }
  });

  it('a refused unbind is shown and nothing else happens', async () => {
    plugin(status('CONNECTED', { user_email: 'me@example.com' }), {
      [`${P}sign_out_and_unbind`]: () => {
        throw 'BindTenant (unbind) failed: registry locked';
      }
    });
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign out and unbind' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Sign out and unbind' }));

    expect((await screen.findByTestId('account-action-error')).textContent).toContain('registry locked');
  });

  it('a removed person gets Sign out and unbind as the action; the card shows no role and leaves the message to the notice', async () => {
    plugin(status('EVICTED', { user_email: 'me@example.com', detail: 'You have been removed from this workspace.', reason_name: 'REMOVED' }));
    render(AccountCard);

    await screen.findByTestId('account-status');
    expect(screen.queryByTestId('account-stopped-message')).toBeNull();
    expect(screen.queryByTestId('account-role')).toBeNull();
    expect(screen.getByTestId('account-status').textContent?.trim()).toBe('Removed from the workspace');
    // Plain sign out stays as the fallback when the unbind cannot run (the session is dead).
    expect(screen.getByRole('button', { name: 'Sign out' })).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Sign out and unbind' })).toBeTruthy();
  });

  it('reports a daemon that is not reachable without hiding the local database', async () => {
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(AccountCard);

    expect((await screen.findByTestId('account-unavailable')).textContent?.trim()).toBe(SYNC_UNAVAILABLE_TEXT);
    expect(screen.getByTestId('account-unavailable-detail').textContent).toContain('not connected');
    // Never a dead end: Sign in and Try again are offered.
    expect((screen.getByRole('button', { name: 'Sign in' }) as HTMLButtonElement).disabled).toBe(false);
    expect((screen.getByRole('button', { name: 'Try again' }) as HTMLButtonElement).disabled).toBe(false);
  });

  it('unavailable, then the daemon is connected: the card turns into the signed-out card by itself', async () => {
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(AccountCard);
    await screen.findByTestId('account-unavailable');

    emit(status('AUTH_REQUIRED'));

    await waitFor(() => expect(view()).toBe('signed-out'));
    expect(screen.getByRole('button', { name: 'Sign in' })).toBeTruthy();
  });

  it('Try again reads the status again and shows the signed-out card once the service answers', async () => {
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(AccountCard);
    await screen.findByTestId('account-unavailable');
    plugin(status('AUTH_REQUIRED'));

    await fireEvent.click(screen.getByRole('button', { name: 'Try again' }));

    await waitFor(() => expect(view()).toBe('signed-out'));
    expect(calls('sign_in')).toHaveLength(0);
  });

  it('Sign in from the unavailable card starts the sign-in once the service answers', async () => {
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(AccountCard);
    await screen.findByTestId('account-unavailable');
    plugin(status('AUTH_REQUIRED'));

    await fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));

    await waitFor(() => expect(calls('sign_in')).toHaveLength(1));
    await waitFor(() => expect(view()).toBe('signing-in'));
  });

  it('Sign in while the service still does not answer says so and starts nothing', async () => {
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(AccountCard);
    await screen.findByTestId('account-unavailable');

    await fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));

    expect((await screen.findByTestId('account-service-note')).textContent).toBe(SIGN_IN_NEEDS_SERVICE);
    expect(calls('sign_in')).toHaveLength(0);
    expect(view()).toBe('unavailable');

    // The service answers afterwards (an event): the note goes with the unavailable view.
    emit(status('AUTH_REQUIRED'));
    await waitFor(() => expect(view()).toBe('signed-out'));
    expect(screen.queryByTestId('account-service-note')).toBeNull();
    expect(screen.queryByText(SIGN_IN_NEEDS_SERVICE)).toBeNull();
    // Lost again later: the old note does not come back with the unavailable view.
    emit(status('DISCONNECTED', { detail: 'status stream ended' }));
    await waitFor(() => expect(view()).toBe('unavailable'));
    expect(screen.queryByTestId('account-service-note')).toBeNull();
  });

  it('Sign in from the unavailable card starts nothing when the answer is that the person is signed in', async () => {
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(AccountCard);
    await screen.findByTestId('account-unavailable');
    plugin(status('CONNECTED', { user_email: 'me@example.com' }));

    await fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));

    await waitFor(() => expect(view()).toBe('signed-in'));
    expect(calls('sign_in')).toHaveLength(0);
  });

  it('an event during the re-read wins even when the read itself fails or comes back empty', async () => {
    for (const ending of ['fails', 'empty'] as const) {
      cleanup();
      mockInvoke.mockReset();
      mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
      render(AccountCard);
      await screen.findByTestId('account-unavailable');
      let finishRead: () => void = () => {};
      plugin(null, {
        [`${P}current_status`]: () =>
          new Promise((resolve, reject) => (finishRead = () => (ending === 'fails' ? reject('WatchSyncStatus failed: unavailable') : resolve(null))))
      });
      await fireEvent.click(screen.getByRole('button', { name: 'Try again' }));
      emit(status('AUTH_REQUIRED'));
      await waitFor(() => expect(view()).toBe('signed-out'));
      finishRead();
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(view()).toBe('signed-out');
    }
  });

  it('a read with no status is no answer: Sign in says so and starts nothing', async () => {
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(AccountCard);
    await screen.findByTestId('account-unavailable');
    plugin(null);

    await fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));

    expect((await screen.findByTestId('account-service-note')).textContent).toBe(SIGN_IN_NEEDS_SERVICE);
    expect(screen.getByTestId('account-unavailable-detail').textContent).toBe(SYNC_NO_ANSWER);
    expect(calls('sign_in')).toHaveLength(0);
  });

  it('an event that arrives while the first read is in flight is not overwritten by the older read', async () => {
    let resolveRead: (s: SyncStatus) => void = () => {};
    plugin(null, { [`${P}current_status`]: () => new Promise((resolve) => (resolveRead = resolve as typeof resolveRead)) });
    render(AccountCard);
    await waitFor(() => expect(calls('current_status')).toHaveLength(1));

    emit(status('CONNECTED', { user_email: 'me@example.com' }));
    await waitFor(() => expect(view()).toBe('signed-in'));
    resolveRead(status('AUTH_REQUIRED', { detail: 'signed out' }));

    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(view()).toBe('signed-in');
  });

  it('subscribes to the status stream once on mount', async () => {
    plugin(status('AUTH_REQUIRED'));
    render(AccountCard);
    await screen.findByTestId('account-signed-out');

    expect(calls('subscribe_status')).toHaveLength(1);
  });
});
