// The first-sync confirmation dialog, with the plugin mocked at the Tauri boundary.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import FirstSyncDialog from './first-sync-dialog.svelte';
import AccountCard from './account-card.svelte';
import type { SyncStatus } from './account';
import { FIRST_SYNC_NOT_NOW_NOTE } from './workspace-state';
import { installFakeMutationObserver } from './fixtures/fake-mutation-observer';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));
let emit: (status: SyncStatus) => void = () => {};
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (_e: string, handler: (e: { payload: SyncStatus }) => void) => {
    emit = (payload) => handler({ payload });
    return () => {};
  })
}));

const P = 'plugin:nodespace-sync|';
const status = (state_name: string, extra: Partial<SyncStatus> = {}): SyncStatus => ({ state: 0, state_name, detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: 'me@example.com', ...extra });
const awaiting = (name = 'Acme Inc', count = 2431) => status('AWAITING_FIRST_SYNC_CONFIRMATION', { first_sync: { workspace_name: name, node_count: count } });
const awaitingOwner = (details = { first_name: '', last_name: '', email: 'me@example.com' }) =>
  status('AWAITING_FIRST_SYNC_CONFIRMATION', { first_sync: { workspace_name: 'Acme Inc', node_count: 5, owner_details: details } });
const type = (label: string, value: string) => fireEvent.input(screen.getByLabelText(label), { target: { value } });

function plugin(current: SyncStatus | null, overrides: Record<string, () => unknown> = {}) {
  mockInvoke.mockImplementation(async (command: string) => {
    if (overrides[command]) return overrides[command]();
    return command === `${P}current_status` ? current : undefined;
  });
}
const calls = (command: string) => mockInvoke.mock.calls.filter((c) => c[0] === `${P}${command}`);
const settle = () => new Promise((resolve) => setTimeout(resolve, 50));

describe('the first-sync confirmation dialog', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    emit = () => {};
  });

  it('shows the workspace name and the node count the daemon reported, and no credential field', async () => {
    plugin(awaiting('Acme Inc', 2431));
    render(FirstSyncDialog);

    const text = (await screen.findByTestId('first-sync-description')).textContent ?? '';
    expect(text).toContain('"Acme Inc"');
    expect(text).toContain('2,431 nodes');
    expect(screen.getByTestId('first-sync-not-now-note').textContent).toBe(FIRST_SYNC_NOT_NOW_NOTE);
    expect(document.querySelectorAll('input, textarea')).toHaveLength(0);
    expect(screen.getByRole('button', { name: 'Confirm and start syncing' })).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Not now' })).toBeTruthy();
  });

  describe('when the owner publishes the database they have', () => {
    it('asks for first name, last name and email, prefilled, and Confirm waits for all three', async () => {
      plugin(awaitingOwner({ first_name: '', last_name: '', email: 'me@example.com' }));
      render(FirstSyncDialog);

      await screen.findByTestId('first-sync-owner-form');
      expect((screen.getByLabelText('Email') as HTMLInputElement).value).toBe('me@example.com');
      expect((screen.getByLabelText('First name') as HTMLInputElement).value).toBe('');
      const confirmButton = () => screen.getByRole('button', { name: 'Confirm and start syncing' }) as HTMLButtonElement;
      expect(confirmButton().disabled).toBe(true);
      await fireEvent.click(confirmButton());
      expect(calls('confirm_first_sync')).toHaveLength(0);

      await type('First name', 'Ada');
      expect(confirmButton().disabled).toBe(true);
      await type('Last name', 'Example');
      await waitFor(() => expect(confirmButton().disabled).toBe(false));
      await type('Email', 'not-an-address');
      await waitFor(() => expect(confirmButton().disabled).toBe(true));
    });

    it('sends the typed details with the confirmation', async () => {
      plugin(awaitingOwner({ first_name: 'Ada', last_name: '', email: 'me@example.com' }));
      render(FirstSyncDialog);
      await screen.findByTestId('first-sync-owner-form');
      await type('Last name', ' Example ');
      await fireEvent.click(screen.getByRole('button', { name: 'Confirm and start syncing' }));

      await waitFor(() => expect(calls('confirm_first_sync')).toHaveLength(1));
      expect(calls('confirm_first_sync')[0][1]).toEqual({
        ownerDetails: { first_name: 'Ada', last_name: 'Example', email: 'me@example.com' }
      });
    });

    it('keeps what was typed when the daemon repeats its waiting status', async () => {
      plugin(awaitingOwner());
      render(FirstSyncDialog);
      await screen.findByTestId('first-sync-owner-form');
      await type('First name', 'Ada');
      emit(awaitingOwner());
      await settle();
      expect((screen.getByLabelText('First name') as HTMLInputElement).value).toBe('Ada');
    });

    it('Not now sends nothing', async () => {
      plugin(awaitingOwner());
      render(FirstSyncDialog);
      await screen.findByTestId('first-sync-owner-form');
      await type('First name', 'Ada');
      await fireEvent.click(screen.getByRole('button', { name: 'Not now' }));

      await waitFor(() => expect(screen.queryByTestId('first-sync-dialog')).toBeNull());
      expect(calls('confirm_first_sync')).toHaveLength(0);
    });
  });

  it('shows the count of the status it is given, not a fixed one', async () => {
    plugin(awaiting('Other', 1));
    render(FirstSyncDialog);
    expect((await screen.findByTestId('first-sync-description')).textContent).toContain('1 node of your own content');
  });

  it('Confirm calls the plugin once and closes the dialog', async () => {
    plugin(awaiting());
    render(FirstSyncDialog);
    await fireEvent.click(await screen.findByRole('button', { name: 'Confirm and start syncing' }));

    await waitFor(() => expect(calls('confirm_first_sync')).toHaveLength(1));
    await waitFor(() => expect(screen.queryByTestId('first-sync-dialog')).toBeNull());
    // The daemon repeating its waiting status before it moves on does not bring the dialog back.
    emit(awaiting());
    await settle();
    expect(screen.queryByTestId('first-sync-dialog')).toBeNull();
  });

  it('a second click while the confirmation is going does not send a second one', async () => {
    plugin(awaiting(), { [`${P}confirm_first_sync`]: () => new Promise(() => {}) });
    render(FirstSyncDialog);
    const button = await screen.findByRole('button', { name: 'Confirm and start syncing' });
    await fireEvent.click(button);
    await fireEvent.click(button);

    expect(calls('confirm_first_sync')).toHaveLength(1);
    expect(screen.getByRole('button', { name: 'Confirming…' })).toBeTruthy();
  });

  it('a refused confirmation keeps the dialog open with the reason and allows another try', async () => {
    let fail = true;
    plugin(awaiting(), {
      [`${P}confirm_first_sync`]: () => {
        if (fail) throw 'ConfirmFirstSync failed: not ready';
        return undefined;
      }
    });
    render(FirstSyncDialog);
    await fireEvent.click(await screen.findByRole('button', { name: 'Confirm and start syncing' }));

    expect((await screen.findByTestId('first-sync-error')).textContent).toContain('not ready');
    fail = false;
    await fireEvent.click(screen.getByRole('button', { name: 'Confirm and start syncing' }));
    await waitFor(() => expect(screen.queryByTestId('first-sync-dialog')).toBeNull());
    expect(calls('confirm_first_sync')).toHaveLength(2);
  });

  it('Not now closes the dialog, shares nothing and calls nothing', async () => {
    plugin(awaiting());
    render(FirstSyncDialog);
    await fireEvent.click(await screen.findByRole('button', { name: 'Not now' }));

    await waitFor(() => expect(screen.queryByTestId('first-sync-dialog')).toBeNull());
    expect(calls('confirm_first_sync')).toHaveLength(0);
    emit(awaiting('Acme Inc', 2500));
    await settle();
    expect(screen.queryByTestId('first-sync-dialog')).toBeNull();
  });

  it('opens when the wait begins after launch, and closes when the daemon moves on', async () => {
    plugin(status('CONNECTING'));
    render(FirstSyncDialog);
    await settle();
    expect(screen.queryByTestId('first-sync-dialog')).toBeNull();

    emit(awaiting());
    expect(await screen.findByTestId('first-sync-dialog')).toBeTruthy();

    emit(status('SYNCING'));
    await waitFor(() => expect(screen.queryByTestId('first-sync-dialog')).toBeNull());
  });

  it('a status event that arrives while the first read is in flight is newer than the read', async () => {
    let answer: (s: SyncStatus) => void = () => {};
    plugin(null, { [`${P}current_status`]: () => new Promise<SyncStatus>((resolve) => (answer = resolve)) });
    render(FirstSyncDialog);
    await waitFor(() => expect(calls('current_status')).toHaveLength(1));

    emit(status('SYNCING'));
    answer(awaiting());
    await settle();

    expect(screen.queryByTestId('first-sync-dialog')).toBeNull();
  });

  it('is not shown for any other state', async () => {
    plugin(status('CONNECTED'));
    render(FirstSyncDialog);
    await settle();
    expect(screen.queryByTestId('first-sync-dialog')).toBeNull();
  });

  it('the account card brings it back after Not now', async () => {
    plugin(awaiting());
    render(FirstSyncDialog);
    render(AccountCard);
    await fireEvent.click(await screen.findByRole('button', { name: 'Not now' }));
    await waitFor(() => expect(screen.queryByTestId('first-sync-dialog')).toBeNull());

    await fireEvent.click(await screen.findByRole('button', { name: 'Review and confirm' }));

    expect(await screen.findByTestId('first-sync-dialog')).toBeTruthy();
    expect(calls('confirm_first_sync')).toHaveLength(0);
  });
});

describe('the first-sync confirmation next to another modal (core\'s first-launch wizard)', () => {
  let observer: ReturnType<typeof installFakeMutationObserver>;
  beforeEach(() => {
    cleanup();
    document.body.innerHTML = '';
    mockInvoke.mockReset();
    emit = () => {};
    observer = installFakeMutationObserver();
  });
  afterEach(() => {
    cleanup();
    observer.restore();
  });

  function wizard(): HTMLElement {
    const modal = document.createElement('div');
    modal.setAttribute('role', 'dialog');
    modal.setAttribute('aria-modal', 'true');
    document.body.appendChild(modal);
    return modal;
  }

  it('waits while the other modal is open and opens, still unanswered, once it is gone', async () => {
    const other = wizard();
    plugin(awaiting());
    render(FirstSyncDialog);
    await settle();
    expect(screen.queryByTestId('first-sync-dialog')).toBeNull();

    other.remove();
    observer.deliver();

    expect(await screen.findByTestId('first-sync-dialog')).toBeTruthy();
    expect(screen.getByTestId('first-sync-dialog').hasAttribute('data-sync-chrome-modal')).toBe(true);
    expect(calls('confirm_first_sync')).toHaveLength(0);
  });

  it('steps aside for a modal that opens over it and comes back without a Not now', async () => {
    plugin(awaiting());
    render(FirstSyncDialog);
    expect(await screen.findByTestId('first-sync-dialog')).toBeTruthy();

    const other = wizard();
    observer.deliver();
    await waitFor(() => expect(screen.queryByTestId('first-sync-dialog')).toBeNull());

    other.remove();
    observer.deliver();
    expect(await screen.findByTestId('first-sync-dialog')).toBeTruthy();
    expect(calls('confirm_first_sync')).toHaveLength(0);
  });
});
