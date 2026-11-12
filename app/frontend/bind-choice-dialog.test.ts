// The bind choice dialog (ADR-106), with the plugin mocked at the Tauri boundary.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import BindChoiceDialog from './bind-choice-dialog.svelte';
import type { SyncStatus } from './account';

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
const status = (state_name: string, extra: Partial<SyncStatus> = {}): SyncStatus => ({ state: 0, state_name, detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: '', ...extra });
const awaiting = (owner: boolean, name = 'Acme Inc', current = 'My notes') =>
  status('AWAITING_BIND_CHOICE', { bind_choice: { workspace_name: name, owner_first_bind: owner, current_database_name: current } });

function plugin(current: SyncStatus | null, overrides: Record<string, () => unknown> = {}) {
  mockInvoke.mockImplementation(async (command: string) => {
    if (overrides[command]) return overrides[command]();
    return command === `${P}current_status` ? current : undefined;
  });
}
const calls = (command: string) => mockInvoke.mock.calls.filter((c) => c[0] === `${P}${command}`);
const settle = () => new Promise((resolve) => setTimeout(resolve, 50));

describe('the bind choice dialog', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    emit = () => {};
  });

  it('for a person who joins names the workspace, says the current database is kept, and offers only a new database', async () => {
    plugin(awaiting(false));
    render(BindChoiceDialog);

    const text = (await screen.findByTestId('bind-choice-description')).textContent ?? '';
    expect(text).toContain('"Acme Inc"');
    expect(text).toContain('new, empty database');
    const kept = screen.getByTestId('bind-choice-kept-note').textContent ?? '';
    expect(kept).toContain('"My notes"');
    expect(kept).toContain('kept as it is');
    expect(screen.getByRole('button', { name: 'Create a new database' })).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Use my current database' })).toBeNull();
  });

  it("at the owner's first bind also offers to bind the database they have", async () => {
    plugin(awaiting(true));
    render(BindChoiceDialog);

    expect(await screen.findByRole('button', { name: 'Use my current database' })).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Create a new database' })).toBeTruthy();
  });

  it('creating a database sends start_fresh once; using the current one sends use_current', async () => {
    plugin(awaiting(true));
    render(BindChoiceDialog);
    await fireEvent.click(await screen.findByRole('button', { name: 'Create a new database' }));
    await waitFor(() => expect(calls('confirm_bind')).toHaveLength(1));
    expect(calls('confirm_bind')[0][1]).toEqual({ choice: 'start_fresh' });
    await waitFor(() => expect(screen.queryByTestId('bind-choice-dialog')).toBeNull());

    cleanup();
    mockInvoke.mockReset();
    plugin(awaiting(true));
    render(BindChoiceDialog);
    await fireEvent.click(await screen.findByRole('button', { name: 'Use my current database' }));
    await waitFor(() => expect(calls('confirm_bind')).toHaveLength(1));
    expect(calls('confirm_bind')[0][1]).toEqual({ choice: 'use_current' });
  });

  it('Not now answers nothing: no call is made', async () => {
    plugin(awaiting(false));
    render(BindChoiceDialog);
    await fireEvent.click(await screen.findByRole('button', { name: 'Not now' }));

    await waitFor(() => expect(screen.queryByTestId('bind-choice-dialog')).toBeNull());
    expect(calls('confirm_bind')).toHaveLength(0);
    expect(calls('cancel_sign_in')).toHaveLength(0);
  });

  it('a refused answer keeps the dialog open with the reason', async () => {
    plugin(awaiting(false), {
      [`${P}confirm_bind`]: () => {
        throw 'ConfirmBind failed: could not bind';
      }
    });
    render(BindChoiceDialog);
    await fireEvent.click(await screen.findByRole('button', { name: 'Create a new database' }));

    expect((await screen.findByTestId('bind-choice-error')).textContent).toContain('could not bind');
    expect(screen.getByTestId('bind-choice-dialog')).toBeTruthy();
  });

  it('is shown only while the daemon waits for the choice', async () => {
    plugin(status('CONNECTED'));
    render(BindChoiceDialog);
    await settle();
    expect(screen.queryByTestId('bind-choice-dialog')).toBeNull();

    emit(awaiting(false));
    expect(await screen.findByTestId('bind-choice-dialog')).toBeTruthy();
    emit(status('DISCONNECTED'));
    await waitFor(() => expect(screen.queryByTestId('bind-choice-dialog')).toBeNull());
  });
});
