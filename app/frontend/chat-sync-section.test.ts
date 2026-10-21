// The Sync AI chats section: off shows the count and asks before anything is sent; on can be
// turned off; a refusal is shown as the daemon said it; with no session it renders nothing. The
// plugin is mocked at the Tauri boundary, so nothing is ever sent.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import ChatSyncSection from './chat-sync-section.svelte';
import type { SyncStatus } from './account';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const noEmit = () => {};
let emit: (status: SyncStatus) => void = noEmit;
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (_event: string, handler: (e: { payload: SyncStatus }) => void) => {
    emit = (payload) => handler({ payload });
    return () => {};
  })
}));

const CONNECTED_A: SyncStatus = { state: 6, state_name: 'CONNECTED', detail: '', user_email: 'a@acme.test', reason: 0, reason_name: 'REASON_UNSPECIFIED' };
const GET = 'plugin:nodespace-sync|get_chat_sync';
const SET = 'plugin:nodespace-sync|set_chat_sync';
const reply = (value: string, upload_count = 2) => ({ value, upload_count, private_collection_ready: true, workspace_name: 'Acme' });
const sets = () => mockInvoke.mock.calls.filter((c) => c[0] === SET);

function daemon(initial: ReturnType<typeof reply>, onSet?: (args: { enabled: boolean; confirmedUploadCount: number }) => unknown) {
  let current = initial;
  mockInvoke.mockImplementation(async (command: string, args?: { enabled: boolean; confirmedUploadCount: number }) => {
    if (command === GET) return current;
    if (command === SET && args) {
      const answer = onSet ? onSet(args) : reply(args.enabled ? 'on' : 'off', current.upload_count);
      if (answer instanceof Error) throw answer.message;
      current = answer as typeof current;
      return answer;
    }
    throw new Error(`unexpected command ${command}`);
  });
}

describe('the Sync AI chats section', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    emit = noEmit;
  });

  it('renders nothing when there is no signed-in workspace', async () => {
    mockInvoke.mockRejectedValue('the AI chat setting is available while you are signed in to a workspace');
    render(ChatSyncSection);
    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith(GET));
    expect(screen.queryByTestId('chat-sync')).toBeNull();
  });

  it('renders nothing for a reply it does not understand', async () => {
    mockInvoke.mockResolvedValue({ state: 6, state_name: 'CONNECTED' });
    render(ChatSyncSection);
    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith(GET));
    expect(screen.queryByTestId('chat-sync')).toBeNull();
  });

  it('shows off, and Turn on opens the confirmation with the count and sends nothing', async () => {
    daemon(reply('off', 3));
    render(ChatSyncSection);
    expect((await screen.findByTestId('chat-sync-text')).textContent).toContain('stay on this Mac');
    await fireEvent.click(screen.getByRole('button', { name: 'Turn on' }));

    expect(screen.getByTestId('chat-sync-upload').textContent).toContain('3 chats on this Mac will be uploaded');
    expect(sets()).toHaveLength(0);
  });

  it('does not open the confirmation while the private collection is not ready', async () => {
    daemon({ ...reply('off', 3), private_collection_ready: false });
    render(ChatSyncSection);
    await screen.findByTestId('chat-sync-text');
    await fireEvent.click(screen.getByRole('button', { name: 'Turn on' }));

    expect((await screen.findByTestId('chat-sync-failed')).textContent).toContain('not ready');
    expect(screen.queryByTestId('chat-sync-confirm')).toBeNull();
    expect(sets()).toHaveLength(0);
  });

  it('Cancel closes the confirmation without sending anything', async () => {
    daemon(reply('off'));
    render(ChatSyncSection);
    await fireEvent.click(await screen.findByRole('button', { name: 'Turn on' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(screen.queryByTestId('chat-sync-confirm')).toBeNull();
    expect(sets()).toHaveLength(0);
  });

  it('Escape closes the confirmation like Cancel, without sending anything', async () => {
    daemon(reply('off'));
    render(ChatSyncSection);
    await fireEvent.click(await screen.findByRole('button', { name: 'Turn on' }));
    expect(screen.queryByTestId('chat-sync-confirm')).not.toBeNull();
    await fireEvent.keyDown(window, { key: 'Enter' });
    expect(screen.queryByTestId('chat-sync-confirm')).not.toBeNull();
    await fireEvent.keyDown(window, { key: 'Escape' });
    expect(screen.queryByTestId('chat-sync-confirm')).toBeNull();
    expect(sets()).toHaveLength(0);
  });

  it('Upload and turn on sends the shown count once and shows the setting on', async () => {
    daemon(reply('off', 3));
    render(ChatSyncSection);
    await fireEvent.click(await screen.findByRole('button', { name: 'Turn on' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Upload and turn on' }));

    await waitFor(() => expect(screen.getByTestId('chat-sync').getAttribute('data-value')).toBe('on'));
    expect(sets()).toEqual([[SET, { enabled: true, confirmedUploadCount: 3 }]]);
    expect(screen.getByRole('button', { name: 'Turn off' })).toBeTruthy();
  });

  it('a refusal keeps the setting off, shows the daemon\'s message and reads the numbers again', async () => {
    let calls = 0;
    mockInvoke.mockImplementation(async (command: string) => {
      if (command === GET) return reply('off', ++calls === 1 ? 3 : 4);
      throw 'confirm the upload of 4 chats before turning on Sync AI chats';
    });
    render(ChatSyncSection);
    await fireEvent.click(await screen.findByRole('button', { name: 'Turn on' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Upload and turn on' }));

    expect((await screen.findByTestId('chat-sync-failed')).textContent).toContain('confirm the upload of 4 chats');
    expect(screen.getByTestId('chat-sync').getAttribute('data-value')).toBe('off');
    await fireEvent.click(screen.getByRole('button', { name: 'Turn on' }));
    expect(screen.getByTestId('chat-sync-upload').textContent).toContain('4 chats');
  });

  it('shows on, says nothing is deleted when turning off, and Turn off sends off', async () => {
    daemon(reply('on', 0));
    render(ChatSyncSection);
    expect((await screen.findByTestId('chat-sync-text')).textContent).toContain('only you can read them');
    await fireEvent.click(screen.getByRole('button', { name: 'Turn off' }));
    await waitFor(() => expect(screen.getByTestId('chat-sync').getAttribute('data-value')).toBe('off'));
    expect(sets()).toEqual([[SET, { enabled: false, confirmedUploadCount: 0 }]]);
  });

  it('shows an unread setting as such, with no way to turn it on', async () => {
    daemon(reply('unread'));
    render(ChatSyncSection);
    expect((await screen.findByTestId('chat-sync-text')).textContent).toContain('could not be read');
    expect(screen.queryByRole('button', { name: 'Turn on' })).toBeNull();
    expect(sets()).toHaveLength(0);
  });

  it('appears when a sign-in finishes after the section was shown, and goes when the session ends', async () => {
    let session = false;
    mockInvoke.mockImplementation(async (command: string) => {
      if (command === GET) {
        if (!session) throw 'the AI chat setting is available while you are signed in to a workspace';
        return reply('off', 2);
      }
      throw new Error(`unexpected command ${command}`);
    });
    render(ChatSyncSection);
    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith(GET));
    await waitFor(() => expect(emit).not.toBe(noEmit));
    expect(screen.queryByTestId('chat-sync')).toBeNull();

    session = true;
    emit({ ...CONNECTED_A });
    expect(await screen.findByTestId('chat-sync')).toBeTruthy();

    session = false;
    emit({ state: 1, state_name: 'AUTH_REQUIRED', detail: '', user_email: '', reason: 0, reason_name: 'REASON_UNSPECIFIED' });
    await waitFor(() => expect(screen.queryByTestId('chat-sync')).toBeNull());
  });

  it('does not read again for a status report that changes neither the person nor whether they are signed in', async () => {
    daemon(reply('off'));
    render(ChatSyncSection);
    await screen.findByTestId('chat-sync');
    await waitFor(() => expect(emit).not.toBe(noEmit));
    const status = CONNECTED_A;
    emit(status);
    await waitFor(() => expect(mockInvoke.mock.calls.filter((c) => c[0] === GET)).toHaveLength(2));
    emit({ ...status, detail: 'still connected' });
    emit({ ...status, state: 5, state_name: 'SYNCING' });
    emit(status);
    await new Promise((r) => setTimeout(r, 30));
    expect(mockInvoke.mock.calls.filter((c) => c[0] === GET)).toHaveLength(2);
  });

  it('appears when the first-sync confirmation ends for the same person', async () => {
    let confirmed = false;
    mockInvoke.mockImplementation(async (command: string) => {
      if (command === GET) {
        if (!confirmed) throw 'the AI chat setting is available while you are signed in to a workspace';
        return reply('off', 2);
      }
      throw new Error(`unexpected command ${command}`);
    });
    render(ChatSyncSection);
    await waitFor(() => expect(emit).not.toBe(noEmit));
    const pending: SyncStatus = { ...CONNECTED_A, state: 7, state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION' };
    emit(pending);
    await waitFor(() => expect(mockInvoke.mock.calls.filter((c) => c[0] === GET)).toHaveLength(2));
    expect(screen.queryByTestId('chat-sync')).toBeNull();

    confirmed = true;
    emit({ ...CONNECTED_A, state: 5, state_name: 'SYNCING' });
    expect(await screen.findByTestId('chat-sync')).toBeTruthy();
  });

  it('reads again when the status returns to connected after a problem, for the same person', async () => {
    daemon(reply('off'));
    render(ChatSyncSection);
    await screen.findByTestId('chat-sync');
    await waitFor(() => expect(emit).not.toBe(noEmit));
    emit(CONNECTED_A);
    await waitFor(() => expect(mockInvoke.mock.calls.filter((c) => c[0] === GET)).toHaveLength(2));
    emit({ ...CONNECTED_A, state: 3, state_name: 'CONNECTING' });
    await new Promise((r) => setTimeout(r, 30));
    expect(mockInvoke.mock.calls.filter((c) => c[0] === GET)).toHaveLength(2);
    emit(CONNECTED_A);
    await waitFor(() => expect(mockInvoke.mock.calls.filter((c) => c[0] === GET)).toHaveLength(3));
  });

  it('goes away when the member is removed or suspended, and comes back when they are admitted again', async () => {
    // The daemon still answers the read here, as it may in the moment after a removal: the section must hide anyway.
    daemon(reply('off'));
    render(ChatSyncSection);
    await screen.findByTestId('chat-sync');
    await waitFor(() => expect(emit).not.toBe(noEmit));
    for (const [state, state_name] of [[8, 'EVICTED'], [9, 'SUBSCRIPTION_EXPIRED']] as const) {
      emit({ ...CONNECTED_A });
      await screen.findByTestId('chat-sync');
      emit({ ...CONNECTED_A, state, state_name });
      await waitFor(() => expect(screen.queryByTestId('chat-sync')).toBeNull());
      await new Promise((r) => setTimeout(r, 30));
      expect(screen.queryByTestId('chat-sync')).toBeNull();
    }
    emit({ ...CONNECTED_A });
    expect(await screen.findByTestId('chat-sync')).toBeTruthy();
  });

  it('a turn on or off still in flight when the member is removed does not bring the card back, whether it succeeds or is refused', async () => {
    for (const outcome of ['succeeds', 'is refused'] as const) {
      for (const start of ['on', 'off'] as const) {
        cleanup();
        mockInvoke.mockReset();
        emit = noEmit;
        let settle: (answer: unknown) => void = () => {};
        const pending = new Promise((resolve) => (settle = resolve));
        mockInvoke.mockImplementation(async (command: string) => {
          if (command === GET) return reply(start, 3);
          if (command === SET) return pending;
          throw new Error(`unexpected command ${command}`);
        });
        render(ChatSyncSection);
        if (start === 'off') {
          await fireEvent.click(await screen.findByRole('button', { name: 'Turn on' }));
          await fireEvent.click(screen.getByRole('button', { name: 'Upload and turn on' }));
        } else {
          await fireEvent.click(await screen.findByRole('button', { name: 'Turn off' }));
        }
        await waitFor(() => expect(sets()).toHaveLength(1));
        await waitFor(() => expect(emit).not.toBe(noEmit));
        const reads = mockInvoke.mock.calls.filter((c) => c[0] === GET).length;
        emit({ ...CONNECTED_A, state: 8, state_name: 'EVICTED' });
        await waitFor(() => expect(screen.queryByTestId('chat-sync')).toBeNull());
        settle(outcome === 'succeeds' ? reply(start === 'off' ? 'on' : 'off', 3) : Promise.reject('refused'));
        await new Promise((r) => setTimeout(r, 40));
        expect([start, outcome, screen.queryByTestId('chat-sync')]).toEqual([start, outcome, null]);
        // a refusal must not read the setting again either: the person is out of the workspace
        expect(mockInvoke.mock.calls.filter((c) => c[0] === GET)).toHaveLength(reads);
      }
    }
  });
});
