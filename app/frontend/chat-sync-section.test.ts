// The Sync AI chats section: off shows the count and asks before anything is sent; on can be
// turned off; a refusal is shown as the daemon said it; with no session it renders nothing. The
// plugin is mocked at the Tauri boundary, so nothing is ever sent.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import ChatSyncSection from './chat-sync-section.svelte';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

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
  });

  it('renders nothing when there is no signed-in workspace to read the setting from', async () => {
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

  it('Cancel closes the confirmation without sending anything', async () => {
    daemon(reply('off'));
    render(ChatSyncSection);
    await fireEvent.click(await screen.findByRole('button', { name: 'Turn on' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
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
    daemon(reply('off', 3), () => new Error('confirm the upload of 4 chats before turning on Sync AI chats'));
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
});
