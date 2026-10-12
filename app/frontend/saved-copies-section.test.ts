// The Saved copies section: it lists the journal's records with their words, date and text,
// appears for a signed-out person, hides when there is nothing, reads again when the daemon
// announces a new record, and copies a text to the clipboard. The plugin is mocked at the Tauri
// boundary, so nothing is ever sent.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import SavedCopiesSection from './saved-copies-section.svelte';
import type { SavedCopy } from './saved-copies';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const handlers = new Map<string, (e: { payload: unknown }) => void>();
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (event: string, handler: (e: { payload: unknown }) => void) => {
    handlers.set(event, handler);
    return () => {};
  })
}));

const LIST = 'plugin:nodespace-sync|list_saved_copies';
const record = (over: Partial<SavedCopy> = {}): SavedCopy => ({
  kind: 'superseded_edit',
  when: new Date(2026, 9, 12, 14, 5).toISOString(),
  node_id: 'n1',
  title: 'QA conflict: member text',
  text: 'QA conflict: member text\nsecond line',
  text_truncated: false,
  cause: 'occ',
  reason: '',
  workspace: '',
  ...over
});
const reply = (copies: SavedCopy[], total = copies.length) => ({ copies, total });
const lists = () => mockInvoke.mock.calls.filter((c) => c[0] === LIST);

describe('the Saved copies section', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    handlers.clear();
  });

  it('renders nothing when the journal is empty', async () => {
    mockInvoke.mockResolvedValue(reply([]));
    render(SavedCopiesSection);
    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith(LIST));
    expect(screen.queryByTestId('saved-copies')).toBeNull();
  });

  it('renders nothing for a reply it does not understand or a refused read', async () => {
    mockInvoke.mockResolvedValue({ state: 6 });
    render(SavedCopiesSection);
    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith(LIST));
    expect(screen.queryByTestId('saved-copies')).toBeNull();
    cleanup();
    mockInvoke.mockReset();
    mockInvoke.mockRejectedValue('the Sync daemon is not connected yet');
    render(SavedCopiesSection);
    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith(LIST));
    expect(screen.queryByTestId('saved-copies')).toBeNull();
  });

  it('lists each record with its words, date and text, newest first as the daemon sent them', async () => {
    mockInvoke.mockResolvedValue(
      reply([
        record({ kind: 'unsynced_note_at_removal', reason: 'never_synced', cause: 'unsynced_at_removal', node_id: 'n2', title: 'QA member offline note', text: 'QA member offline note (never synced)', workspace: 'Acme' }),
        record()
      ])
    );
    render(SavedCopiesSection);
    const items = await screen.findAllByTestId('saved-copy');
    expect(items).toHaveLength(2);
    expect(items[0].getAttribute('data-kind')).toBe('unsynced_note_at_removal');
    expect(items[0].textContent).toContain('Not synced before you were removed');
    expect(items[0].textContent).toContain('From Acme');
    expect(items[0].textContent).toContain('QA member offline note (never synced)');
    expect(items[1].textContent).toContain('Your edit was replaced by a later one');
    expect(items[1].textContent).toContain('2026-10-12 14:05');
    expect(screen.getAllByTestId('saved-copy-text')[1].textContent).toBe('QA conflict: member text\nsecond line');
    expect(screen.queryByTestId('saved-copies-more')).toBeNull();
  });

  it('says how many more there are when the daemon holds more than it sent', async () => {
    mockInvoke.mockResolvedValue(reply([record()], 140));
    render(SavedCopiesSection);
    expect((await screen.findByTestId('saved-copies-more')).textContent).toContain('Showing the newest 1 of 140.');
  });

  it('Copy text puts the whole text on the clipboard and says so', async () => {
    const writeText = vi.fn(async () => {});
    Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true });
    mockInvoke.mockResolvedValue(reply([record()]));
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByRole('button', { name: 'Copy text' }));
    await waitFor(() => expect(screen.getByTestId('saved-copy-copied')).toBeTruthy());
    expect(writeText).toHaveBeenCalledWith('QA conflict: member text\nsecond line');
  });

  it('says so when the clipboard refuses', async () => {
    Object.defineProperty(navigator, 'clipboard', { value: { writeText: async () => Promise.reject(new Error('denied')) }, configurable: true });
    mockInvoke.mockResolvedValue(reply([record()]));
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByRole('button', { name: 'Copy text' }));
    expect((await screen.findByTestId('saved-copy-copy-failed')).textContent).toContain('Could not copy');
    expect(screen.queryByTestId('saved-copy-copied')).toBeNull();
  });

  it('offers no Copy for a record that kept no text', async () => {
    mockInvoke.mockResolvedValue(reply([record({ title: '', text: '', cause: 'rls' })]));
    render(SavedCopiesSection);
    const item = await screen.findByTestId('saved-copy');
    expect(item.textContent).toContain('Your edit was not accepted by the workspace');
    expect(item.textContent).toContain('Nothing was kept with this one.');
    expect(screen.queryByRole('button', { name: 'Copy text' })).toBeNull();
  });

  it('reads again when the daemon announces a new record', async () => {
    let held = [record()];
    mockInvoke.mockImplementation(async () => reply(held));
    render(SavedCopiesSection);
    await screen.findByTestId('saved-copy');
    await waitFor(() => expect(handlers.has('sync:conflict')).toBe(true));
    held = [record({ node_id: 'n3', text: 'newer' }), record()];
    handlers.get('sync:conflict')?.({ payload: { node_id: 'n3', cause: 'OCC', detected_at: '' } });
    await waitFor(() => expect(screen.getAllByTestId('saved-copy')).toHaveLength(2));
    expect(lists().length).toBeGreaterThanOrEqual(2);
  });

  it('keeps the list on screen when a later read fails', async () => {
    let fail = false;
    mockInvoke.mockImplementation(async () => {
      if (fail) throw 'the request timed out';
      return reply([record()]);
    });
    render(SavedCopiesSection);
    await screen.findByTestId('saved-copy');
    await waitFor(() => expect(handlers.has('sync:conflict')).toBe(true));
    fail = true;
    const before = lists().length;
    handlers.get('sync:conflict')?.({ payload: {} });
    await waitFor(() => expect(lists().length).toBe(before + 1));
    expect(screen.getAllByTestId('saved-copy')).toHaveLength(1);
  });
});
