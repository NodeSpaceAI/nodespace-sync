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
const DELETE = 'plugin:nodespace-sync|delete_saved_copy';
const CLEAR = 'plugin:nodespace-sync|clear_saved_copies';
const record = (over: Partial<SavedCopy> = {}): SavedCopy => ({
  entry_id: 'e1',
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

  it('says what happened to an edit another device deleted unseen', async () => {
    mockInvoke.mockResolvedValue(reply([record({ cause: 'pushed_edit_lost', title: 'my edit', text: 'my edit' })]));
    render(SavedCopiesSection);
    expect((await screen.findByTestId('saved-copy-kind')).textContent).toBe('Your edit was kept after another device deleted this note.');
  });

  it('Delete asks first, then removes that entry only and reads the list again', async () => {
    let held = [record({ entry_id: 'e1', text: 'one', title: 'one' }), record({ entry_id: 'e2', node_id: 'n2', text: 'two', title: 'two' })];
    mockInvoke.mockImplementation(async (cmd: string, args?: { entryId?: string }) => {
      if (cmd === DELETE) {
        held = held.filter((c) => c.entry_id !== args?.entryId);
        return 1;
      }
      return reply(held);
    });
    render(SavedCopiesSection);
    const buttons = await screen.findAllByTestId('saved-copy-delete');
    await fireEvent.click(buttons[1]);
    // Nothing is deleted by the first press.
    expect(mockInvoke.mock.calls.some((c) => c[0] === DELETE)).toBe(false);
    expect(screen.getByText('Delete this saved copy and the text it holds? This cannot be undone.')).toBeTruthy();
    await fireEvent.click(screen.getByTestId('saved-copy-delete-yes'));
    await waitFor(() => expect(screen.getAllByTestId('saved-copy')).toHaveLength(1));
    expect(mockInvoke).toHaveBeenCalledWith(DELETE, { entryId: 'e2' });
    expect(screen.getByTestId('saved-copy-text').textContent).toBe('one');
  });

  it('keeping at the question deletes nothing', async () => {
    mockInvoke.mockResolvedValue(reply([record()]));
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByTestId('saved-copy-delete'));
    await fireEvent.click(screen.getByRole('button', { name: 'Keep' }));
    expect(mockInvoke.mock.calls.some((c) => c[0] === DELETE)).toBe(false);
    expect(screen.getByTestId('saved-copy-delete')).toBeTruthy();
  });

  it('Delete all asks first with the count, then clears and hides the section', async () => {
    let held = [record({ entry_id: 'e1' }), record({ entry_id: 'e2', node_id: 'n2' })];
    mockInvoke.mockImplementation(async (cmd: string) => {
      if (cmd === CLEAR) {
        held = [];
        return 2;
      }
      return reply(held);
    });
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByTestId('saved-copies-clear'));
    expect(mockInvoke.mock.calls.some((c) => c[0] === CLEAR)).toBe(false);
    expect(screen.getByText('Delete all 2 saved copies and the text they hold? This cannot be undone.')).toBeTruthy();
    await fireEvent.click(screen.getByTestId('saved-copies-clear-yes'));
    await waitFor(() => expect(screen.queryByTestId('saved-copies')).toBeNull());
    expect(mockInvoke).toHaveBeenCalledWith(CLEAR);
  });

  it('says so and keeps the entry when the daemon refuses the delete', async () => {
    mockInvoke.mockImplementation(async (cmd: string) => {
      if (cmd === DELETE) throw 'could not delete the saved copy: x';
      return reply([record()]);
    });
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByTestId('saved-copy-delete'));
    await fireEvent.click(screen.getByTestId('saved-copy-delete-yes'));
    expect((await screen.findByTestId('saved-copy-delete-failed')).textContent).toContain('Could not delete');
    expect(screen.getAllByTestId('saved-copy')).toHaveLength(1);
  });

  it('offers no Delete for an entry the daemon sent without an id', async () => {
    mockInvoke.mockResolvedValue(reply([record({ entry_id: '' })]));
    render(SavedCopiesSection);
    await screen.findByTestId('saved-copy');
    expect(screen.queryByTestId('saved-copy-delete')).toBeNull();
  });

  it('the list says copies stay until deleted', async () => {
    mockInvoke.mockResolvedValue(reply([record()]));
    render(SavedCopiesSection);
    expect((await screen.findByTestId('saved-copies')).textContent).toContain('Saved copies stay here until you delete them.');
  });

  it('puts the refusal next to the row that asked, in the words for an unfinished delete', async () => {
    mockInvoke.mockImplementation(async (cmd: string) => {
      if (cmd === DELETE) throw 'This copy is still needed for an unfinished delete; try again later.';
      return reply([record({ entry_id: 'e1' }), record({ entry_id: 'e2', node_id: 'n2' })]);
    });
    render(SavedCopiesSection);
    const buttons = await screen.findAllByTestId('saved-copy-delete');
    await fireEvent.click(buttons[1]);
    await fireEvent.click(screen.getByTestId('saved-copy-delete-yes'));
    const failed = await screen.findByTestId('saved-copy-delete-failed');
    expect(failed.textContent).toBe('This copy is still needed for an unfinished delete; try again later.');
    const rows = screen.getAllByTestId('saved-copy');
    expect(rows[1].contains(failed)).toBe(true);
    expect(rows[0].contains(failed)).toBe(false);
  });

  it('puts a refused Delete all next to Delete all', async () => {
    mockInvoke.mockImplementation(async (cmd: string) => {
      if (cmd === CLEAR) throw 'boom';
      return reply([record()]);
    });
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByTestId('saved-copies-clear'));
    await fireEvent.click(screen.getByTestId('saved-copies-clear-yes'));
    expect((await screen.findByTestId('saved-copies-clear-failed')).textContent).toBe('Could not delete. Try again.');
  });

  it('turns the buttons off while the delete runs, so it cannot be sent twice', async () => {
    let finish: (v: number) => void = () => {};
    mockInvoke.mockImplementation((cmd: string) => (cmd === DELETE ? new Promise((r) => (finish = r)) : Promise.resolve(reply([record()]))));
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByTestId('saved-copy-delete'));
    const yes = screen.getByTestId('saved-copy-delete-yes') as HTMLButtonElement;
    await fireEvent.click(yes);
    await waitFor(() => expect(yes.disabled).toBe(true));
    await fireEvent.click(yes);
    expect(mockInvoke.mock.calls.filter((c) => c[0] === DELETE)).toHaveLength(1);
    finish(1);
    await waitFor(() => expect(mockInvoke.mock.calls.filter((c) => c[0] === DELETE)).toHaveLength(1));
  });

  it('Escape cancels the question and puts focus back on the Delete button', async () => {
    mockInvoke.mockResolvedValue(reply([record()]));
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByTestId('saved-copy-delete'));
    await fireEvent.keyDown(screen.getByTestId('saved-copy-delete-yes'), { key: 'Escape' });
    const again = await screen.findByTestId('saved-copy-delete');
    await waitFor(() => expect(document.activeElement).toBe(again));
    expect(mockInvoke.mock.calls.some((c) => c[0] === DELETE)).toBe(false);
  });

  it('Keep puts focus back on the Delete button; a finished delete puts it on the heading', async () => {
    let held = [record()];
    mockInvoke.mockImplementation(async (cmd: string) => {
      if (cmd === DELETE) {
        held = [record({ entry_id: 'e2', node_id: 'n2' })];
        return 1;
      }
      return reply(held);
    });
    render(SavedCopiesSection);
    await fireEvent.click(await screen.findByTestId('saved-copy-delete'));
    await fireEvent.click(screen.getByRole('button', { name: 'Keep' }));
    await waitFor(() => expect(document.activeElement).toBe(screen.getByTestId('saved-copy-delete')));
    await fireEvent.click(screen.getByTestId('saved-copy-delete'));
    await fireEvent.click(screen.getByTestId('saved-copy-delete-yes'));
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('heading', { name: 'Saved copies' })));
  });

  it('names the entry in every Delete button', async () => {
    mockInvoke.mockResolvedValue(reply([record({ title: 'Plan for Monday' }), record({ entry_id: 'e2', node_id: 'n2', title: 'Shopping' })]));
    render(SavedCopiesSection);
    await screen.findAllByTestId('saved-copy-delete');
    expect(screen.getByRole('button', { name: 'Delete saved copy: Plan for Monday' })).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Delete saved copy: Shopping' })).toBeTruthy();
  });
});
