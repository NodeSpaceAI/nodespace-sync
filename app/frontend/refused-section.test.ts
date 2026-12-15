// The "Not synced" section: it lists the refused relationships, hides when there are none,
// dismisses one or all through the plugin and reads the list again, says when a dismissal was
// refused, and reads again when the status text changes. The plugin is mocked at the Tauri
// boundary, so nothing is ever sent.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import RefusedSection from './refused-section.svelte';
import type { RefusedRelationship } from './refused';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const handlers = new Map<string, (e: { payload: unknown }) => void>();
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (event: string, handler: (e: { payload: unknown }) => void) => {
    handlers.set(event, handler);
    return () => {};
  })
}));

const LIST = 'plugin:nodespace-sync|list_refused_relationships';
const DISMISS = 'plugin:nodespace-sync|dismiss_refused_relationship';
const DISMISS_ALL = 'plugin:nodespace-sync|dismiss_all_refused_relationships';
const row = (n: number, over: Partial<RefusedRelationship> = {}): RefusedRelationship => ({
  edge_id: `e${n}`,
  rel_type: 'tasks',
  from_id: `a${n}`,
  to_id: `b${n}`,
  from_title: `Spec ${n}`,
  to_title: `Task ${n}`,
  reason: `reason ${n}`,
  ...over
});
const reply = (relationships: RefusedRelationship[], total = relationships.length) => ({ relationships, total });
const lists = () => mockInvoke.mock.calls.filter((c) => c[0] === LIST);

/** The daemon as the section sees it: a list it shrinks as rows are dismissed. */
function daemon(rows: RefusedRelationship[], refuse = false) {
  let held = [...rows];
  mockInvoke.mockImplementation(async (cmd: string, args?: { edgeId?: string }) => {
    if (cmd === LIST) return reply(held);
    if (cmd === DISMISS) {
      if (refuse) throw 'could not read the sync state: x';
      const before = held.length;
      held = held.filter((r) => r.edge_id !== args?.edgeId);
      return held.length < before;
    }
    if (cmd === DISMISS_ALL) {
      if (refuse) throw 'could not read the sync state: x';
      const n = held.length;
      held = [];
      return n;
    }
    return null;
  });
}

describe('the Not synced section', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    handlers.clear();
  });

  it('renders nothing when nothing was refused, or the read is not understood', async () => {
    daemon([]);
    render(RefusedSection);
    await waitFor(() => expect(lists().length).toBe(1));
    expect(screen.queryByTestId('refused-relationships')).toBeNull();
    cleanup();
    mockInvoke.mockReset();
    mockInvoke.mockResolvedValue({ state: 6 });
    render(RefusedSection);
    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith(LIST));
    expect(screen.queryByTestId('refused-relationships')).toBeNull();
  });

  it('lists each relationship with its ends and reason, and a Dismiss for each', async () => {
    daemon([row(1), row(2, { to_title: '' })]);
    render(RefusedSection);
    await screen.findByTestId('refused-relationships');
    const lines = screen.getAllByTestId('refused-relationship-line').map((e) => e.textContent);
    expect(lines).toEqual(['tasks: Spec 1 → Task 1', 'tasks: Spec 2 → an item not on this device']);
    expect(screen.getAllByTestId('refused-relationship-reason').map((e) => e.textContent)).toEqual(['reason 1', 'reason 2']);
    expect(screen.getAllByTestId('refused-relationship-dismiss')).toHaveLength(2);
    expect(screen.getByRole('button', { name: 'Dismiss tasks: Spec 1 → Task 1' })).toBeTruthy();
  });

  it('dismisses one row by its id and lists what is left', async () => {
    daemon([row(1), row(2)]);
    render(RefusedSection);
    await screen.findByTestId('refused-relationships');
    await fireEvent.click(screen.getAllByTestId('refused-relationship-dismiss')[0]);
    await waitFor(() => expect(screen.getAllByTestId('refused-relationship')).toHaveLength(1));
    expect(mockInvoke).toHaveBeenCalledWith(DISMISS, { edgeId: 'e1' });
    expect(screen.getByTestId('refused-relationship-line').textContent).toBe('tasks: Spec 2 → Task 2');
    expect(mockInvoke.mock.calls.filter((c) => c[0] === DISMISS_ALL)).toHaveLength(0);
  });

  it('Dismiss all clears every row in one step and hides the section', async () => {
    daemon([row(1), row(2), row(3)]);
    render(RefusedSection);
    await screen.findByTestId('refused-relationships');
    await fireEvent.click(screen.getByTestId('refused-relationships-dismiss-all'));
    await waitFor(() => expect(screen.queryByTestId('refused-relationships')).toBeNull());
    expect(mockInvoke.mock.calls.filter((c) => c[0] === DISMISS_ALL)).toHaveLength(1);
    expect(mockInvoke.mock.calls.filter((c) => c[0] === DISMISS)).toHaveLength(0);
  });

  it('says so next to the button when a dismissal is refused, and keeps the rows', async () => {
    daemon([row(1)], true);
    render(RefusedSection);
    await screen.findByTestId('refused-relationships');
    await fireEvent.click(screen.getByTestId('refused-relationship-dismiss'));
    expect((await screen.findByTestId('refused-relationship-dismiss-failed')).textContent).toBe('Could not dismiss. Try again.');
    await fireEvent.click(screen.getByTestId('refused-relationships-dismiss-all'));
    expect((await screen.findByTestId('refused-relationships-dismiss-all-failed')).textContent).toBe('Could not dismiss. Try again.');
    expect(screen.getAllByTestId('refused-relationship')).toHaveLength(1);
  });

  it('says how many there are when the daemon holds more than it sent', async () => {
    mockInvoke.mockResolvedValue(reply([row(1)], 250));
    render(RefusedSection);
    expect((await screen.findByTestId('refused-relationships-more')).textContent).toBe('Showing 1 of 250.');
  });

  it('reads again when the status text changes, and not for the same status', async () => {
    daemon([]);
    render(RefusedSection);
    await waitFor(() => expect(handlers.has('sync:status')).toBe(true));
    const status = (detail: string) => handlers.get('sync:status')!({ payload: { state_name: 'CONNECTED', detail } });
    status('');
    await waitFor(() => expect(lists().length).toBe(2));
    status('');
    status('1 relationship(s) between items were not synced: tasks (x).');
    await waitFor(() => expect(lists().length).toBe(3));
    expect(lists().length).toBe(3);
  });
});
