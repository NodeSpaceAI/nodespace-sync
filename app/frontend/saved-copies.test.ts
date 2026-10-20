// The Saved copies logic: the words for each kind of record, the date, the list states and the
// copy flow, with no Svelte and no Tauri.
import { describe, expect, it, vi } from 'vitest';
import {
  canCopy,
  canDelete,
  copyText,
  entryKey,
  entryTitle,
  formatWhen,
  initialSavedCopiesState,
  kindLabel,
  moreNote,
  onSavedCopiesRead,
  parseSavedCopies,
  workspaceLine,
  type SavedCopy
} from './saved-copies';

const copy = (over: Partial<SavedCopy> = {}): SavedCopy => ({
  entry_id: 'e1',
  kind: 'superseded_edit',
  when: '2026-10-12T10:00:00+00:00',
  node_id: 'n1',
  title: 'first line',
  text: 'first line\nmore',
  text_truncated: false,
  cause: 'occ',
  reason: '',
  workspace: '',
  ...over
});

describe('reading the plugin reply', () => {
  it('accepts the documented shape', () => {
    expect(parseSavedCopies({ copies: [copy()], total: 1 })).toEqual({ copies: [copy()], total: 1 });
  });

  it('shows nothing for anything else', () => {
    for (const bad of [null, undefined, 'x', 1, {}, { copies: 'no' }, { total: 3 }]) {
      expect(parseSavedCopies(bad)).toBeNull();
    }
  });

  it('drops a record that cannot be placed and keeps the rest', () => {
    const got = parseSavedCopies({ copies: [copy({ node_id: 'a' }), { kind: 'superseded_edit' }, null, { when: 'x' }, copy({ node_id: 'b' })], total: 5 });
    expect(got?.copies.map((c) => c.node_id)).toEqual(['a', 'b']);
    expect(got?.total).toBe(5);
  });

  it('never reports a total below what it holds, and defaults missing fields', () => {
    const got = parseSavedCopies({ copies: [{ kind: 'superseded_edit', when: '2026-01-01T00:00:00Z' }], total: 0 });
    expect(got?.total).toBe(1);
    expect(got?.copies[0]).toEqual({ entry_id: '', kind: 'superseded_edit', when: '2026-01-01T00:00:00Z', node_id: '', title: '', text: '', text_truncated: false, cause: '', reason: '', workspace: '' });
  });
});

describe('what each record says happened', () => {
  it('describes a replaced edit, a deleted note and a refused write', () => {
    expect(kindLabel(copy({ cause: 'occ' }))).toBe('Your edit was replaced by a later one');
    expect(kindLabel(copy({ cause: 'delete_wins' }))).toBe('Your edit was dropped because the note was deleted');
    expect(kindLabel(copy({ cause: 'rls' }))).toBe('Your edit was not accepted by the workspace');
  });

  it('describes an edit another device deleted unseen', () => {
    expect(kindLabel(copy({ cause: 'pushed_edit_lost' }))).toBe('Your edit was kept after another device deleted this note.');
  });

  it('can name an entry to the daemon only when the reply carried an id', () => {
    expect(canDelete(copy())).toBe(true);
    expect(canDelete(copy({ entry_id: '' }))).toBe(false);
    expect(parseSavedCopies({ copies: [{ kind: 'superseded_edit', when: '2026-10-12T10:00:00+00:00' }], total: 1 })?.copies[0].entry_id).toBe('');
  });

  it('describes a note that was not synced before the removal', () => {
    expect(kindLabel(copy({ kind: 'unsynced_note_at_removal', reason: 'never_synced' }))).toBe('Not synced before you were removed');
    expect(kindLabel(copy({ kind: 'unsynced_note_at_removal', reason: 'edited_since_last_sync' }))).toBe('Changes not synced before you were removed');
  });

  it('has words for a kind it does not know', () => {
    expect(kindLabel(copy({ kind: 'from_the_future' }))).toBe('Saved by Sync');
  });

  it('names the workspace of a removed person only', () => {
    expect(workspaceLine(copy({ kind: 'unsynced_note_at_removal', workspace: 'Acme' }))).toBe('From Acme');
    expect(workspaceLine(copy({ kind: 'unsynced_note_at_removal', workspace: '' }))).toBe('');
    expect(workspaceLine(copy({ workspace: 'Acme' }))).toBe('');
  });
});

describe('dates and titles', () => {
  it('shows the date and minute in the local time zone', () => {
    const local = new Date(2026, 9, 12, 14, 5);
    expect(formatWhen(local.toISOString())).toBe('2026-10-12 14:05');
    expect(formatWhen(new Date(2026, 0, 3, 9, 7).toISOString())).toBe('2026-01-03 09:07');
  });

  it('shows an unreadable time as it came', () => {
    expect(formatWhen('not a time')).toBe('not a time');
  });

  it('titles an entry by its first line, or says there is none', () => {
    expect(entryTitle(copy({ title: 'hello' }))).toBe('hello');
    expect(entryTitle(copy({ title: '' }))).toBe('(no text)');
  });

  it('says how many more the daemon holds, only when it holds more', () => {
    expect(moreNote(100, 130)).toBe('Showing the newest 100 of 130.');
    expect(moreNote(3, 3)).toBe('');
  });

  it('tells two entries of the same note apart', () => {
    expect(entryKey(copy(), 0)).not.toBe(entryKey(copy(), 1));
  });
});

describe('the list state', () => {
  it('shows the section for records and hides it for none', () => {
    const ready = onSavedCopiesRead(initialSavedCopiesState, { copies: [copy()], total: 4 });
    expect(ready).toEqual({ kind: 'ready', copies: [copy()], total: 4 });
    expect(onSavedCopiesRead(ready, { copies: [], total: 0 })).toEqual({ kind: 'hidden' });
    expect(onSavedCopiesRead(initialSavedCopiesState, { copies: [], total: 0 })).toEqual({ kind: 'hidden' });
  });

  it('keeps what is on screen when a read fails', () => {
    const ready = onSavedCopiesRead(initialSavedCopiesState, { copies: [copy()], total: 1 });
    expect(onSavedCopiesRead(ready, null)).toBe(ready);
    expect(onSavedCopiesRead(initialSavedCopiesState, null)).toBe(initialSavedCopiesState);
  });
});

describe('copying the text', () => {
  it('writes the whole text to the clipboard', async () => {
    const write = vi.fn(async () => {});
    expect(await copyText(copy({ text: 'line one\nline two' }), write)).toBe(true);
    expect(write).toHaveBeenCalledWith('line one\nline two');
  });

  it('reports a clipboard that refuses, without throwing', async () => {
    expect(await copyText(copy(), async () => Promise.reject(new Error('denied')))).toBe(false);
  });

  it('writes nothing for an entry with no text', async () => {
    const write = vi.fn(async () => {});
    expect(canCopy(copy({ text: '' }))).toBe(false);
    expect(await copyText(copy({ text: '' }), write)).toBe(false);
    expect(write).not.toHaveBeenCalled();
  });
});
