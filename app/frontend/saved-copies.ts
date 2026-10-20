// The "Saved copies" section of the Sync settings: the texts the local conflict journal holds,
// free of Svelte and Tauri so they are tested alone. The daemon keeps the text of an edit that
// a later one replaced, and of a note that had not been synced when the person was removed
// from a workspace; this module turns the daemon's records into the words, dates and copy flow
// the section shows. The section is shown whenever there is at least one record, signed in or
// not: a removal signs the person out, which is when they need the text back.

export const SAVED_COPIES_TITLE = 'Saved copies';
export const SAVED_COPIES_INTRO =
  'Text that Sync set aside so it would not be lost. It is kept on this Mac only and is never sent to the workspace.';
export const SAVED_COPIES_COPY = 'Copy text';
export const SAVED_COPIES_COPIED = 'Copied';
export const SAVED_COPIES_COPY_FAILED = 'Could not copy. Select the text and copy it instead.';
export const SAVED_COPIES_CUT_NOTE =
  'This text is long. Only its first part is shown and copied; the whole text is in the conflict journal file in the Sync folder on this Mac.';
export const SAVED_COPIES_NO_TEXT = 'Nothing was kept with this one.';
export const SAVED_COPIES_UNTITLED = '(no text)';
export const SAVED_COPIES_KEPT_NOTE = 'Saved copies stay here until you delete them.';
export const SAVED_COPIES_DELETE = 'Delete';
export const SAVED_COPIES_DELETE_CONFIRM = 'Delete this saved copy and the text it holds? This cannot be undone.';
export const SAVED_COPIES_CLEAR_ALL = 'Delete all';
export const SAVED_COPIES_CLEAR_CONFIRM = (count: number) =>
  count === 1
    ? 'Delete the saved copy and the text it holds? This cannot be undone.'
    : `Delete all ${count} saved copies and the text they hold? This cannot be undone.`;
export const SAVED_COPIES_CONFIRM_YES = 'Yes, delete';
export const SAVED_COPIES_CONFIRM_NO = 'Keep';
export const SAVED_COPIES_DELETE_FAILED = 'Could not delete. Try again.';
/** What the daemon answers when the copy is the only one of an unfinished delete (see grpc.rs). */
export const SAVED_COPIES_STILL_NEEDED = 'This copy is still needed for an unfinished delete; try again later.';

/** The words for a failed delete: the daemon's own plain message when the copy is still needed. */
export function deleteFailureMessage(error: unknown): string {
  return String(error).includes(SAVED_COPIES_STILL_NEEDED) ? SAVED_COPIES_STILL_NEEDED : SAVED_COPIES_DELETE_FAILED;
}

/** The accessible name of a row's Delete button. */
export const deleteLabel = (copy: SavedCopy) => `Delete saved copy: ${entryTitle(copy)}`;

/** The plugin's `list_saved_copies` records (`SavedCopy` in app/plugin/src/saved_copies.rs). */
export type SavedCopy = {
  /** Names the copy for `delete_saved_copy`. */
  entry_id: string;
  kind: string;
  when: string;
  node_id: string;
  title: string;
  text: string;
  text_truncated: boolean;
  cause: string;
  reason: string;
  workspace: string;
};

export type SavedCopies = { copies: SavedCopy[]; total: number };

const str = (v: unknown): string => (typeof v === 'string' ? v : '');

function parseCopy(raw: unknown): SavedCopy | null {
  if (typeof raw !== 'object' || raw === null) return null;
  const r = raw as Record<string, unknown>;
  // A record with no kind or time cannot be placed or described: leave it out, keep the rest.
  if (typeof r.kind !== 'string' || r.kind === '' || typeof r.when !== 'string' || r.when === '') return null;
  return {
    entry_id: str(r.entry_id),
    kind: r.kind,
    when: r.when,
    node_id: str(r.node_id),
    title: str(r.title),
    text: str(r.text),
    text_truncated: r.text_truncated === true,
    cause: str(r.cause),
    reason: str(r.reason),
    workspace: str(r.workspace)
  };
}

/** Reads a plugin reply; anything that is not the documented shape is `null`. */
export function parseSavedCopies(reply: unknown): SavedCopies | null {
  if (typeof reply !== 'object' || reply === null) return null;
  const r = reply as Record<string, unknown>;
  if (!Array.isArray(r.copies)) return null;
  const copies = r.copies.map(parseCopy).filter((c): c is SavedCopy => c !== null);
  const total = typeof r.total === 'number' && Number.isFinite(r.total) && r.total >= copies.length ? r.total : copies.length;
  return { copies, total };
}

export type SavedCopiesState = { kind: 'hidden' } | { kind: 'ready'; copies: SavedCopy[]; total: number };

export const initialSavedCopiesState: SavedCopiesState = { kind: 'hidden' };

/**
 * What a finished read shows. A list with records shows the section, an empty list hides it,
 * and a failed read (null) keeps what was on screen: the text must not vanish because one
 * read of it failed.
 */
export function onSavedCopiesRead(state: SavedCopiesState, read: SavedCopies | null): SavedCopiesState {
  if (read === null) return state;
  if (read.copies.length === 0) return { kind: 'hidden' };
  return { kind: 'ready', copies: read.copies, total: read.total };
}

/** What happened to the person's text, in plain words. */
export function kindLabel(copy: SavedCopy): string {
  if (copy.kind === 'unsynced_note_at_removal') {
    return copy.reason === 'edited_since_last_sync'
      ? 'Changes not synced before you were removed'
      : 'Not synced before you were removed';
  }
  if (copy.kind === 'superseded_edit') {
    if (copy.cause === 'delete_wins') return 'Your edit was dropped because the note was deleted';
    if (copy.cause === 'pushed_edit_lost') return 'Your edit was kept after another device deleted this note.';
    if (copy.cause === 'rls') return 'Your edit was not accepted by the workspace';
    return 'Your edit was replaced by a later one';
  }
  return 'Saved by Sync';
}

/** The workspace a removed person's note came from, or an empty string. */
export function workspaceLine(copy: SavedCopy): string {
  return copy.kind === 'unsynced_note_at_removal' && copy.workspace ? `From ${copy.workspace}` : '';
}

const two = (n: number) => String(n).padStart(2, '0');

/** `2026-10-12 14:05` in the person's own time zone; an unreadable time is shown as it came. */
export function formatWhen(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())} ${two(d.getHours())}:${two(d.getMinutes())}`;
}

/** The heading of one entry: the first line of its text. */
export function entryTitle(copy: SavedCopy): string {
  return copy.title !== '' ? copy.title : SAVED_COPIES_UNTITLED;
}

/** Said under the list when the daemon holds more than it sent. */
export function moreNote(shown: number, total: number): string {
  return total > shown ? `Showing the newest ${shown} of ${total}.` : '';
}

/** Whether the entry can be named to the daemon for deletion (a record from an older reply has no id). */
export function canDelete(copy: SavedCopy): boolean {
  return copy.entry_id !== '';
}

/** A key that tells one entry from another in a list (the same node can be saved twice). */
export function entryKey(copy: SavedCopy, index: number): string {
  return `${copy.when}|${copy.node_id}|${index}`;
}

/** Whether there is text to copy. */
export function canCopy(copy: SavedCopy): boolean {
  return copy.text !== '';
}

/**
 * Copies the entry's text with `write` (the clipboard). Resolves to whether it worked; an entry
 * with no text writes nothing.
 */
export async function copyText(copy: SavedCopy, write: (text: string) => Promise<void>): Promise<boolean> {
  if (!canCopy(copy)) return false;
  try {
    await write(copy.text);
    return true;
  } catch {
    return false;
  }
}
