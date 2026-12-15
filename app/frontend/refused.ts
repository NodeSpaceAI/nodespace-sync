// The "Not synced" section of the Sync settings: the relationships between items that the
// workspace refused or this device could not apply, which the status text counts, free of
// Svelte and Tauri so they are tested alone. The person may dismiss one, or all: the daemon then
// stops listing it and stops offering it again, on this device only, while its refusal stays the
// same. Dismissing changes no item and no relationship.

export const REFUSED_TITLE = 'Not synced';
export const REFUSED_INTRO =
  'These relationships between items were not synced. Each stays on the device that made it. Dismiss one you no longer need to see: your items and the workspace stay as they are, and it is listed again if it changes.';
export const REFUSED_DISMISS = 'Dismiss';
export const REFUSED_DISMISS_ALL = 'Dismiss all';
export const REFUSED_DISMISS_FAILED = 'Could not dismiss. Try again.';
/** An end of the relationship that is not on this device has no text to show. */
export const REFUSED_END_NOT_HERE = 'an item not on this device';

/** The plugin's `list_refused_relationships` rows (`RefusedRelationship` in app/plugin/src/refused.rs). */
export type RefusedRelationship = {
  /** Names it for `dismiss_refused_relationship`. */
  edge_id: string;
  rel_type: string;
  from_id: string;
  to_id: string;
  from_title: string;
  to_title: string;
  reason: string;
};

export type RefusedRelationships = { relationships: RefusedRelationship[]; total: number };

const str = (v: unknown): string => (typeof v === 'string' ? v : '');

function parseRow(raw: unknown): RefusedRelationship | null {
  if (typeof raw !== 'object' || raw === null) return null;
  const r = raw as Record<string, unknown>;
  // A row without an id cannot be dismissed, and one without a kind cannot be described.
  if (typeof r.edge_id !== 'string' || r.edge_id === '' || typeof r.rel_type !== 'string' || r.rel_type === '') return null;
  return {
    edge_id: r.edge_id,
    rel_type: r.rel_type,
    from_id: str(r.from_id),
    to_id: str(r.to_id),
    from_title: str(r.from_title),
    to_title: str(r.to_title),
    reason: str(r.reason)
  };
}

/** Reads a plugin reply; anything that is not the documented shape is `null`. */
export function parseRefused(reply: unknown): RefusedRelationships | null {
  if (typeof reply !== 'object' || reply === null) return null;
  const r = reply as Record<string, unknown>;
  if (!Array.isArray(r.relationships)) return null;
  const relationships = r.relationships.map(parseRow).filter((x): x is RefusedRelationship => x !== null);
  const total =
    typeof r.total === 'number' && Number.isFinite(r.total) && r.total >= relationships.length ? r.total : relationships.length;
  return { relationships, total };
}

export type RefusedState = { kind: 'hidden' } | { kind: 'ready'; relationships: RefusedRelationship[]; total: number };

export const initialRefusedState: RefusedState = { kind: 'hidden' };

/**
 * What a finished read shows: rows show the section, none hides it, and a failed read (null)
 * keeps what was on screen.
 */
export function onRefusedRead(state: RefusedState, read: RefusedRelationships | null): RefusedState {
  if (read === null) return state;
  if (read.relationships.length === 0) return { kind: 'hidden' };
  return { kind: 'ready', relationships: read.relationships, total: read.total };
}

const end = (title: string) => (title !== '' ? title : REFUSED_END_NOT_HERE);

/** One row's line: the relationship's name and its two ends. */
export function rowLine(r: RefusedRelationship): string {
  return `${r.rel_type}: ${end(r.from_title)} → ${end(r.to_title)}`;
}

/** The accessible name of a row's Dismiss button. */
export const dismissLabel = (r: RefusedRelationship) => `Dismiss ${rowLine(r)}`;

/** Said under the list when the daemon holds more than it sent. */
export function moreNote(shown: number, total: number): string {
  return total > shown ? `Showing ${shown} of ${total}.` : '';
}
