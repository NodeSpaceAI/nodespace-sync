// The words and the read handling of the "Not synced" section (refused.ts).
import { describe, expect, it } from 'vitest';
import {
  REFUSED_END_NOT_HERE,
  dismissLabel,
  initialRefusedState,
  moreNote,
  onRefusedRead,
  parseRefused,
  rowLine,
  type RefusedRelationship
} from './refused';

const row = (over: Partial<RefusedRelationship> = {}): RefusedRelationship => ({
  edge_id: 'e1',
  rel_type: 'tasks',
  from_id: 'a',
  to_id: 'b',
  from_title: 'A spec',
  to_title: 'A task',
  reason: 'this device could not apply it: not defined',
  ...over
});

describe('parseRefused', () => {
  it('reads the documented shape and keeps the total', () => {
    expect(parseRefused({ relationships: [row()], total: 4 })).toEqual({ relationships: [row()], total: 4 });
  });

  it('leaves out a row without an id or a kind, and never reports fewer than it shows', () => {
    const got = parseRefused({ relationships: [row(), { edge_id: '', rel_type: 'tasks' }, { edge_id: 'x' }, null], total: 0 });
    expect(got).toEqual({ relationships: [row()], total: 1 });
  });

  it('fills missing text fields with empty strings', () => {
    expect(parseRefused({ relationships: [{ edge_id: 'e', rel_type: 'blocks' }] })!.relationships[0]).toEqual({
      edge_id: 'e',
      rel_type: 'blocks',
      from_id: '',
      to_id: '',
      from_title: '',
      to_title: '',
      reason: ''
    });
  });

  it('is null for anything else', () => {
    expect(parseRefused(null)).toBeNull();
    expect(parseRefused('x')).toBeNull();
    expect(parseRefused({ relationships: 'x' })).toBeNull();
  });
});

describe('onRefusedRead', () => {
  it('shows rows, hides with none, and keeps what was shown when a read fails', () => {
    const shown = onRefusedRead(initialRefusedState, { relationships: [row()], total: 1 });
    expect(shown).toEqual({ kind: 'ready', relationships: [row()], total: 1 });
    expect(onRefusedRead(shown, null)).toBe(shown);
    expect(onRefusedRead(shown, { relationships: [], total: 0 })).toEqual({ kind: 'hidden' });
    expect(onRefusedRead(initialRefusedState, null)).toEqual({ kind: 'hidden' });
  });
});

describe('the words', () => {
  it('names the relationship and both ends, and an end that is not here', () => {
    expect(rowLine(row())).toBe('tasks: A spec → A task');
    expect(rowLine(row({ to_title: '' }))).toBe(`tasks: A spec → ${REFUSED_END_NOT_HERE}`);
    expect(dismissLabel(row())).toBe('Dismiss tasks: A spec → A task');
  });

  it('says how many are shown only when the daemon holds more', () => {
    expect(moreNote(3, 3)).toBe('');
    expect(moreNote(200, 250)).toBe('Showing 200 of 250.');
  });
});
