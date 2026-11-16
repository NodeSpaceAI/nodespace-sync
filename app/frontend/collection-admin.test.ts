// The logic of the collaboration interface: which controls the database's answer offers, the level
// names, the roster rows, and the words for a refusal. No Svelte, no Tauri.
import { describe, expect, it } from 'vitest';
import {
  addablePeople,
  controlsOf,
  explainRefusal,
  failureParts,
  HOLDS_CHAT_NODES_MESSAGE,
  isCollectionNodeType,
  LAST_ADMIN_GUIDANCE,
  LAST_ADMIN_MESSAGE,
  LAST_MEMBER_GUIDANCE,
  LAST_MEMBER_MESSAGE,
  levelName,
  LEVELS,
  lockLabel,
  offeredLevels,
  OPEN_BUTTON_LABEL,
  OPEN_CONFIRM_BUTTON_LABEL,
  openConfirmLines,
  PRIVATE_COLLECTION_MESSAGE,
  REFUSAL_HINTS,
  rosterRows,
  type CollectionAdminState
} from './collection-admin';

const state = (over: Partial<CollectionAdminState> = {}): CollectionAdminState => ({
  caller_is_admin: false,
  has_active_admin: true,
  is_restricted: true,
  is_private: false,
  caller_may_restrict: false,
  caller_is_backstop: false,
  ...over
});

describe('the levels', () => {
  it('names the three tiers Admin, Editor and Viewer', () => {
    expect(LEVELS.map((l) => [l.permission, l.label])).toEqual([
      ['admin', 'Admin'],
      ['modify', 'Editor'],
      ['readOnly', 'Viewer']
    ]);
    expect(levelName('admin')).toBe('Admin');
    expect(levelName('modify')).toBe('Editor');
    expect(levelName('readOnly')).toBe('Viewer');
  });

  it('shows a tier it does not know as the database named it', () => {
    expect(levelName('commenter')).toBe('commenter');
  });

  it('treats the collection node types as collections and nothing else', () => {
    expect(isCollectionNodeType('collection')).toBe(true);
    expect(isCollectionNodeType('sync-collection')).toBe(false);
    expect(isCollectionNodeType('text')).toBe(false);
    expect(isCollectionNodeType('person')).toBe(false);
  });
});

describe('the controls offered', () => {
  it('offers nothing until the database has answered, or when it could not', () => {
    expect(controlsOf(null).lock).toBe(false);
  });

  it('offers the admin of a restricted collection everything, including the Admin level and Open to everyone', () => {
    const c = controlsOf(state({ caller_is_admin: true, caller_may_restrict: true }));
    expect(c).toMatchObject({ lock: true, manage: true, addMember: true, grantAdmin: true, openToEveryone: true, asBackstop: false });
  });

  it('offers a member who is not an admin nothing (Editors and Viewers never see the lock)', () => {
    expect(controlsOf(state()).lock).toBe(false);
    expect(controlsOf(state({ caller_may_restrict: false, caller_is_backstop: false })).openToEveryone).toBe(false);
  });

  it('offers the owner the backstop only when the collection has no active admin', () => {
    const without = controlsOf(state({ caller_is_backstop: true, has_active_admin: false, caller_may_restrict: true }));
    expect(without).toMatchObject({ lock: true, manage: true, openToEveryone: true, asBackstop: true });
    const withAdmin = controlsOf(state({ caller_is_backstop: true, has_active_admin: true, caller_may_restrict: true }));
    expect(withAdmin.lock).toBe(false);
  });

  it('offers a private collection to nobody, not even its admin or the backstop', () => {
    expect(controlsOf(state({ is_private: true, caller_is_admin: true, caller_may_restrict: true })).lock).toBe(false);
    expect(controlsOf(state({ is_private: true, caller_is_backstop: true, has_active_admin: false, caller_may_restrict: true })).lock).toBe(false);
  });

  it('offers the first member and the Admin level on an open collection only to a caller who may restrict it', () => {
    const may = controlsOf(state({ is_restricted: false, has_active_admin: false, caller_may_restrict: true }));
    expect(may).toMatchObject({ lock: true, addMember: true, grantAdmin: true, manage: false, openToEveryone: false });
    const may_not = controlsOf(state({ is_restricted: false, has_active_admin: false, caller_may_restrict: false }));
    expect(may_not).toMatchObject({ lock: false, addMember: false, grantAdmin: false });
  });

  it('hides the first member and the Admin level when the database does not let the admin restrict', () => {
    const c = controlsOf(state({ caller_is_admin: true, caller_may_restrict: false }));
    expect(c).toMatchObject({ lock: true, manage: true, addMember: false, grantAdmin: false });
    expect(offeredLevels(c).map((l) => l.label)).toEqual(['Editor', 'Viewer']);
    expect(offeredLevels(controlsOf(state({ caller_is_admin: true, caller_may_restrict: true }))).map((l) => l.label)).toEqual(['Admin', 'Editor', 'Viewer']);
  });
});

describe('the roster rows', () => {
  const directory = [
    { person_id: 'p-ann', email: 'ann@example.com', status: 'active' },
    { person_id: 'p-bob', email: 'bob@example.com', status: 'active' },
    { person_id: 'p-cy', email: 'cy@example.com', status: 'removed' },
    { person_id: 'p-di', email: 'di@example.com', status: 'active' }
  ];

  it('lists Admins first, then Editors, then Viewers, each group by address', () => {
    const rows = rosterRows(
      {
        members: [
          { person_id: 'p-bob', permission: 'readOnly' },
          { person_id: 'p-di', permission: 'modify' },
          { person_id: 'p-cy', permission: 'admin' },
          { person_id: 'p-ann', permission: 'modify' }
        ],
        stakeholder_gate_allows_caller: null
      },
      directory
    );
    expect(rows.map((r) => [r.name, r.level])).toEqual([
      ['cy@example.com', 'Admin'],
      ['ann@example.com', 'Editor'],
      ['di@example.com', 'Editor'],
      ['bob@example.com', 'Viewer']
    ]);
    expect(rows[0].removed).toBe(true);
  });

  it('names a person the directory does not know by a short id, never blank', () => {
    const [row] = rosterRows({ members: [{ person_id: '1234567890abcdef', permission: 'modify' }], stakeholder_gate_allows_caller: null }, []);
    expect(row.name).toBe('Unknown person (12345678)');
  });

  it('offers to add active workspace members who are not on the roster', () => {
    const roster = { members: [{ person_id: 'p-ann', permission: 'admin' }], stakeholder_gate_allows_caller: null };
    expect(addablePeople(roster, directory).map((d) => d.email)).toEqual(['bob@example.com', 'di@example.com']);
  });
});

describe('the words for a refusal', () => {
  it("tells the last-admin refusal in the docs' words, with the way out", () => {
    for (const text of ['cannot remove or demote the last admin of restricted collection c-1', 'Last Admin']) {
      expect(explainRefusal(text)).toEqual({ message: LAST_ADMIN_MESSAGE, guidance: LAST_ADMIN_GUIDANCE });
    }
    expect(LAST_ADMIN_MESSAGE).toBe("You can't remove or demote the last admin of this collection.");
    expect(LAST_ADMIN_GUIDANCE).toContain('Make someone else an admin first');
  });

  it('tells the last-member refusal and points to Open to everyone', () => {
    const r = explainRefusal('cannot remove the last member of restricted collection c-1: it would be open to everyone');
    expect(r.message).toContain("can't remove the last person");
    expect(r.guidance).toContain('Open to everyone');
  });

  it('maps a refusal carrying the access_refused marker to one plain sentence, whatever the database wrote', () => {
    for (const text of ['not authorized to open collection c-9', 'some wording no phrase list knows (c-9)', '']) {
      const r = explainRefusal({ marker: 'access_refused', message: text });
      expect(r.message).toBe("You don't have permission to change who can use this collection.");
      expect(r.guidance).toBe('Its access may have changed since you opened this window.');
      expect(r.message).not.toContain('c-9');
    }
  });

  it('takes only the access_refused marker for a refusal of standing, not any marker', () => {
    expect(explainRefusal({ marker: 'something_else', message: 'wording' })).toEqual({ message: 'wording', guidance: null });
  });

  it('does not tell a refusal by its wording: the same words without the marker are shown as the database said them', () => {
    for (const text of ['not authorized to open collection c-9', 'permission denied for function set_member', 'The request was refused (PermissionDenied).']) {
      expect(explainRefusal(text)).toEqual({ message: text, guidance: null });
    }
  });

  it('still tells the known refusals by their text when the marker is present too', () => {
    expect(explainRefusal({ marker: 'access_refused', message: 'cannot remove the last admin of restricted collection c-1' }).message).toBe(LAST_ADMIN_MESSAGE);
    expect(explainRefusal({ marker: 'access_refused', message: 'collection c-1 is private to its owner' }).message).toContain('private to its owner');
  });

  it('reads a plugin failure of any shape: a string, an Error, or the plugin\'s { message, marker } object', () => {
    expect(failureParts('plain')).toEqual({ text: 'plain', marker: null, hint: null });
    expect(failureParts(new Error('boom'))).toEqual({ text: 'boom', marker: null, hint: null });
    expect(failureParts({ message: 'm', marker: 'access_refused' })).toEqual({ text: 'm', marker: 'access_refused', hint: null });
    expect(failureParts({ message: 'm' })).toEqual({ text: 'm', marker: null, hint: null });
    expect(failureParts({ message: 'm', marker: 'access_refused', hint: 'last_member' })).toEqual({ text: 'm', marker: 'access_refused', hint: 'last_member' });
    expect(failureParts({ message: 'm', hint: 7 })).toEqual({ text: 'm', marker: null, hint: null });
    expect(failureParts({ message: 7, marker: 3 })).toEqual({ text: '[object Object]', marker: null, hint: null });
  });

  it("tells each refusal by the database's hint first, whatever words the database used", () => {
    const wording = 'wording that no phrase list knows';
    const expected: [string, { message: string; guidance: string | null }][] = [
      [REFUSAL_HINTS.lastAdmin, { message: LAST_ADMIN_MESSAGE, guidance: LAST_ADMIN_GUIDANCE }],
      [REFUSAL_HINTS.lastMember, { message: LAST_MEMBER_MESSAGE, guidance: LAST_MEMBER_GUIDANCE }],
      [REFUSAL_HINTS.privateCollectionMember, { message: PRIVATE_COLLECTION_MESSAGE, guidance: null }],
      [REFUSAL_HINTS.privateCollectionOpen, { message: PRIVATE_COLLECTION_MESSAGE, guidance: null }],
      [REFUSAL_HINTS.holdsChatNodes, { message: HOLDS_CHAT_NODES_MESSAGE, guidance: null }]
    ];
    for (const [hint, refusal] of expected) {
      expect(explainRefusal({ message: wording, hint })).toEqual(refusal);
      // The marker beside it changes nothing: the hint is the more specific of the two.
      expect(explainRefusal({ message: wording, marker: 'access_refused', hint })).toEqual(refusal);
    }
    expect(REFUSAL_HINTS).toEqual({
      lastAdmin: 'last_admin',
      lastMember: 'last_member',
      privateCollectionMember: 'private_collection_member',
      privateCollectionOpen: 'private_collection_open',
      holdsChatNodes: 'holds_chat_nodes'
    });
  });

  it('prefers the hint to contradicting words', () => {
    expect(explainRefusal({ message: 'cannot remove the last admin of restricted collection c-1', hint: REFUSAL_HINTS.holdsChatNodes }).message).toBe(HOLDS_CHAT_NODES_MESSAGE);
    expect(explainRefusal({ message: 'collection c-1 holds chat nodes', hint: REFUSAL_HINTS.lastMember }).message).toBe(LAST_MEMBER_MESSAGE);
  });

  it('keeps telling a refusal by its words when the database sent no hint, or one this app does not know', () => {
    for (const hint of [undefined, 'root_only_membership', 'some_future_hint', 'Last_Admin']) {
      expect(explainRefusal({ message: 'cannot remove or demote the last admin of restricted collection c-1', hint }).message).toBe(LAST_ADMIN_MESSAGE);
      expect(explainRefusal({ message: 'cannot remove the last registered member of c-1', hint }).message).toBe(LAST_MEMBER_MESSAGE);
      expect(explainRefusal({ message: 'collection c-1 is private to its owner; it cannot take member p', hint }).message).toBe(PRIVATE_COLLECTION_MESSAGE);
      expect(explainRefusal({ message: 'collection c-1 holds chat nodes and cannot be opened to everyone', hint }).message).toBe(HOLDS_CHAT_NODES_MESSAGE);
    }
    // An unknown hint with the marker is still a refusal of standing; with neither, the words as they are.
    expect(explainRefusal({ message: 'x', marker: 'access_refused', hint: 'some_future_hint' }).message).toBe("You don't have permission to change who can use this collection.");
    expect(explainRefusal({ message: 'plain words', hint: 'some_future_hint' })).toEqual({ message: 'plain words', guidance: null });
  });

  it('explains why a private or chat-holding collection cannot be opened', () => {
    expect(explainRefusal('collection c-1 is private to its owner and cannot be opened to everyone').message).toContain('private to its owner');
    expect(explainRefusal('collection c-1 holds chat nodes and cannot be opened to everyone').message).toContain('AI chats');
  });

  it('shows any other refusal as the database said it', () => {
    expect(explainRefusal('invalid permission: boss')).toEqual({ message: 'invalid permission: boss', guidance: null });
    expect(explainRefusal('').message).toBe('The change was refused.');
  });
});

describe('the lock label', () => {
  it('names the collection, so the locks of different rows are told apart', () => {
    expect(lockLabel('Plans')).toBe('Who can use "Plans"');
    expect(lockLabel('Notes')).not.toBe(lockLabel('Plans'));
  });

  it('falls back to a plain label while the name is not known', () => {
    expect(lockLabel(null)).toBe('Who can use this collection');
    expect(lockLabel('   ')).toBe('Who can use this collection');
  });
});

describe('the confirmation copy for Open to everyone', () => {
  it('labels the button that asks and the button that confirms differently, so a screen reader can tell them apart', () => {
    expect(OPEN_BUTTON_LABEL).toBe('Open to everyone');
    expect(OPEN_CONFIRM_BUTTON_LABEL).not.toBe(OPEN_BUTTON_LABEL);
    expect(OPEN_CONFIRM_BUTTON_LABEL).toContain('open');
  });
  const text = openConfirmLines('Plans').join(' ');
  it('says who can see it afterwards, that nothing is deleted, and that it cannot be undone automatically', () => {
    expect(text).toContain('everyone in the workspace can see and edit "Plans"');
    expect(text).toContain('Nothing in it is deleted');
    expect(text).toContain("can't be undone automatically");
  });
  it('says who can limit it again, and does not put quotes round a name it does not know', () => {
    expect(text).toContain('Only the workspace owner, a workspace admin or the person who created the collection can limit it again');
    expect(openConfirmLines(null)[0]).toBe('After this, everyone in the workspace can see and edit this collection.');
  });
  it('says the levels people hold are lost', () => {
    expect(text).toContain('Admin, Editor and Viewer levels people hold now are lost');
  });
});
