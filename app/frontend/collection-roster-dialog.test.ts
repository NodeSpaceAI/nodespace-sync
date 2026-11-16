// The roster dialog of a collection, with the plugin mocked at the Tauri boundary. The tests act as
// the collection's admin, the owner as backstop, and someone restricting an open collection.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import Dialog from './collection-roster-dialog.svelte';
import { OPEN_BUTTON_LABEL, OPEN_CONFIRM_BUTTON_LABEL, type CollectionAdminState, type CollectionMember } from './collection-admin';
import { closeRoster, forgetSession, invalidateStates, onSessionStatus, openRoster, rosterTarget } from './collab-store';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));
vi.mock('@tauri-apps/api/event', () => ({ listen: vi.fn(async () => () => {}) }));

const P = 'plugin:nodespace-sync|';
const DIRECTORY = [
  { person_id: 'p-ann', email: 'ann@example.com', role: 'owner', status: 'active' },
  { person_id: 'p-bob', email: 'bob@example.com', role: 'member', status: 'active' },
  { person_id: 'p-cy', email: 'cy@example.com', role: 'member', status: 'active' },
  { person_id: 'p-di', email: 'di@example.com', role: 'member', status: 'active' }
];
const admin: CollectionAdminState = { caller_is_admin: true, has_active_admin: true, is_restricted: true, is_private: false, caller_may_restrict: true, caller_is_backstop: false };

type World = { state: CollectionAdminState; members: CollectionMember[]; refuse: Record<string, unknown>; directoryFails?: boolean };
let world: World;

function plugin(over: Partial<World> = {}) {
  world = {
    state: { ...admin },
    members: [
      { person_id: 'p-ann', permission: 'admin' },
      { person_id: 'p-bob', permission: 'modify' },
      { person_id: 'p-cy', permission: 'readOnly' }
    ],
    refuse: {},
    ...over
  };
  mockInvoke.mockImplementation(async (command: string, args?: Record<string, string>) => {
    const name = command.slice(P.length);
    if (world.refuse[name]) throw world.refuse[name];
    switch (name) {
      case 'collection_admin_state':
        return world.state;
      case 'list_members':
        return { members: world.members, stakeholder_gate_allows_caller: null };
      case 'list_tenant_members':
        if (world.directoryFails) throw 'The request timed out. Try again.';
        return DIRECTORY;
      case 'set_member': {
        const rest = world.members.filter((m) => m.person_id !== args!.personId);
        world.members = [...rest, { person_id: args!.personId, permission: args!.permission }];
        // The first member restricts an open collection; the actor becomes its admin.
        // An admin on a collection that had none ends the owner's backstop.
        if (args!.permission === 'admin') world.state = { ...world.state, has_active_admin: true };
        if (!world.state.is_restricted) world.state = { ...world.state, is_restricted: true, caller_is_admin: true, has_active_admin: true };
        return undefined;
      }
      case 'remove_member':
        world.members = world.members.filter((m) => m.person_id !== args!.personId);
        return undefined;
      case 'open_collection_to_everyone':
        world.members = [];
        world.state = { ...world.state, is_restricted: false, caller_is_admin: false, has_active_admin: false, caller_may_restrict: false };
        return undefined;
      default:
        return undefined;
    }
  });
}
const calls = (name: string) => mockInvoke.mock.calls.filter((c) => c[0] === `${P}${name}`);
const writes = () => mockInvoke.mock.calls.map((c) => String(c[0]).slice(P.length)).filter((n) => ['set_member', 'remove_member', 'open_collection_to_everyone'].includes(n));
const rowOf = (email: string) => Array.from(document.querySelectorAll('[data-testid="roster-row"]')).find((r) => r.textContent?.includes(email)) as HTMLElement;
const levelSelect = (email: string) => rowOf(email).querySelector('select') as HTMLSelectElement;

async function open(id = 'c-1') {
  render(Dialog);
  openRoster(id);
  await screen.findByTestId('roster-title');
  await waitFor(() => expect(screen.queryByTestId('roster-loading')).toBeNull());
}

describe('the roster dialog', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    invalidateStates();
    forgetSession();
    closeRoster();
  });

  describe('while offline', () => {
    const me = (state_name: string) => onSessionStatus({ state_name, user_email: 'ann@example.com' });
    const cut = () => mockInvoke.mockImplementation(async () => { throw 'The request timed out. Try again.'; });

    it('keeps the open dialog as it was, marked offline, with every change off', async () => {
      plugin();
      me('CONNECTED');
      await open();
      expect(screen.queryByTestId('roster-offline')).toBeNull();
      me('CONNECTING');
      await waitFor(() => expect(screen.getByTestId('roster-offline')).toBeTruthy());
      expect(rowOf('bob@example.com')).toBeTruthy();
      expect(levelSelect('bob@example.com').disabled).toBe(true);
      expect((screen.getByLabelText('Remove bob@example.com from this collection') as HTMLButtonElement).disabled).toBe(true);
      expect((screen.getByTestId('open-to-everyone') as HTMLButtonElement).disabled).toBe(true);
      expect(writes()).toEqual([]);
    });

    it('opens on the last roster it read when the reads fail, read-only; back online it reads again and offers the changes', async () => {
      plugin();
      me('CONNECTED');
      await open();
      closeRoster();
      await waitFor(() => expect(screen.queryByTestId('roster-dialog')).toBeNull());
      me('DISCONNECTED');
      cut();
      const reads = calls('list_members').length;
      openRoster('c-1');
      await waitFor(() => expect(calls('list_members').length).toBeGreaterThan(reads));
      await waitFor(() => expect(screen.getByTestId('roster-offline')).toBeTruthy());
      await waitFor(() => expect(rowOf('bob@example.com')).toBeTruthy());
      expect(screen.queryByTestId('roster-failed')).toBeNull();
      expect(levelSelect('bob@example.com').disabled).toBe(true);
      plugin();
      const before = calls('list_members').length;
      me('CONNECTED');
      await waitFor(() => expect(calls('list_members').length).toBeGreaterThan(before));
      await waitFor(() => expect(screen.queryByTestId('roster-offline')).toBeNull());
      await waitFor(() => expect(levelSelect('bob@example.com').disabled).toBe(false));
    });

    it('says the read failed when nothing was read before', async () => {
      plugin();
      me('DISCONNECTED');
      cut();
      render(Dialog);
      openRoster('c-never');
      await screen.findByTestId('roster-failed');
    });
  });

  it('shows each member with their level as Admin, Editor or Viewer, read through ListMembers', async () => {
    plugin();
    await open('c-9');
    expect(calls('list_members')[0][1]).toEqual({ collectionId: 'c-9' });
    const rows = Array.from(document.querySelectorAll('[data-testid="roster-row"]'));
    expect(rows.map((r) => [r.getAttribute('data-permission'), (r.querySelector('select') as HTMLSelectElement).selectedOptions[0].textContent])).toEqual([
      ['admin', 'Admin'],
      ['modify', 'Editor'],
      ['readOnly', 'Viewer']
    ]);
    expect(rowOf('ann@example.com')).toBeTruthy();
  });

  it('changes a level through set_member with the matching tier and then reads the roster again', async () => {
    plugin();
    await open();
    const before = calls('list_members').length;
    await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'readOnly' } });
    await waitFor(() => expect(calls('set_member')).toHaveLength(1));
    expect(calls('set_member')[0][1]).toEqual({ collectionId: 'c-1', personId: 'p-bob', permission: 'readOnly' });
    await waitFor(() => expect(calls('list_members').length).toBeGreaterThan(before));
    await waitFor(() => expect(screen.getByTestId('roster-notice').textContent).toContain('bob@example.com is now Viewer'));
    expect(levelSelect('bob@example.com').value).toBe('readOnly');
  });

  it('takes one change after another: the controls are free again once each is read back', async () => {
    plugin();
    await open();
    await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'readOnly' } });
    await waitFor(() => expect(levelSelect('bob@example.com').disabled).toBe(false));
    await fireEvent.change(levelSelect('cy@example.com'), { target: { value: 'modify' } });
    await waitFor(() => expect(calls('set_member')).toHaveLength(2));
    await waitFor(() => expect(levelSelect('cy@example.com').disabled).toBe(false));
    expect(calls('set_member')[1][1]).toEqual({ collectionId: 'c-1', personId: 'p-cy', permission: 'modify' });
  });

  it('removes a person from the collection through remove_member', async () => {
    plugin();
    await open();
    await fireEvent.click(screen.getByRole('button', { name: 'Remove cy@example.com from this collection' }));
    await waitFor(() => expect(calls('remove_member')).toHaveLength(1));
    expect(calls('remove_member')[0][1]).toEqual({ collectionId: 'c-1', personId: 'p-cy' });
    await waitFor(() => expect(rowOf('cy@example.com')).toBeUndefined());
  });

  it('shows the last-admin refusal in the docs\' words with the way out, and keeps the roster as the database has it', async () => {
    plugin({ refuse: { set_member: 'cannot remove or demote the last admin of restricted collection c-1' } });
    await open();
    await fireEvent.change(levelSelect('ann@example.com'), { target: { value: 'modify' } });
    const message = await screen.findByTestId('roster-error-message');
    expect(message.textContent).toBe("You can't remove or demote the last admin of this collection.");
    expect(screen.getByTestId('roster-error-guidance').textContent).toContain('Make someone else an admin first');
    expect(levelSelect('ann@example.com').value).toBe('admin');
  });

  it('shows the last-admin refusal for a removal too', async () => {
    plugin({ refuse: { remove_member: 'cannot remove or demote the last admin of restricted collection c-1' } });
    await open();
    await fireEvent.click(screen.getByRole('button', { name: 'Remove ann@example.com from this collection' }));
    expect((await screen.findByTestId('roster-error-message')).textContent).toBe("You can't remove or demote the last admin of this collection.");
  });

  it('maps an access_refused refusal to a plain sentence and reads the state again', async () => {
    plugin({ refuse: { set_member: { marker: 'access_refused', message: 'not authorized to change members of collection c-1' } } });
    await open();
    const asked = calls('collection_admin_state').length;
    await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'readOnly' } });
    expect((await screen.findByTestId('roster-error-message')).textContent).toBe("You don't have permission to change who can use this collection.");
    await waitFor(() => expect(calls('collection_admin_state').length).toBeGreaterThan(asked));
  });

  it('tells a refusal by the access_refused marker the plugin sends, not by what the database wrote', async () => {
    plugin({ refuse: { set_member: { marker: 'access_refused', message: 'wording that no phrase list knows' } } });
    await open();
    await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'readOnly' } });
    expect((await screen.findByTestId('roster-error-message')).textContent).toBe("You don't have permission to change who can use this collection.");
    expect(screen.getByTestId('roster-error-guidance').textContent).toContain('access may have changed');
  });

  it("tells a refusal by the hint the plugin sends, whatever words the database used, and keeps the words as the fallback", async () => {
    plugin({ refuse: { remove_member: { message: 'wording that no phrase list knows', hint: 'last_admin' } } });
    await open();
    await fireEvent.click(screen.getByRole('button', { name: 'Remove ann@example.com from this collection' }));
    expect((await screen.findByTestId('roster-error-message')).textContent).toBe("You can't remove or demote the last admin of this collection.");
    expect(screen.getByTestId('roster-error-guidance').textContent).toContain('Make someone else an admin first');
  });

  it('tells the same refusal by its words when the database sent no hint', async () => {
    plugin({ refuse: { remove_member: { message: 'cannot remove or demote the last admin of restricted collection c-1' } } });
    await open();
    await fireEvent.click(screen.getByRole('button', { name: 'Remove ann@example.com from this collection' }));
    expect((await screen.findByTestId('roster-error-message')).textContent).toBe("You can't remove or demote the last admin of this collection.");
  });

  it('shows a refusal without the marker as the database wrote it, even when it sounds like a permission refusal', async () => {
    plugin({ refuse: { set_member: 'not authorized to change members of collection c-1' } });
    await open();
    await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'readOnly' } });
    expect((await screen.findByTestId('roster-error-message')).textContent).toBe('not authorized to change members of collection c-1');
  });

  it('shows the plugin\'s { message } failure of a read as its message, not as an object', async () => {
    plugin({ refuse: { list_members: { marker: 'access_refused', message: 'x' } } });
    render(Dialog);
    openRoster('c-1');
    expect((await screen.findByTestId('roster-failed')).textContent).toBe("You don't have permission to change who can use this collection.");
  });

  it('removes the controls when the refusal came because the caller lost the right meanwhile', async () => {
    plugin({ refuse: { remove_member: { marker: 'access_refused', message: 'not authorized to change members of collection c-1' } } });
    await open();
    world.state = { ...world.state, caller_is_admin: false, caller_may_restrict: false };
    await fireEvent.click(screen.getByRole('button', { name: 'Remove bob@example.com from this collection' }));
    await screen.findByTestId('roster-not-allowed');
    expect(screen.queryByTestId('roster-list')).toBeNull();
    expect(screen.queryByTestId('open-to-everyone')).toBeNull();
  });

  describe('adding a person', () => {
    it('offers the workspace members who are not on the list, at a level, and adds through set_member', async () => {
      plugin();
      await open();
      const person = screen.getByTestId('roster-person') as HTMLSelectElement;
      expect(Array.from(person.options).map((o) => o.textContent)).toEqual(['Choose a person', 'di@example.com']);
      await fireEvent.change(person, { target: { value: 'p-di' } });
      await fireEvent.change(screen.getByTestId('roster-new-level'), { target: { value: 'readOnly' } });
      await fireEvent.click(screen.getByRole('button', { name: 'Add' }));
      await waitFor(() => expect(calls('set_member')).toHaveLength(1));
      expect(calls('set_member')[0][1]).toEqual({ collectionId: 'c-1', personId: 'p-di', permission: 'readOnly' });
      await waitFor(() => expect(rowOf('di@example.com')).toBeTruthy());
    });

    it('has no invite, email or workspace-removal control: people are added in the People section', async () => {
      plugin();
      await open();
      expect(document.querySelectorAll('input')).toHaveLength(0);
      expect(screen.queryByText(/invite/i)).toBeNull();
      expect(screen.getByTestId('roster-people-elsewhere').textContent).toContain('Settings');
      expect(calls('add_person')).toHaveLength(0);
    });

    it('offers the first member of an open collection only when the database lets the caller restrict it', async () => {
      plugin({ state: { ...admin, is_restricted: false, caller_is_admin: false, has_active_admin: false, caller_may_restrict: true }, members: [] });
      await open();
      expect(screen.getByRole('button', { name: 'Add' })).toBeTruthy();
      expect(screen.getByText('Add the first person')).toBeTruthy();
      expect(screen.getByTestId('roster-explanation').textContent).toContain('you become its admin');
      expect(screen.queryByTestId('open-to-everyone')).toBeNull();
    });

    it('offers nothing to add to an open collection when the caller may not restrict it', async () => {
      plugin({ state: { ...admin, is_restricted: false, caller_is_admin: false, has_active_admin: false, caller_may_restrict: false }, members: [] });
      await open();
      expect(screen.queryByRole('button', { name: 'Add' })).toBeNull();
      expect(screen.queryByTestId('roster-add-form')).toBeNull();
      expect(screen.getByTestId('roster-not-allowed')).toBeTruthy();
    });

    it('hides the Admin level where the caller may not grant admin, and offers it where they may', async () => {
      plugin({ state: { ...admin, caller_may_restrict: false } });
      await open();
      expect(screen.queryByTestId('roster-add-form')).toBeNull();
      expect(Array.from(levelSelect('bob@example.com').options).map((o) => o.textContent)).toEqual(['Editor', 'Viewer']);
      cleanup();
      closeRoster();
      invalidateStates();
      plugin();
      await open();
      expect(Array.from((screen.getByTestId('roster-new-level') as HTMLSelectElement).options).map((o) => o.textContent)).toEqual(['Admin', 'Editor', 'Viewer']);
    });
  });

  describe('as the owner acting as the backstop', () => {
    it('says why the controls are there, and lets the owner assign an admin', async () => {
      plugin({ state: { ...admin, caller_is_admin: false, caller_is_backstop: true, has_active_admin: false }, members: [{ person_id: 'p-bob', permission: 'modify' }] });
      await open();
      expect(screen.getByTestId('roster-backstop').textContent).toContain('no admin');
      await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'admin' } });
      await waitFor(() => expect(calls('set_member')[0][1]).toEqual({ collectionId: 'c-1', personId: 'p-bob', permission: 'admin' }));
      // The collection has an active admin now, so the owner's backstop is over.
      await waitFor(() => expect(screen.queryByTestId('roster-backstop')).toBeNull());
    });
  });

  describe('Open to everyone', () => {
    it('asks first: nothing is sent before the confirmation, and Cancel sends nothing', async () => {
      plugin();
      await open();
      await fireEvent.click(screen.getByTestId('open-to-everyone'));
      const text = (await screen.findByTestId('open-confirm-text')).textContent ?? '';
      expect(text).toContain('everyone in the workspace can see and edit');
      expect(text).toContain('Nothing in it is deleted');
      expect(text).toContain("can't be undone automatically");
      expect(writes()).toEqual([]);
      await fireEvent.click(screen.getByTestId('open-cancel'));
      await waitFor(() => expect(screen.queryByTestId('open-confirm-text')).toBeNull());
      expect(writes()).toEqual([]);
    });

    it('labels the confirming button differently from the button that opened the confirmation', async () => {
      plugin();
      await open();
      const opener = screen.getByTestId('open-to-everyone');
      expect(opener.textContent?.trim()).toBe(OPEN_BUTTON_LABEL);
      await fireEvent.click(opener);
      const confirm = await screen.findByTestId('open-confirm-yes');
      expect(confirm.textContent?.trim()).toBe(OPEN_CONFIRM_BUTTON_LABEL);
      expect(confirm.textContent?.trim()).not.toBe(opener.textContent?.trim());
    });

    it('puts the keyboard focus on Cancel, not on the destructive button', async () => {
      plugin();
      await open();
      await fireEvent.click(screen.getByTestId('open-to-everyone'));
      await screen.findByTestId('open-confirm-text');
      await waitFor(() => expect(document.activeElement).toBe(screen.getByTestId('open-cancel')));
    });

    it('calls open_collection_to_everyone once after the confirmation, then shows the collection as open', async () => {
      plugin();
      await open();
      await fireEvent.click(screen.getByTestId('open-to-everyone'));
      await fireEvent.click(await screen.findByTestId('open-confirm-yes'));
      await waitFor(() => expect(calls('open_collection_to_everyone')).toHaveLength(1));
      expect(calls('open_collection_to_everyone')[0][1]).toEqual({ collectionId: 'c-1' });
      await waitFor(() => expect(screen.getByTestId('roster-notice').textContent).toBe('This collection is now open to everyone in the workspace.'));
      // The admin is an ordinary member of an open collection now: no list, no controls, and the dialog says why.
      expect(screen.getByTestId('roster-not-allowed').textContent).toContain('nothing more to change');
      expect(screen.queryByTestId('roster-list')).toBeNull();
    });

    it('is not offered on an open collection, to a plain member, or on a private collection', async () => {
      plugin({ state: { ...admin, is_restricted: false, caller_is_admin: false, has_active_admin: false } });
      await open();
      expect(screen.queryByTestId('open-to-everyone')).toBeNull();
      cleanup();
      closeRoster();
      invalidateStates();
      plugin({ state: { ...admin, is_private: true } });
      await open();
      expect(screen.queryByTestId('open-to-everyone')).toBeNull();
      expect(screen.getByTestId('roster-private')).toBeTruthy();
      expect(screen.queryByTestId('roster-list')).toBeNull();
    });

    it("shows the database's refusal (for example a collection that holds chats) in plain words", async () => {
      plugin({ refuse: { open_collection_to_everyone: 'collection c-1 holds chat nodes and cannot be opened to everyone' } });
      await open();
      await fireEvent.click(screen.getByTestId('open-to-everyone'));
      await fireEvent.click(await screen.findByTestId('open-confirm-yes'));
      expect((await screen.findByTestId('roster-error-message')).textContent).toBe('This collection holds AI chats and cannot be opened to everyone.');
    });
  });

  describe('failures and isolation', () => {
    it('says so when the workspace could not say what the caller may do, and offers no control', async () => {
      plugin({ refuse: { collection_admin_state: 'This version of NodeSpace Sync does not support that yet. Update NodeSpace Sync and try again.' } });
      render(Dialog);
      openRoster('c-1');
      expect((await screen.findByTestId('roster-failed')).textContent).toContain("could not say what you may do");
      expect(document.querySelectorAll('select, [data-testid="open-to-everyone"]')).toHaveLength(0);
    });

    it('shows names as unknown ids rather than failing when the workspace list cannot be read', async () => {
      plugin({ directoryFails: true });
      await open();
      expect(document.querySelector('[data-testid="roster-row"]')?.textContent).toContain('Unknown person (p-ann)');
      expect(screen.getByTestId('roster-directory-failed').textContent).toContain('could not be read');
    });

    it('a reply that is not a roster is a failed read, not a crash', async () => {
      plugin();
      mockInvoke.mockImplementation(async (c: string) => (c === `${P}collection_admin_state` ? world.state : c === `${P}list_members` ? 'garbage' : []));
      render(Dialog);
      openRoster('c-1');
      expect((await screen.findByTestId('roster-failed')).textContent).toBe('Unexpected reply.');
    });

    it('a part that throws while rendering is replaced by a message and the dialog stays', async () => {
      const error = vi.spyOn(console, 'error').mockImplementation(() => {});
      plugin();
      // A member whose tier is not a string makes the row's level select throw while it renders.
      world.members = [{ person_id: 'p-ann', permission: { toString: () => { throw new Error('boom'); } } as unknown as string }];
      render(Dialog);
      openRoster('c-1');
      expect((await screen.findByTestId('roster-broken')).textContent).toContain('Something went wrong');
      expect(screen.getByTestId('roster-dialog')).toBeTruthy();
      expect(error).toHaveBeenCalled();
      error.mockRestore();
    });
  });

  describe('while and after a change', () => {
    it('can be closed while the answers are being read again, but not while a change is being sent', async () => {
      plugin();
      await open();
      // The write is held: the dialog cannot be closed (Escape does nothing).
      let release: () => void = () => {};
      const held = new Promise<void>((resolve) => (release = resolve));
      const inner = mockInvoke.getMockImplementation()!;
      mockInvoke.mockImplementation(async (command: string, args?: Record<string, string>) => {
        if (command === `${P}set_member`) await held;
        return inner(command, args);
      });
      await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'readOnly' } });
      await waitFor(() => expect(levelSelect('bob@example.com').disabled).toBe(true));
      await fireEvent.keyDown(screen.getByTestId('roster-dialog'), { key: 'Escape' });
      expect(screen.queryByTestId('roster-dialog')).toBeTruthy();
      expect(screen.queryByRole('button', { name: /close/i })).toBeNull();
      // The write is done; the re-read hangs. Now Escape closes.
      mockInvoke.mockImplementation(async (command: string, args?: Record<string, string>) => {
        if (command === `${P}list_members`) return new Promise(() => {});
        return inner(command, args);
      });
      release();
      await waitFor(() => expect(calls('set_member')).toHaveLength(1));
      await waitFor(() => expect(calls('list_members').length).toBeGreaterThan(1));
      // The close button is there and works (it is not there while the write is being sent).
      await fireEvent.click(screen.getByRole('button', { name: /close/i }));
      await waitFor(() => expect(screen.queryByTestId('roster-dialog')).toBeNull());
      // ...and the shared state agrees that it is closed.
      expect(rosterTarget()).toBeUndefined();
    });

    it('still says the change went through when the list cannot be read again afterwards', async () => {
      plugin();
      await open();
      const inner = mockInvoke.getMockImplementation()!;
      let afterWrite = false;
      mockInvoke.mockImplementation(async (command: string, args?: Record<string, string>) => {
        if (command === `${P}list_members` && afterWrite) throw 'The request timed out. Try again.';
        const result = await inner(command, args);
        if (command === `${P}set_member`) afterWrite = true;
        return result;
      });
      await fireEvent.change(levelSelect('bob@example.com'), { target: { value: 'readOnly' } });
      await screen.findByTestId('roster-failed');
      expect(screen.getByTestId('roster-notice').textContent).toContain('bob@example.com is now Viewer');
    });

    it('moves the keyboard focus to what the change said, since the control that was used may be gone', async () => {
      plugin();
      await open();
      await fireEvent.click(screen.getByRole('button', { name: 'Remove cy@example.com from this collection' }));
      await waitFor(() => expect(document.activeElement).toBe(screen.getByTestId('roster-notice')));
      expect(screen.getByTestId('roster-notice').textContent).toContain('cy@example.com was removed');
    });

    it('moves the focus to the refusal when the change was refused', async () => {
      plugin({ refuse: { remove_member: 'cannot remove or demote the last admin of restricted collection c-1' } });
      await open();
      await fireEvent.click(screen.getByRole('button', { name: 'Remove ann@example.com from this collection' }));
      await waitFor(() => expect(document.activeElement).toBe(screen.getByTestId('roster-error')));
    });
  });

  it('gives the focus back to the lock it was opened from when it closes', async () => {
    plugin();
    const lock = document.createElement('button');
    lock.dataset.testid = 'collection-lock';
    lock.setAttribute('data-testid', 'collection-lock');
    lock.setAttribute('data-collection-id', 'c-1');
    document.body.append(lock);
    await open('c-1');
    await fireEvent.keyDown(screen.getByTestId('roster-dialog'), { key: 'Escape' });
    await waitFor(() => expect(screen.queryByTestId('roster-dialog')).toBeNull());
    await waitFor(() => expect(document.activeElement).toBe(lock));
    lock.remove();
  });

  it('opens with the focus on the dialog itself, not on a button', async () => {
    plugin();
    await open();
    await waitFor(() => expect(document.activeElement).toBe(screen.getByTestId('roster-dialog')));
  });

  it('names a collection it cannot find without quotes', async () => {
    plugin();
    await open();
    expect(screen.getByTestId('roster-title').textContent).toBe('Who can use this collection');
  });

  it('tells an open collection with nobody to add apart from a restricted one with everybody on it', async () => {
    plugin({ state: { ...admin, is_restricted: false, caller_is_admin: false, has_active_admin: false, caller_may_restrict: true }, members: [] });
    const inner = mockInvoke.getMockImplementation()!;
    mockInvoke.mockImplementation(async (c: string, a?: Record<string, string>) => (c === `${P}list_tenant_members` ? [] : inner(c, a)));
    await open();
    expect(screen.getByTestId('roster-nobody-left').textContent).toBe('There is nobody else in the workspace to add yet.');
  });

  it('closes with Escape and forgets the collection', async () => {
    plugin();
    await open();
    await fireEvent.keyDown(screen.getByTestId('roster-dialog'), { key: 'Escape' });
    await waitFor(() => expect(screen.queryByTestId('roster-dialog')).toBeNull());
  });
});
