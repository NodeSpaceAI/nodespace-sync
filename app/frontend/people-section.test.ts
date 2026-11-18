// The People section, with the plugin mocked at the Tauri boundary. The tests act as each role:
// what the section renders, which commands it calls, and that a refusal is shown as given.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import PeopleSection from './people-section.svelte';
import type { SyncStatus } from './account';
import { INTENT_POLL_MS, REFRESH_INTERVAL_MS, type Member, type PersonEntry } from './people';
import type { IntentEntry } from './people-queue';

const mockInvoke = vi.fn();
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const noEmit = () => {};
let emit: (status: SyncStatus) => void = noEmit;
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (_event: string, handler: (e: { payload: SyncStatus }) => void) => {
    emit = (payload) => handler({ payload });
    return () => {};
  })
}));

const P = 'plugin:nodespace-sync|';
const connected = (email: string): SyncStatus => ({ state: 6, state_name: 'CONNECTED', detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: email });
const member = (over: Partial<Member>): Member => ({ person_id: 'id', email: 'x@example.com', role: 'member', status: 'active', ...over });
const entry = (over: Partial<PersonEntry>): PersonEntry => ({ email: 'x@example.com', role: 'member', status: 'active', claimed: true, person_node_id: `pid-${over.email ?? 'x@example.com'}`, ...over });

type World = { me: string; roster: Member[]; people: PersonEntry[]; overrides?: Record<string, (args?: unknown) => unknown> };

/** Answers the plugin commands for one workspace; `overrides` replace single commands. */
function plugin(world: World) {
  mockInvoke.mockImplementation(async (command: string, args?: unknown) => {
    const override = world.overrides?.[command];
    if (override) return override(args);
    switch (command) {
      case `${P}current_status`:
        return connected(world.me);
      case `${P}subscribe_status`:
        return undefined;
      case `${P}list_tenant_members`:
        return world.roster;
      case `${P}list_people`:
        return world.people;
      case `${P}add_person`:
        return { outcome: 'added', email: (args as { email: string }).email, role: (args as { role: string }).role, person_node_id: 'new' };
      default:
        return undefined;
    }
  });
}

const calls = (command: string) => mockInvoke.mock.calls.filter((c) => c[0] === `${P}${command}`);
const rowFor = (email: string) => document.querySelector(`[data-testid="people-row"][data-email="${email}"]`) as HTMLElement;

/** Queries inside one row (the host API's testing entry has no `within`). */
function within(root: HTMLElement) {
  const named = (name: string | RegExp) =>
    Array.from(root.querySelectorAll('button')).filter((b) => {
      const text = (b.textContent ?? '').trim();
      return typeof name === 'string' ? text === name : name.test(text);
    }) as HTMLButtonElement[];
  return {
    queryAllByRole: (_role: string) => Array.from(root.querySelectorAll('button')),
    getByRole: (_role: string, o: { name: string }) => {
      const found = named(o.name);
      if (found.length !== 1) throw new Error(`expected one button "${o.name}" in the row, found ${found.length}`);
      return found[0];
    },
    queryByRole: (_role: string, o: { name: string | RegExp }) => named(o.name)[0] ?? null,
    getByTestId: (id: string) => {
      const el = root.querySelector(`[data-testid="${id}"]`);
      if (!el) throw new Error(`no ${id} in the row`);
      return el as HTMLElement;
    },
    queryByTestId: (id: string) => root.querySelector(`[data-testid="${id}"]`)
  };
}

const OWNER = member({ person_id: 'p-owner', email: 'owner@example.com', role: 'owner' });
const ADMIN = member({ person_id: 'p-admin', email: 'admin@example.com', role: 'tenant_admin' });
const BOUND = member({ person_id: 'p-bound', email: 'bound@example.com' });
const LIST = [
  entry({ email: 'owner@example.com', role: 'owner', person_node_id: 'p-owner' }),
  entry({ email: 'admin@example.com', role: 'tenant_admin', person_node_id: 'p-admin' }),
  entry({ email: 'bound@example.com', person_node_id: 'p-bound' }),
  entry({ email: 'waiting@example.com', claimed: false, person_node_id: 'p-waiting' }),
  entry({ email: 'gone@example.com', status: 'removed', person_node_id: 'p-gone' })
];
const ROSTER = [OWNER, ADMIN, BOUND];

describe('the People section', () => {
  beforeEach(() => {
    cleanup();
    mockInvoke.mockReset();
    emit = noEmit;
  });

  it('is not rendered for a plain member, whose list is never even requested', async () => {
    plugin({ me: 'bound@example.com', roster: ROSTER, people: LIST });
    const { container } = render(PeopleSection);
    await waitFor(() => expect(calls('list_tenant_members')).toHaveLength(1));
    await new Promise((r) => setTimeout(r, 20));
    expect(screen.queryByTestId('people-section')).toBeNull();
    expect(container.textContent?.trim()).toBe('');
    expect(calls('list_people')).toHaveLength(0);
  });

  it('is not rendered when the role is unknown: the roster fails, or does not carry the address', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST, overrides: { [`${P}list_tenant_members`]: () => { throw 'daemon down'; } } });
    const first = render(PeopleSection);
    await waitFor(() => expect(calls('list_tenant_members')).toHaveLength(1));
    await new Promise((r) => setTimeout(r, 20));
    expect(screen.queryByTestId('people-section')).toBeNull();
    first.unmount();

    mockInvoke.mockReset();
    plugin({ me: 'stranger@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await waitFor(() => expect(calls('list_tenant_members')).toHaveLength(1));
    await new Promise((r) => setTimeout(r, 20));
    expect(screen.queryByTestId('people-section')).toBeNull();
    expect(calls('list_people')).toHaveLength(0);
  });

  it('is not rendered when nobody is signed in', async () => {
    plugin({ me: '', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await new Promise((r) => setTimeout(r, 30));
    expect(screen.queryByTestId('people-section')).toBeNull();
    expect(calls('list_tenant_members')).toHaveLength(0);
  });

  it('a tenant admin sees the list but no role select, no change-role control and no control on an admin row', async () => {
    plugin({ me: 'admin@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findByTestId('people-section');
    await screen.findAllByTestId('people-row');

    expect(screen.queryByTestId('people-role-select')).toBeNull();
    expect(screen.queryByRole('button', { name: /make admin|make member/i })).toBeNull();
    // Rows: the owner, the admin themself, and the other admin-free rows.
    expect(within(rowFor('owner@example.com')).queryAllByRole('button')).toHaveLength(0);
    expect(within(rowFor('admin@example.com')).queryAllByRole('button')).toHaveLength(0);
    expect(within(rowFor('bound@example.com')).getByRole('button', { name: 'Remove' })).toBeTruthy();
    expect(within(rowFor('waiting@example.com')).getByRole('button', { name: 'Remove' })).toBeTruthy();
    expect(within(rowFor('waiting@example.com')).queryByTestId('people-role-note')).toBeNull();
    expect(screen.getByTestId('people-section').getAttribute('data-viewer')).toBe('tenant_admin');
  });

  it('a tenant admin sees no remove on a tenant admin row even when the list carries a second admin', async () => {
    const roster = [OWNER, ADMIN, member({ person_id: 'p-2', email: 'second@example.com', role: 'tenant_admin' })];
    const list = [entry({ email: 'admin@example.com', role: 'tenant_admin' }), entry({ email: 'second@example.com', role: 'tenant_admin' })];
    plugin({ me: 'admin@example.com', roster, people: list });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    expect(within(rowFor('second@example.com')).queryAllByRole('button')).toHaveLength(0);
  });

  it('the owner sees the admin option, role changes for people who signed in, and a note for those who did not', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');

    const select = screen.getByTestId('people-role-select') as HTMLSelectElement;
    expect([...select.options].map((o) => o.value)).toEqual(['member', 'tenant_admin']);
    expect(within(rowFor('bound@example.com')).getByRole('button', { name: 'Make admin' })).toBeTruthy();
    expect(within(rowFor('admin@example.com')).getByRole('button', { name: 'Make member' })).toBeTruthy();
    expect(within(rowFor('waiting@example.com')).queryByRole('button', { name: /make/i })).toBeNull();
    expect(within(rowFor('waiting@example.com')).getByTestId('people-role-note').textContent).toContain('after this person has signed in');
    // Nobody removes the owner, and the owner does not remove themself.
    expect(within(rowFor('owner@example.com')).queryAllByRole('button')).toHaveLength(0);
  });

  it('a role change sends the person id of the list row, not an id the roster carries for the same address', async () => {
    // The roster deliberately disagrees: only the list's own id may be sent.
    const roster = [OWNER, ADMIN, member({ person_id: 'WRONG-roster-id', email: 'bound@example.com' })];
    plugin({ me: 'owner@example.com', roster, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Make admin' }));
    await fireEvent.click(within(screen.getByTestId('people-confirm') as HTMLElement).getByRole('button', { name: 'Change role' }));
    await waitFor(() => expect(calls('set_person_role')).toHaveLength(1));
    expect(calls('set_person_role')[0][1]).toEqual({ personId: 'p-bound', role: 'tenant_admin' });
  });

  it('the owner row comes first from the list, shows Owner and has no controls even for the owner', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    const rows = await screen.findAllByTestId('people-row');
    expect(rows[0].getAttribute('data-email')).toBe('owner@example.com');
    expect(within(rows[0]).getByTestId('people-row-role').textContent).toBe('Owner');
    expect(within(rows[0]).queryAllByRole('button')).toHaveLength(0);
    expect(within(rows[0]).queryByTestId('people-role-note')).toBeNull();
  });

  it('a cloud that sends no person id offers no role change at all', async () => {
    const old = LIST.map(({ person_node_id: _id, ...rest }) => rest as unknown as PersonEntry);
    plugin({ me: 'owner@example.com', roster: ROSTER, people: old });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    expect(screen.queryByRole('button', { name: /make admin|make member/i })).toBeNull();
    expect(within(rowFor('bound@example.com')).getByTestId('people-role-note')).toBeTruthy();
  });

  it('lists email, role and status, with removed people dimmed and offered Add again', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');

    const gone = rowFor('gone@example.com');
    expect(gone.getAttribute('data-status')).toBe('removed');
    expect(gone.className).toContain('opacity-60');
    expect(within(gone).getByTestId('people-row-status').textContent).toContain('Removed');
    expect(within(gone).getByRole('button', { name: 'Add again' })).toBeTruthy();
    expect(within(gone).queryByRole('button', { name: 'Remove' })).toBeNull();
    expect(within(rowFor('waiting@example.com')).getByTestId('people-row-status').textContent).toContain('not signed in yet');
    expect(within(rowFor('bound@example.com')).getByTestId('people-row-status').textContent).toContain('signed in');
    expect(within(rowFor('admin@example.com')).getByTestId('people-row-role').textContent).toBe('Admin');
  });

  it('Add person sends the trimmed lowercase address with the chosen role and then reads the list again', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    const reads = calls('list_people').length;

    await fireEvent.input(screen.getByLabelText('Email address'), { target: { value: '  New.Person@Example.COM ' } });
    const choice = screen.getByTestId('people-role-select') as HTMLSelectElement;
    choice.value = 'tenant_admin';
    await fireEvent(choice, new Event('change', { bubbles: true }));
    await fireEvent.click(screen.getByRole('button', { name: 'Add person' }));

    await waitFor(() => expect(calls('add_person')).toHaveLength(1));
    expect(calls('add_person')[0]).toEqual([`${P}add_person`, { email: 'new.person@example.com', role: 'tenant_admin' }]);
    await screen.findByTestId('people-notice');
    expect(screen.getByTestId('people-notice').textContent).toContain('new.person@example.com was added');
    await waitFor(() => expect(calls('list_people').length).toBeGreaterThan(reads));
    expect((screen.getByLabelText('Email address') as HTMLInputElement).value).toBe('');
  });

  it('a tenant admin adds only members', async () => {
    plugin({ me: 'admin@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.input(screen.getByLabelText('Email address'), { target: { value: 'n@example.com' } });
    await fireEvent.click(screen.getByRole('button', { name: 'Add person' }));
    await waitFor(() => expect(calls('add_person')).toHaveLength(1));
    expect(calls('add_person')[0][1]).toEqual({ email: 'n@example.com', role: 'member' });
  });

  it('a malformed address is refused on the page without a call', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.input(screen.getByLabelText('Email address'), { target: { value: 'not an address' } });
    await fireEvent.click(screen.getByRole('button', { name: 'Add person' }));
    expect((await screen.findByTestId('people-email-error')).textContent).toBe('Enter a valid email address.');
    expect(calls('add_person')).toHaveLength(0);
  });

  it('shows the database refusal verbatim and leaves the list as the database has it', async () => {
    plugin({
      me: 'owner@example.com',
      roster: ROSTER,
      people: LIST,
      overrides: { [`${P}add_person`]: () => { throw 'This person is already in the workspace.'; } }
    });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    const before = screen.getAllByTestId('people-row').map((r) => r.getAttribute('data-email'));

    await fireEvent.input(screen.getByLabelText('Email address'), { target: { value: 'bound@example.com' } });
    await fireEvent.click(screen.getByRole('button', { name: 'Add person' }));

    expect((await screen.findByTestId('people-error')).textContent).toBe('This person is already in the workspace.');
    expect(screen.getAllByTestId('people-row').map((r) => r.getAttribute('data-email'))).toEqual(before);
    // The address stays so it can be corrected.
    expect((screen.getByLabelText('Email address') as HTMLInputElement).value).toBe('bound@example.com');
  });

  it('shows a refusal the page did not expect (a role that changed meanwhile) as the database said it', async () => {
    plugin({
      me: 'admin@example.com',
      roster: ROSTER,
      people: LIST,
      overrides: { [`${P}remove_person`]: () => { throw 'only the workspace owner may remove a tenant admin'; } }
    });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Remove' }));
    await fireEvent.click(within(await screen.findByTestId('people-confirm')).getByRole('button', { name: 'Remove' }));
    expect((await screen.findByTestId('people-error')).textContent).toBe('only the workspace owner may remove a tenant admin');
  });

  it('Remove asks first, says what removal means, and does nothing on Cancel', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');

    await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Remove' }));
    const text = (await screen.findByTestId('people-confirm-text')).textContent ?? '';
    expect(text).toContain('bound@example.com');
    expect(text).toContain('They lose access');
    expect(text).toContain('Nothing is deleted');
    expect(text).toContain('Their device deletes the workspace');
    expect(text).toContain('You can add them again');
    expect(calls('remove_person')).toHaveLength(0);

    await fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(screen.queryByTestId('people-confirm')).toBeNull();
    expect(calls('remove_person')).toHaveLength(0);
  });

  it('Escape closes the Remove confirmation like Cancel, with nothing sent', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Remove' }));
    await screen.findByTestId('people-confirm');

    await fireEvent.keyDown(window, { key: 'Enter' });
    expect(screen.queryByTestId('people-confirm')).not.toBeNull();
    await fireEvent.keyDown(window, { key: 'Escape' });
    expect(screen.queryByTestId('people-confirm')).toBeNull();
    expect(calls('remove_person')).toHaveLength(0);
  });

  it('confirming a removal calls remove_person with the address and reads the list again', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    const reads = calls('list_people').length;
    await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Remove' }));
    await fireEvent.click(within(await screen.findByTestId('people-confirm')).getByRole('button', { name: 'Remove' }));

    await waitFor(() => expect(calls('remove_person')).toHaveLength(1));
    expect(calls('remove_person')[0]).toEqual([`${P}remove_person`, { email: 'bound@example.com' }]);
    await waitFor(() => expect(calls('list_people').length).toBeGreaterThan(reads));
    expect((await screen.findByTestId('people-notice')).textContent).toBe('bound@example.com was removed.');
  });

  it('a role change asks first and then calls set_person_role with the person id of the list row', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');

    await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Make admin' }));
    expect((await screen.findByTestId('people-confirm-text')).textContent).toContain('Make bound@example.com an admin');
    expect(calls('set_person_role')).toHaveLength(0);
    await fireEvent.click(within(screen.getByTestId('people-confirm')).getByRole('button', { name: 'Change role' }));

    await waitFor(() => expect(calls('set_person_role')).toHaveLength(1));
    expect(calls('set_person_role')[0]).toEqual([`${P}set_person_role`, { personId: 'p-bound', role: 'tenant_admin' }]);
  });

  it('demoting an admin sends member', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.click(within(rowFor('admin@example.com')).getByRole('button', { name: 'Make member' }));
    await fireEvent.click(within(await screen.findByTestId('people-confirm')).getByRole('button', { name: 'Change role' }));
    await waitFor(() => expect(calls('set_person_role')).toHaveLength(1));
    expect(calls('set_person_role')[0][1]).toEqual({ personId: 'p-admin', role: 'member' });
  });

  it('Add again re-adds the removed person in the role the row shows and says so', async () => {
    plugin({
      me: 'owner@example.com',
      roster: ROSTER,
      people: LIST,
      overrides: { [`${P}add_person`]: (args) => ({ outcome: 'reactivated', email: (args as { email: string }).email, role: 'member', person_node_id: 'p-gone' }) }
    });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    const listReads = calls('list_people').length;
    await fireEvent.click(within(rowFor('gone@example.com')).getByRole('button', { name: 'Add again' }));
    await waitFor(() => expect(calls('add_person')).toHaveLength(1));
    expect(calls('add_person')[0][1]).toEqual({ email: 'gone@example.com', role: 'member' });
    expect((await screen.findByTestId('people-notice')).textContent).toContain('gone@example.com was added again');
    await waitFor(() => expect(calls('list_people').length).toBeGreaterThan(listReads));
    expect((screen.getByLabelText('Email address') as HTMLInputElement).value).toBe('');
  });

  it('Add again for a removed admin re-adds an admin when the owner does it', async () => {
    const people = [...LIST.slice(0, 4), entry({ email: 'oldadmin@example.com', role: 'tenant_admin', status: 'removed', person_node_id: 'p-oa' })];
    plugin({ me: 'owner@example.com', roster: ROSTER, people });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.click(within(rowFor('oldadmin@example.com')).getByRole('button', { name: 'Add again' }));
    await waitFor(() => expect(calls('add_person')).toHaveLength(1));
    expect(calls('add_person')[0][1]).toEqual({ email: 'oldadmin@example.com', role: 'tenant_admin' });
  });

  it('a refused Add again shows the database text and changes no row', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST, overrides: { [`${P}add_person`]: () => { throw 'seat limit reached'; } } });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.click(within(rowFor('gone@example.com')).getByRole('button', { name: 'Add again' }));
    expect((await screen.findByTestId('people-error')).textContent).toBe('seat limit reached');
    expect(rowFor('gone@example.com').getAttribute('data-status')).toBe('removed');
  });

  describe('keeps the list current while open', () => {
    const statusOf = (email: string) => within(rowFor(email)).getByTestId('people-row-status').textContent ?? '';
    const reads = () => calls('list_people').length;
    const signIn = (world: World) => {
      world.people = world.people.map((p) => (p.email === 'waiting@example.com' ? { ...p, claimed: true } : p));
    };

    async function open(world: World) {
      plugin(world);
      render(PeopleSection);
      await screen.findAllByTestId('people-row');
      await waitFor(() => expect(emit).not.toBe(noEmit));
      expect(statusOf('waiting@example.com')).toContain('not signed in yet');
      return reads();
    }

    it('shows a person as signed in after the window gets focus', async () => {
      const world: World = { me: 'owner@example.com', roster: ROSTER, people: LIST };
      const before = await open(world);
      signIn(world);
      window.dispatchEvent(new Event('focus'));
      await waitFor(() => expect(statusOf('waiting@example.com')).toContain('Active, signed in'));
      expect(reads()).toBe(before + 1);
    });

    it('shows a person as signed in after a Sync status event', async () => {
      const world: World = { me: 'owner@example.com', roster: ROSTER, people: LIST };
      await open(world);
      signIn(world);
      emit(connected('owner@example.com'));
      await waitFor(() => expect(statusOf('waiting@example.com')).toContain('Active, signed in'));
    });

    it('shows a person as signed in on the interval, and stops when the section is gone', async () => {
      // The interval is captured rather than faked, so the test library's own polling keeps running.
      const real = globalThis.setInterval;
      const ticks: Array<{ run: () => void; ms: number; id: unknown }> = [];
      const cleared: unknown[] = [];
      const set = vi.spyOn(globalThis, 'setInterval').mockImplementation(((run: () => void, ms: number) => {
        if (ms !== REFRESH_INTERVAL_MS) return real(run, ms);
        const id = real(() => {}, 1_000_000);
        ticks.push({ run, ms, id });
        return id;
      }) as unknown as typeof setInterval);
      const clear = vi.spyOn(globalThis, 'clearInterval').mockImplementation(((id: unknown) => {
        cleared.push(id);
      }) as unknown as typeof clearInterval);
      try {
        const world: World = { me: 'owner@example.com', roster: ROSTER, people: LIST };
        const before = await open(world);
        const mine = ticks.filter((t) => t.ms === REFRESH_INTERVAL_MS);
        expect(mine).toHaveLength(1);
        signIn(world);
        mine[0].run();
        await waitFor(() => expect(statusOf('waiting@example.com')).toContain('Active, signed in'));
        expect(reads()).toBe(before + 1);
        cleanup();
        expect(cleared).toContain(mine[0].id);
        const after = reads();
        window.dispatchEvent(new Event('focus'));
        await new Promise((r) => setTimeout(r, 20));
        expect(reads()).toBe(after);
      } finally {
        set.mockRestore();
        clear.mockRestore();
        for (const t of ticks) globalThis.clearInterval(t.id as number);
      }
    });

    it('does not read while the window is hidden', async () => {
      const world: World = { me: 'owner@example.com', roster: ROSTER, people: LIST };
      const before = await open(world);
      const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
      try {
        window.dispatchEvent(new Event('focus'));
        emit(connected('owner@example.com'));
        await new Promise((r) => setTimeout(r, 20));
        expect(reads()).toBe(before);
      } finally {
        visibility.mockRestore();
      }
    });

    it('does not start a second read while one is running', async () => {
      let release: () => void = () => {};
      const world: World = { me: 'owner@example.com', roster: ROSTER, people: LIST };
      const before = await open(world);
      world.overrides = { [`${P}list_people`]: () => new Promise((resolve) => { release = () => resolve(world.people); }) };
      window.dispatchEvent(new Event('focus'));
      await waitFor(() => expect(reads()).toBe(before + 1));
      window.dispatchEvent(new Event('focus'));
      emit(connected('owner@example.com'));
      await new Promise((r) => setTimeout(r, 20));
      expect(reads()).toBe(before + 1);
      release();
    });

    it('keeps the rows and shows no error when a refresh fails', async () => {
      const world: World = { me: 'owner@example.com', roster: ROSTER, people: LIST };
      const before = await open(world);
      world.overrides = { [`${P}list_people`]: () => { throw 'daemon down'; } };
      window.dispatchEvent(new Event('focus'));
      await waitFor(() => expect(reads()).toBe(before + 1));
      await new Promise((r) => setTimeout(r, 20));
      expect(screen.queryByTestId('people-load-failed')).toBeNull();
      expect(screen.queryByTestId('people-error')).toBeNull();
      expect(screen.getAllByTestId('people-row').length).toBe(LIST.length);
    });

    it('leaves an open confirmation in place', async () => {
      const world: World = { me: 'owner@example.com', roster: ROSTER, people: LIST };
      const before = await open(world);
      await fireEvent.click(within(rowFor('waiting@example.com')).getByRole('button', { name: 'Remove' }));
      await screen.findByTestId('people-confirm');
      window.dispatchEvent(new Event('focus'));
      await waitFor(() => expect(reads()).toBe(before + 1));
      await new Promise((r) => setTimeout(r, 20));
      expect(screen.queryByTestId('people-confirm')).not.toBeNull();
    });
  });

  it('disables the controls while a call is in flight, so it cannot be sent twice', async () => {
    let release: () => void = () => {};
    plugin({
      me: 'owner@example.com',
      roster: ROSTER,
      people: LIST,
      overrides: { [`${P}add_person`]: () => new Promise((resolve) => { release = () => resolve({ outcome: 'added', email: 'n@example.com', role: 'member', person_node_id: 'x' }); }) }
    });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    await fireEvent.input(screen.getByLabelText('Email address'), { target: { value: 'n@example.com' } });
    await fireEvent.click(screen.getByRole('button', { name: 'Add person' }));
    await waitFor(() => expect((screen.getByRole('button', { name: 'Add person' }) as HTMLButtonElement).disabled).toBe(true));
    await fireEvent.submit(screen.getByTestId('people-add-form'));
    expect(calls('add_person')).toHaveLength(1);
    release();
    await screen.findByTestId('people-notice');
  });

  it('disappears when the person signs out', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    render(PeopleSection);
    await screen.findAllByTestId('people-row');
    emit({ state: 4, state_name: 'AUTH_REQUIRED', detail: 'signed out', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: '' });
    await waitFor(() => expect(screen.queryByTestId('people-section')).toBeNull());
  });

  it('shows the database text when the list is refused and offers no controls', async () => {
    plugin({
      me: 'admin@example.com',
      roster: ROSTER,
      people: LIST,
      overrides: { [`${P}list_people`]: () => { throw 'only an active owner or tenant admin may list people'; } }
    });
    render(PeopleSection);
    expect((await screen.findByTestId('people-load-failed')).textContent).toBe('only an active owner or tenant admin may list people');
    expect(screen.queryAllByTestId('people-row')).toHaveLength(0);
  });

  it('has no invitation, approval or request wording and no password field', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST });
    const { container } = render(PeopleSection);
    await screen.findAllByTestId('people-row');
    expect(container.textContent).not.toMatch(/invit|approv|pending|request access|join request|password/i);
    expect(container.querySelectorAll('input[type="password"]')).toHaveLength(0);
    expect(screen.getByTestId('people-explanation').textContent).toContain('sign in with the account that uses this address');
  });

  it('after a refused list offers no Add form', async () => {
    plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST, overrides: { [`${P}list_people`]: () => { throw 'refused'; } } });
    render(PeopleSection);
    await screen.findByTestId('people-load-failed');
    expect(screen.queryByTestId('people-add-form')).toBeNull();
  });

  describe('changes saved on this device', () => {
    const intent = (over: Partial<IntentEntry>): IntentEntry => ({
      intent_id: 'i1', kind: 'add_person', target_address: 'ann@example.com', target_person_id: '', role: 'member', state: 'pending', attempts: 0, retries: 0,
      last_error_kind: '', result_outcome: '', result_http_status: 0, result_code: '', result_hint: '', result_message: '', created_at_ms: 1, finished_at_ms: 0,
      next_attempt_at_ms: 0, result_shown: false, ...over
    });
    const queued = (intents: IntentEntry[], extra: Record<string, (args?: unknown) => unknown> = {}): World => ({
      me: 'owner@example.com', roster: ROSTER, people: LIST,
      overrides: { [`${P}list_intents`]: () => intents, ...extra }
    });
    const press = async (root: HTMLElement, name: string) => fireEvent.click(Array.from(root.querySelectorAll('button')).find((b) => (b.textContent ?? '').trim() === name)!);

    it('shows a waiting add as a row that is not in the workspace yet, with a Cancel that calls cancel_intent', async () => {
      const w = queued([intent({})], { [`${P}cancel_intent`]: () => intent({ state: 'cancelled' }) });
      plugin(w);
      render(PeopleSection);
      const line = await screen.findByTestId('people-change');
      expect(line.textContent).toContain('Add ann@example.com as a member');
      expect(line.textContent).toContain('ann@example.com is not in the workspace yet.');
      const row = rowFor('ann@example.com');
      expect(row.getAttribute('data-status')).toBe('queued');
      expect(within(row).getByTestId('people-row-status').textContent).toBe('Not in the workspace yet');
      await press(line, 'Cancel change');
      await waitFor(() => expect(calls('cancel_intent')).toEqual([[`${P}cancel_intent`, { intentId: 'i1' }]]));
    });

    it('an open removal says the person still has access and disables Remove on their row', async () => {
      plugin(queued([intent({ kind: 'remove_person', target_address: 'bound@example.com' })]));
      render(PeopleSection);
      await screen.findByTestId('people-change');
      const row = rowFor('bound@example.com');
      expect(within(row).getByTestId('people-row-pending').textContent).toContain('still has access');
      expect((within(row).getByRole('button', { name: 'Remove' }) as HTMLButtonElement).disabled).toBe(true);
      expect(screen.getByTestId('people-change').textContent).toContain('bound@example.com still has access until this is sent.');
    });

    it('a change being sent has no cancel', async () => {
      plugin(queued([intent({ state: 'sending' })]));
      render(PeopleSection);
      const line = await screen.findByTestId('people-change');
      expect(line.textContent).toContain('cannot be cancelled now');
      expect(line.querySelectorAll('button')).toHaveLength(0);
    });

    it('a held change offers Send anyway and Discard, and says it needs the person', async () => {
      const w = queued([intent({ state: 'needs_confirmation', last_error_kind: 'target_changed' })], {
        [`${P}confirm_intent`]: () => intent({}), [`${P}discard_intent`]: () => intent({ state: 'cancelled' })
      });
      plugin(w);
      render(PeopleSection);
      const line = await screen.findByTestId('people-change');
      expect(line.textContent).toContain('has changed since you asked');
      expect(screen.getByTestId('people-attention').textContent).toContain('1 needs your attention');
      await press(line, 'Send anyway');
      await waitFor(() => expect(calls('confirm_intent')).toEqual([[`${P}confirm_intent`, { intentId: 'i1' }]]));
      await press(line, 'Discard');
      await waitFor(() => expect(calls('discard_intent')).toEqual([[`${P}discard_intent`, { intentId: 'i1' }]]));
    });

    it('a refusal stays on screen with its reason and the cloud text until it is dismissed', async () => {
      plugin(queued([intent({ state: 'refused', result_hint: 'access_refused', result_message: 'permission denied for function add_person' })], { [`${P}discard_intent`]: () => intent({ state: 'refused', result_shown: true }) }));
      render(PeopleSection);
      const line = await screen.findByTestId('people-change');
      expect(screen.getByTestId('people-change-detail').textContent).toContain('Not sent: you no longer have permission to do this. ann@example.com was not added.');
      expect(screen.getByTestId('people-change-cloud').textContent).toContain('permission denied for function add_person');
      // Not an add row: a refused add is not pending.
      expect(document.querySelector('[data-status="queued"]')).toBeNull();
      await new Promise((r) => setTimeout(r, 30));
      expect(calls('discard_intent')).toHaveLength(0);
      await press(line, 'Dismiss');
      await waitFor(() => expect(calls('discard_intent')).toHaveLength(1));
    });

    it('shows an error from a refused cancel as the daemon said it', async () => {
      plugin(queued([intent({})], { [`${P}cancel_intent`]: () => { throw 'It is being sent; you can undo it afterwards.'; } }));
      render(PeopleSection);
      const line = await screen.findByTestId('people-change');
      await press(line, 'Cancel change');
      await waitFor(() => expect(screen.getByTestId('people-error').textContent).toBe('It is being sent; you can undo it afterwards.'));
    });

    it('Add person that is only saved is not announced as added: the notice says the person is not in yet', async () => {
      plugin(queued([], { [`${P}add_person`]: () => ({ outcome: 'queued', email: 'new@example.com', role: 'member', person_node_id: '', intent_id: 'i9', intent_state: 'pending' }) }));
      render(PeopleSection);
      await screen.findAllByTestId('people-row');
      await fireEvent.input(screen.getByLabelText('Email address'), { target: { value: 'new@example.com' } });
      await fireEvent.click(screen.getByRole('button', { name: 'Add person' }));
      await waitFor(() => expect(screen.getByTestId('people-notice').textContent).toContain('Saved on this device. new@example.com is not in the workspace yet.'));
      expect(screen.getByTestId('people-notice').textContent).not.toContain('was added');
    });

    it('a removal that is only saved is not announced as removed', async () => {
      plugin(queued([], { [`${P}remove_person`]: () => ({ outcome: 'queued', email: 'bound@example.com', person_node_id: '', intent_id: 'i9', intent_state: 'pending' }) }));
      render(PeopleSection);
      await screen.findAllByTestId('people-row');
      await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Remove' }));
      await fireEvent.click(within(await screen.findByTestId('people-confirm')).getByRole('button', { name: 'Remove' }));
      await waitFor(() => expect(screen.getByTestId('people-notice').textContent).toContain('bound@example.com still has access until this is sent.'));
      expect(screen.getByTestId('people-notice').textContent).not.toContain('was removed');
    });

    it('a role change that is only saved says the role has not changed', async () => {
      plugin(queued([], { [`${P}set_person_role`]: () => ({ intent_id: 'i9', intent_state: 'pending' }) }));
      render(PeopleSection);
      await screen.findAllByTestId('people-row');
      await fireEvent.click(within(rowFor('bound@example.com')).getByRole('button', { name: 'Make admin' }));
      await fireEvent.click(await screen.findByRole('button', { name: 'Change role' }));
      await waitFor(() => expect(screen.getByTestId('people-notice').textContent).toContain('keeps the current role until this is sent.'));
    });

    it('with the workspace unreachable, shows the last good list with its age, from the cached role, and still takes a change', async () => {
      const w: World = {
        me: 'owner@example.com', roster: ROSTER, people: LIST,
        overrides: {
          [`${P}list_tenant_members`]: () => { throw 'list_tenant_members: connection refused'; },
          [`${P}get_cached_people`]: () => ({ people: { read_at_ms: 1_700_000_000_000, rows: LIST }, roster: { read_at_ms: 1_700_000_100_000, rows: ROSTER } }),
          [`${P}add_person`]: () => ({ outcome: 'queued', email: 'new@example.com', role: 'member', person_node_id: '', intent_id: 'i9', intent_state: 'pending' })
        }
      };
      plugin(w);
      render(PeopleSection);
      await screen.findAllByTestId('people-row');
      expect(screen.getByTestId('people-offline').textContent).toContain('could not be reached');
      expect(screen.getByTestId('people-offline').textContent).toContain('not in effect until then');
      expect(rowFor('bound@example.com')).toBeTruthy();
      expect(calls('list_people')).toHaveLength(0);
      await fireEvent.input(screen.getByLabelText('Email address'), { target: { value: 'new@example.com' } });
      await fireEvent.click(screen.getByRole('button', { name: 'Add person' }));
      await waitFor(() => expect(calls('add_person')).toHaveLength(1));
      await waitFor(() => expect(screen.getByTestId('people-notice').textContent).toContain('not in the workspace yet'));
    });

    it('offline with no cached list shows nothing; a member in the cache shows nothing', async () => {
      const down = { [`${P}list_tenant_members`]: () => { throw 'down'; } };
      plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST, overrides: { ...down, [`${P}get_cached_people`]: () => ({ people: null, roster: null }) } });
      const first = render(PeopleSection);
      await waitFor(() => expect(calls('get_cached_people')).toHaveLength(1));
      await new Promise((r) => setTimeout(r, 20));
      expect(screen.queryByTestId('people-section')).toBeNull();
      first.unmount();
      mockInvoke.mockReset();
      plugin({ me: 'bound@example.com', roster: ROSTER, people: LIST, overrides: { ...down, [`${P}get_cached_people`]: () => ({ people: { read_at_ms: 1, rows: LIST }, roster: { read_at_ms: 1, rows: ROSTER } }) } });
      render(PeopleSection);
      await waitFor(() => expect(calls('get_cached_people')).toHaveLength(1));
      await new Promise((r) => setTimeout(r, 20));
      expect(screen.queryByTestId('people-section')).toBeNull();
    });

    it('a live read replaces the cached view and drops the banner', async () => {
      let up = false;
      const w: World = {
        me: 'owner@example.com', roster: ROSTER, people: LIST,
        overrides: {
          [`${P}list_tenant_members`]: () => { if (!up) throw 'down'; return ROSTER; },
          [`${P}get_cached_people`]: () => ({ people: { read_at_ms: 1, rows: LIST }, roster: { read_at_ms: 1, rows: ROSTER } })
        }
      };
      plugin(w);
      render(PeopleSection);
      await screen.findByTestId('people-offline');
      up = true;
      window.dispatchEvent(new Event('focus'));
      await waitFor(() => expect(screen.queryByTestId('people-offline')).toBeNull());
      expect(calls('list_people').length).toBeGreaterThan(0);
    });

    it('re-reads the list when a change that was open has been applied, and marks an applied change seen on the next read', async () => {
      const real = globalThis.setInterval;
      const ticks: Array<() => void> = [];
      const set = vi.spyOn(globalThis, 'setInterval').mockImplementation(((run: () => void, ms: number) => {
        if (ms !== INTENT_POLL_MS) return real(run, ms);
        ticks.push(run);
        return ticks.length as unknown as ReturnType<typeof setInterval>;
      }) as typeof setInterval);
      try {
        let current: IntentEntry[] = [intent({ state: 'sending' })];
        plugin(queued([], { [`${P}list_intents`]: () => current, [`${P}discard_intent`]: () => intent({ state: 'applied', result_shown: true }) }));
        render(PeopleSection);
        await screen.findByTestId('people-change');
        await waitFor(() => expect(ticks.length).toBeGreaterThan(0));
        const reads = calls('list_people').length;
        current = [intent({ state: 'applied', result_outcome: 'added' })];
        ticks.forEach((t) => t());
        await waitFor(() => expect(calls('list_people').length).toBeGreaterThan(reads));
        await waitFor(() => expect(screen.getByTestId('people-change-detail').textContent).toContain('Added ann@example.com.'));
        expect(calls('discard_intent')).toHaveLength(0);
        ticks.forEach((t) => t());
        await waitFor(() => expect(calls('discard_intent')).toEqual([[`${P}discard_intent`, { intentId: 'i1' }]]));
      } finally {
        set.mockRestore();
      }
    });
  });

  describe('follow-ups to the saved changes', () => {
    const intent = (over: Partial<IntentEntry>): IntentEntry => ({
      intent_id: 'i1', kind: 'add_person', target_address: 'ann@example.com', target_person_id: '', role: 'member', state: 'pending', attempts: 0, retries: 0,
      last_error_kind: '', result_outcome: '', result_http_status: 0, result_code: '', result_hint: '', result_message: '', created_at_ms: 1, finished_at_ms: 0,
      next_attempt_at_ms: 0, result_shown: false, ...over
    });

    it('stops reading the saved changes once the section is gone', async () => {
      const real = globalThis.setInterval;
      const realClear = globalThis.clearInterval;
      const intentTimers: unknown[] = [];
      const cleared: unknown[] = [];
      const set = vi.spyOn(globalThis, 'setInterval').mockImplementation(((run: () => void, ms: number) => {
        const id = real(run, ms);
        if (ms === INTENT_POLL_MS) intentTimers.push(id);
        return id;
      }) as typeof setInterval);
      const clear = vi.spyOn(globalThis, 'clearInterval').mockImplementation(((id: never) => {
        cleared.push(id);
        realClear(id);
      }) as typeof clearInterval);
      try {
        plugin({ me: 'owner@example.com', roster: ROSTER, people: LIST, overrides: { [`${P}list_intents`]: () => [] } });
        const view = render(PeopleSection);
        await screen.findAllByTestId('people-row');
        expect(intentTimers).toHaveLength(1);
        view.unmount();
        expect(cleared).toContain(intentTimers[0]);
      } finally {
        set.mockRestore();
        clear.mockRestore();
      }
    });

    it('one Cancel, Send anyway, Discard or Dismiss at a time: every one is disabled while one is in flight', async () => {
      let release = () => {};
      const gate = new Promise<void>((resolve) => (release = resolve));
      plugin({
        me: 'owner@example.com', roster: ROSTER, people: LIST,
        overrides: {
          [`${P}list_intents`]: () => [
            intent({ intent_id: 'a' }),
            intent({ intent_id: 'b', target_address: 'late@example.com', state: 'needs_confirmation', last_error_kind: 'too_old' }),
            intent({ intent_id: 'c', target_address: 'no@example.com', state: 'refused', result_code: '42501' })
          ],
          [`${P}cancel_intent`]: async () => {
            await gate;
            return intent({ state: 'cancelled' });
          }
        }
      });
      render(PeopleSection);
      await screen.findAllByTestId('people-change');
      const buttons = () => Array.from(document.querySelectorAll('[data-testid="people-change"] button')) as HTMLButtonElement[];
      expect(buttons().length).toBe(4);
      expect(buttons().every((b) => !b.disabled)).toBe(true);
      const cancel = buttons().find((b) => b.textContent?.trim() === 'Cancel change')!;
      await fireEvent.click(cancel);
      await waitFor(() => expect(buttons().every((b) => b.disabled)).toBe(true));
      await fireEvent.click(cancel);
      await fireEvent.click(buttons().find((b) => b.textContent?.trim() === 'Send anyway')!);
      expect(calls('cancel_intent')).toHaveLength(1);
      expect(calls('confirm_intent')).toHaveLength(0);
      release();
      await waitFor(() => expect(buttons().every((b) => !b.disabled)).toBe(true));
    });

    it('a roster read that fails during a background refresh keeps the rows and shows the banner with the age of the last good read', async () => {
      let down = false;
      plugin({
        me: 'owner@example.com', roster: ROSTER, people: LIST,
        overrides: { [`${P}list_tenant_members`]: () => { if (down) throw 'connection refused'; return ROSTER; } }
      });
      render(PeopleSection);
      await screen.findAllByTestId('people-row');
      expect(screen.queryByTestId('people-offline')).toBeNull();
      down = true;
      window.dispatchEvent(new Event('focus'));
      const banner = await screen.findByTestId('people-offline');
      expect(banner.textContent).toContain('could not be reached');
      expect(rowFor('bound@example.com')).toBeTruthy();
      // The workspace is back: the banner goes.
      down = false;
      window.dispatchEvent(new Event('focus'));
      await waitFor(() => expect(screen.queryByTestId('people-offline')).toBeNull());
    });

    it('a saved-changes read begun for the account that signed out does not show its changes to the next one', async () => {
      let releaseOld = () => {};
      const oldGate = new Promise<void>((resolve) => (releaseOld = resolve));
      let reads = 0;
      plugin({
        me: 'owner@example.com', roster: ROSTER, people: LIST,
        overrides: {
          [`${P}list_intents`]: async () => {
            reads++;
            if (reads === 1) {
              await oldGate;
              return [intent({ intent_id: 'old', target_address: 'old-account@example.com' })];
            }
            return [intent({ intent_id: 'new', target_address: 'new-account@example.com' })];
          }
        }
      });
      render(PeopleSection);
      await waitFor(() => expect(reads).toBe(1));
      // Another account signs in while the first read is still out.
      emit(connected('admin@example.com'));
      await waitFor(() => expect(reads).toBeGreaterThan(1));
      await waitFor(() => expect(document.body.textContent).toContain('new-account@example.com'));
      releaseOld();
      await new Promise((r) => setTimeout(r, 30));
      expect(document.body.textContent).toContain('new-account@example.com');
      expect(document.body.textContent).not.toContain('old-account@example.com');
    });

    it('the interval read does nothing for a hidden section or a hidden window', async () => {
      const real = globalThis.setInterval;
      const ticks: Array<() => void> = [];
      const set = vi.spyOn(globalThis, 'setInterval').mockImplementation(((run: () => void, ms: number) => {
        if (ms !== INTENT_POLL_MS) return real(run, ms);
        ticks.push(run);
        return ticks.length as unknown as ReturnType<typeof setInterval>;
      }) as typeof setInterval);
      try {
        plugin({ me: 'bound@example.com', roster: ROSTER, people: LIST, overrides: { [`${P}list_intents`]: () => [] } });
        render(PeopleSection);
        await waitFor(() => expect(calls('list_tenant_members')).toHaveLength(1));
        await new Promise((r) => setTimeout(r, 20));
        const reads = calls('list_intents').length;
        ticks.forEach((t) => t());
        await new Promise((r) => setTimeout(r, 20));
        expect(calls('list_intents').length, 'a plain member has no section: no interval read').toBe(reads);
      } finally {
        set.mockRestore();
      }
    });
  });
});
