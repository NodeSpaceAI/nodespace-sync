// The People logic: who sees the section, what each row offers, address checks, and how the
// list follows the database. Every role rule here is a rule the database also enforces; these
// tests hold the part that hides the controls.
import { describe, expect, it } from 'vitest';
import {
  ADD_EXPLANATION,
  ALREADY_IN_WORKSPACE,
  INVALID_EMAIL,
  NOT_SIGNED_IN_NOTE,
  REMOVED_NOTICE,
  ROLE_CHANGED_NOTICE,
  addableRoles,
  addedNotice,
  buildRows,
  checkEmail,
  composeView,
  initialPeopleState,
  isBusy,
  normalizeRole,
  onActionDone,
  onActionRefused,
  onActionStarted,
  onLoaded,
  otherRole,
  removeConfirmation,
  rightsOf,
  roleConfirmation,
  roleName,
  rowActions,
  viewerRole,
  type Member,
  type PersonEntry,
  type PersonRow,
  type Role
} from './people';

const member = (over: Partial<Member>): Member => ({ person_id: 'id', email: 'x@example.com', role: 'member', status: 'active', ...over });
const entry = (over: Partial<PersonEntry>): PersonEntry => ({ email: 'x@example.com', role: 'member', status: 'active', claimed: true, ...over });
const row = (over: Partial<PersonRow>): PersonRow => ({
  email: 'x@example.com',
  role: 'member',
  status: 'active',
  claimed: true,
  personId: 'pid',
  listed: true,
  isViewer: false,
  ...over
});

describe('roles', () => {
  it('reads the three roles, either spelling of the admin role, and nothing else', () => {
    expect(normalizeRole('owner')).toBe('owner');
    expect(normalizeRole('tenant_admin')).toBe('tenant_admin');
    expect(normalizeRole('tenant-admin')).toBe('tenant_admin');
    expect(normalizeRole(' Member ')).toBe('member');
    expect(normalizeRole('superuser')).toBeNull();
    expect(normalizeRole('')).toBeNull();
    expect(normalizeRole(undefined)).toBeNull();
  });

  it('names the roles for people', () => {
    expect(roleName('tenant_admin')).toBe('Admin');
    expect(roleName('owner')).toBe('Owner');
    expect(roleName('member')).toBe('Member');
    expect(roleName('odd')).toBe('odd');
  });
});

describe('the viewer role comes from the roster by the signed-in address', () => {
  const roster = [member({ email: 'Boss@Example.com', role: 'owner' }), member({ email: 'm@example.com' })];

  it('matches without regard to case or spaces', () => {
    expect(viewerRole(roster, '  boss@example.COM ')).toBe('owner');
    expect(viewerRole(roster, 'm@example.com')).toBe('member');
  });

  it('is unknown for an unknown address, an empty address, a removed row or an unknown role', () => {
    expect(viewerRole(roster, 'nobody@example.com')).toBeNull();
    expect(viewerRole(roster, '')).toBeNull();
    expect(viewerRole([member({ email: 'a@example.com', role: 'owner', status: 'removed' })], 'a@example.com')).toBeNull();
    expect(viewerRole([member({ email: 'a@example.com', role: 'weird' })], 'a@example.com')).toBeNull();
    expect(viewerRole([member({ email: '', role: 'owner' })], '')).toBeNull();
  });
});

describe('what each role may do in the section', () => {
  it('the owner sees everything', () => {
    expect(rightsOf('owner')).toEqual({ visible: true, canAdd: true, canAddAdmin: true, canChangeRole: true });
  });
  it('a tenant admin sees the section and adds plain members, nothing about roles or admins', () => {
    expect(rightsOf('tenant_admin')).toEqual({ visible: true, canAdd: true, canAddAdmin: false, canChangeRole: false });
  });
  it('a member and an unknown role see nothing and can do nothing', () => {
    for (const role of ['member', null] as const) {
      expect(rightsOf(role)).toEqual({ visible: false, canAdd: false, canAddAdmin: false, canChangeRole: false });
    }
  });
  it('only the owner is offered the admin role when adding', () => {
    expect(addableRoles('owner')).toEqual(['member', 'tenant_admin']);
    expect(addableRoles('tenant_admin')).toEqual(['member']);
    expect(addableRoles('member')).toEqual([]);
    expect(addableRoles(null)).toEqual([]);
  });
});

describe('rows', () => {
  const people = [
    entry({ email: 'Admin@Example.com', role: 'tenant_admin' }),
    entry({ email: 'bound@example.com' }),
    entry({ email: 'waiting@example.com', claimed: false }),
    entry({ email: 'gone@example.com', status: 'removed' })
  ];
  const roster = [
    member({ person_id: 'p-owner', email: 'boss@example.com', role: 'owner' }),
    member({ person_id: 'p-admin', email: 'admin@example.com', role: 'tenant_admin' }),
    member({ person_id: 'p-bound', email: 'bound@example.com' }),
    member({ person_id: 'p-legacy', email: 'legacy@example.com' })
  ];
  const rows = buildRows(people, roster, 'boss@example.com');
  const by = (email: string) => rows.find((r) => r.email === email)!;

  it('takes the person id from the roster by address, and has none for a person who has not signed in', () => {
    expect(by('bound@example.com').personId).toBe('p-bound');
    expect(by('admin@example.com').personId).toBe('p-admin');
    expect(by('waiting@example.com').personId).toBeNull();
  });

  it('adds the owner and members the list does not carry, marked as not listed', () => {
    expect(by('boss@example.com')).toMatchObject({ role: 'owner', listed: false, isViewer: true, personId: 'p-owner' });
    expect(by('legacy@example.com')).toMatchObject({ listed: false, claimed: true, personId: 'p-legacy' });
    expect(by('bound@example.com').listed).toBe(true);
  });

  it('keeps removed people, with no person id, last; owner first then admins', () => {
    expect(rows.map((r) => r.email)).toEqual([
      'boss@example.com',
      'admin@example.com',
      'bound@example.com',
      'waiting@example.com',
      'legacy@example.com',
      'gone@example.com'
    ]);
    expect(by('gone@example.com')).toMatchObject({ status: 'removed', personId: null });
  });

  it('marks only the viewer as the viewer', () => {
    expect(rows.filter((r) => r.isViewer).map((r) => r.email)).toEqual(['boss@example.com']);
  });
});

describe('the controls of a row, per viewer role', () => {
  const owner: Role = 'owner';
  const admin: Role = 'tenant_admin';

  it('the owner removes and re-roles members and admins, but never the owner or themselves', () => {
    expect(rowActions(owner, row({}))).toMatchObject({ remove: true, changeRole: true, readd: false });
    expect(rowActions(owner, row({ role: 'tenant_admin' }))).toMatchObject({ remove: true, changeRole: true });
    expect(rowActions(owner, row({ role: 'owner', listed: false }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions(owner, row({ isViewer: true }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
  });

  it('a tenant admin removes plain members and nothing else: no controls on an admin row, never a role change', () => {
    expect(rowActions(admin, row({}))).toEqual({ remove: true, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions(admin, row({ role: 'tenant_admin' }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions(admin, row({ role: 'owner', listed: false }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions(admin, row({ isViewer: true, role: 'tenant_admin' }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
  });

  it('a member or an unknown role gets no control on any row', () => {
    for (const viewer of ['member', null] as const) {
      for (const r of [row({}), row({ role: 'tenant_admin' }), row({ status: 'removed' }), row({ role: 'owner' })]) {
        expect(rowActions(viewer, r)).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
      }
    }
  });

  it('a removed row offers Add again, and a removed admin only to the owner', () => {
    expect(rowActions(owner, row({ status: 'removed', personId: null }))).toMatchObject({ readd: true, remove: false, changeRole: false });
    expect(rowActions(admin, row({ status: 'removed', personId: null }))).toMatchObject({ readd: true });
    expect(rowActions(owner, row({ status: 'removed', role: 'tenant_admin', personId: null }))).toMatchObject({ readd: true });
    expect(rowActions(admin, row({ status: 'removed', role: 'tenant_admin', personId: null }))).toMatchObject({ readd: false });
  });

  it('a role change needs a person who has signed in; the owner is told why when there is none', () => {
    const waiting = row({ claimed: false, personId: null });
    expect(rowActions(owner, waiting)).toEqual({ remove: true, readd: false, changeRole: false, roleChangeNote: NOT_SIGNED_IN_NOTE });
    // An admin is not told anything about role changes: they have none.
    expect(rowActions(admin, waiting).roleChangeNote).toBeNull();
  });

  it('a member the list does not carry cannot be removed by address', () => {
    expect(rowActions(owner, row({ listed: false }))).toMatchObject({ remove: false, changeRole: true });
  });

  it('the role change goes to the other of member and admin', () => {
    expect(otherRole('member')).toBe('tenant_admin');
    expect(otherRole('tenant_admin')).toBe('member');
  });
});

describe('addresses', () => {
  it('trims and lowercases a good address', () => {
    expect(checkEmail('  New.Person@Example.COM ')).toEqual({ ok: true, email: 'new.person@example.com' });
  });
  it('refuses a bad shape with the database wording', () => {
    for (const bad of ['', '   ', 'plain', 'a@b', '@example.com', 'a b@example.com', 'a@@example.com', 'a@exa mple.com']) {
      expect(checkEmail(bad)).toEqual({ ok: false, message: 'Enter a valid email address.' });
    }
    expect(INVALID_EMAIL).toBe('Enter a valid email address.');
    expect(ALREADY_IN_WORKSPACE).toBe('This person is already in the workspace.');
  });
});

describe('the view out of the two reads', () => {
  const ok = <T>(value: T) => ({ ok: true as const, value });
  const fail = { ok: false as const, message: 'boom' };
  const admins = [member({ email: 'a@example.com', role: 'tenant_admin' })];

  it('shows nothing when the roster cannot be read (the role is unknown)', () => {
    expect(composeView('a@example.com', fail, null)).toEqual({ kind: 'hidden' });
  });
  it('shows nothing to a member, and does not ask for the list', () => {
    expect(composeView('m@example.com', ok([member({ email: 'm@example.com' })]), null)).toEqual({ kind: 'hidden' });
    // Even if a list were handed over, a member still sees nothing.
    expect(composeView('m@example.com', ok([member({ email: 'm@example.com' })]), ok([entry({})]))).toEqual({ kind: 'hidden' });
  });
  it('waits for the list once the role is an admin', () => {
    expect(composeView('a@example.com', ok(admins), null)).toEqual({ kind: 'loading' });
  });
  it('shows the database text when the list is refused, with no rows', () => {
    expect(composeView('a@example.com', ok(admins), { ok: false, message: 'only an active owner or tenant admin may list people' })).toEqual({
      kind: 'failed',
      viewer: 'tenant_admin',
      message: 'only an active owner or tenant admin may list people'
    });
  });
  it('is ready with rows for an owner', () => {
    const roster = [member({ email: 'o@example.com', role: 'owner' })];
    const view = composeView('o@example.com', ok(roster), ok([entry({ email: 'm@example.com' })]));
    expect(view.kind).toBe('ready');
    if (view.kind === 'ready') {
      expect(view.viewer).toBe('owner');
      expect(view.rows.map((r) => r.email)).toEqual(['o@example.com', 'm@example.com']);
    }
  });
});

describe('the list follows the database, never an optimistic edit', () => {
  const ready = composeView(
    'o@example.com',
    { ok: true, value: [member({ email: 'o@example.com', role: 'owner' })] },
    { ok: true, value: [entry({ email: 'm@example.com' })] }
  );
  const loaded = onLoaded(initialPeopleState, ready);

  it('a refused action leaves the rows exactly as they were and shows the text as given', () => {
    const started = onActionStarted(loaded, 'add', 'new@example.com');
    expect(isBusy(started)).toBe(true);
    const refused = onActionRefused(started, 'only the workspace owner may add a tenant admin');
    expect(refused.view).toBe(loaded.view);
    expect(refused.error).toBe('only the workspace owner may add a tenant admin');
    expect(isBusy(refused)).toBe(false);
  });

  it('a done action sets only a notice; the rows change when the list is read again', () => {
    const done = onActionDone(onActionStarted(loaded, 'remove', 'm@example.com'), REMOVED_NOTICE('m@example.com'));
    expect(done.view).toBe(loaded.view);
    expect(done.notice).toBe('m@example.com was removed.');
    expect(done.error).toBeNull();
    const refreshed = onLoaded(done, { ...ready, kind: 'ready', viewer: 'owner', rows: [] });
    expect(refreshed.view).not.toBe(loaded.view);
  });

  it('starting an action clears the last message', () => {
    const s = onActionStarted({ ...loaded, error: 'old', notice: 'old' }, 'role', 'm@example.com');
    expect(s.error).toBeNull();
    expect(s.notice).toBeNull();
  });
});

describe('the texts', () => {
  it('says what removal means', () => {
    const text = removeConfirmation('m@example.com');
    expect(text).toContain('m@example.com');
    expect(text).toContain('They lose access');
    expect(text).toContain('Nothing is deleted');
    expect(text).toContain("Their device deletes the workspace's data from that computer");
    expect(text).toContain('You can add them again');
  });

  it('asks before a role change, in both directions', () => {
    expect(roleConfirmation('m@example.com', 'tenant_admin')).toContain('admin');
    expect(roleConfirmation('m@example.com', 'member')).toContain('member');
    expect(ROLE_CHANGED_NOTICE('m@example.com', 'tenant_admin')).toBe('m@example.com is now an admin.');
  });

  it('describes an add and an added-again address', () => {
    expect(addedNotice({ outcome: 'added', email: 'n@example.com', role: 'member', person_node_id: 'p' })).toContain('can now sign in');
    expect(addedNotice({ outcome: 'reactivated', email: 'n@example.com', role: 'member', person_node_id: 'p' })).toContain('added again');
  });

  it('has no invitation, approval or request wording anywhere', () => {
    const all = [
      ADD_EXPLANATION,
      removeConfirmation('a@b.co'),
      roleConfirmation('a@b.co', 'member'),
      roleConfirmation('a@b.co', 'tenant_admin'),
      addedNotice({ outcome: 'added', email: 'a@b.co', role: 'member', person_node_id: 'p' }),
      addedNotice({ outcome: 'reactivated', email: 'a@b.co', role: 'member', person_node_id: 'p' }),
      NOT_SIGNED_IN_NOTE
    ].join('\n');
    expect(all).not.toMatch(/invit|approv|pending|request access|join request/i);
    expect(ADD_EXPLANATION).toContain('sign in with the account that uses this address');
  });
});

describe('review hardening', () => {
  it('a row with an unknown role or status offers nothing, even to the owner', () => {
    expect(rowActions('owner', row({ role: 'weird' }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions('tenant_admin', row({ status: 'other' }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
  });
  it('a differently spelled admin role is still an admin row for a tenant admin', () => {
    const rows = buildRows([entry({ email: 'a@example.com', role: 'Tenant-Admin' })], [], 'x@example.com');
    expect(rows[0].role).toBe('tenant_admin');
    expect(rowActions('tenant_admin', rows[0]).remove).toBe(false);
  });
});
