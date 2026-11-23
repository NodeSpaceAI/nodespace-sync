// The People logic: who sees the section, what each row offers, address checks, and how the
// list follows the database. Every role rule here is a rule the database also enforces; these
// tests hold the part that hides the controls.
import { describe, expect, it } from 'vitest';
import {
  ADD_EXPLANATION,
  ALREADY_IN_WORKSPACE,
  INVALID_EMAIL,
  NO_ID_NOTE,
  NOT_SIGNED_IN_NOTE,
  REMOVED_NOTICE,
  ROLE_CHANGED_NOTICE,
  addableRoles,
  addedNotice,
  buildRows,
  checkEmail,
  composeCachedView,
  composeRefresh,
  composeView,
  mayPollIntents,
  mayRefresh,
  readdRole,
  REFRESH_INTERVAL_MS,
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
  savedNotice,
  viewerRole,
  wasApplied,
  type Member,
  type PeopleView,
  type PersonEntry,
  type PersonRow,
  type Role
} from './people';

const member = (over: Partial<Member>): Member => ({ person_id: 'id', email: 'x@example.com', role: 'member', status: 'active', ...over });
const entry = (over: Partial<PersonEntry>): PersonEntry => ({ email: 'x@example.com', role: 'member', status: 'active', claimed: true, person_node_id: `pid-${over.email ?? 'x@example.com'}`, ...over });
const row = (over: Partial<PersonRow>): PersonRow => ({
  email: 'x@example.com',
  role: 'member',
  status: 'active',
  claimed: true,
  personId: 'pid',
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
    entry({ email: 'Admin@Example.com', role: 'tenant_admin', person_node_id: 'p-admin' }),
    entry({ email: 'bound@example.com', person_node_id: 'p-bound' }),
    entry({ email: 'waiting@example.com', claimed: false, person_node_id: 'p-waiting' }),
    entry({ email: 'gone@example.com', status: 'removed', person_node_id: 'p-gone' }),
    entry({ email: 'boss@example.com', role: 'owner', person_node_id: 'p-owner' }),
    entry({ email: 'old@example.com', person_node_id: '' })
  ];
  const rows = buildRows(people, 'boss@example.com');
  const by = (email: string) => rows.find((r) => r.email === email)!;

  it('takes each id from its own list entry, never by address', () => {
    expect(by('bound@example.com').personId).toBe('p-bound');
    expect(by('admin@example.com').personId).toBe('p-admin');
    expect(by('waiting@example.com').personId).toBe('p-waiting');
    expect(by('gone@example.com').personId).toBe('p-gone');
  });

  it('an entry without an id (a cloud that predates the column) has none', () => {
    expect(by('old@example.com').personId).toBeNull();
    expect(buildRows([{ email: 'a@example.com', role: 'member', status: 'active', claimed: true } as PersonEntry], '')[0].personId).toBeNull();
  });

  it('the roster is not consulted: the rows are exactly the list entries', () => {
    expect(rows).toHaveLength(people.length);
  });

  it('shows the owner entry first, marked as the viewer when it is them', () => {
    expect(rows[0]).toMatchObject({ email: 'boss@example.com', role: 'owner', isViewer: true, personId: 'p-owner' });
  });

  it('an owner without an address is never the viewer and has no remove or Add again', () => {
    const [owner] = buildRows([entry({ email: '', role: 'owner', person_node_id: 'p-o' })], '');
    expect(owner).toMatchObject({ email: '', isViewer: false });
    expect(rowActions('owner', owner)).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
  });

  it('keeps removed people last; owner first then admins', () => {
    expect(rows.map((r) => r.email)).toEqual([
      'boss@example.com',
      'admin@example.com',
      'bound@example.com',
      'waiting@example.com',
      'old@example.com',
      'gone@example.com'
    ]);
    expect(by('gone@example.com')).toMatchObject({ status: 'removed' });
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
    expect(rowActions(owner, row({ role: 'owner' }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions(owner, row({ isViewer: true }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
  });

  it('a tenant admin removes plain members and nothing else: no controls on an admin row, never a role change', () => {
    expect(rowActions(admin, row({}))).toEqual({ remove: true, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions(admin, row({ role: 'tenant_admin' }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
    expect(rowActions(admin, row({ role: 'owner' }))).toEqual({ remove: false, readd: false, changeRole: false, roleChangeNote: null });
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
    const waiting = row({ claimed: false });
    expect(rowActions(owner, waiting)).toEqual({ remove: true, readd: false, changeRole: false, roleChangeNote: NOT_SIGNED_IN_NOTE });
    // An admin is not told anything about role changes: they have none.
    expect(rowActions(admin, waiting).roleChangeNote).toBeNull();
  });

  it('a row without an address can be neither removed nor added again (remove is keyed by address)', () => {
    expect(rowActions(owner, row({ email: '' }))).toMatchObject({ remove: false, readd: false });
    expect(rowActions(owner, row({ email: '', status: 'removed' }))).toMatchObject({ remove: false, readd: false });
  });

  it('a claimed row whose entry carries no id offers no role change and says why', () => {
    expect(rowActions(owner, row({ personId: null }))).toEqual({ remove: true, readd: false, changeRole: false, roleChangeNote: NO_ID_NOTE });
    expect(rowActions(admin, row({ personId: null })).roleChangeNote).toBeNull();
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
    const view = composeView('o@example.com', ok(roster), ok([entry({ email: 'o@example.com', role: 'owner' }), entry({ email: 'm@example.com' })]));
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
    const rows = buildRows([entry({ email: 'a@example.com', role: 'Tenant-Admin' })], 'x@example.com');
    expect(rows[0].role).toBe('tenant_admin');
    expect(rowActions('tenant_admin', rows[0]).remove).toBe(false);
  });
});

describe('Add again', () => {
  const removed = (role: Role) => row({ status: 'removed', role, personId: null });
  it('re-adds in the role the row shows, an admin only when the viewer may add admins', () => {
    expect(readdRole(removed('member'), ['member', 'tenant_admin'])).toBe('member');
    expect(readdRole(removed('tenant_admin'), ['member', 'tenant_admin'])).toBe('tenant_admin');
    expect(readdRole(removed('tenant_admin'), ['member'])).toBe('member');
  });
});

describe('the background refresh', () => {
  const ok = <T,>(value: T) => ({ ok: true as const, value });
  const bad = { ok: false as const, message: 'daemon down' };
  const roster = [{ person_id: 'p-o', email: 'o@x.test', role: 'owner', status: 'active' }];
  const list = [{ email: 'o@x.test', role: 'owner', status: 'active', claimed: true, person_node_id: 'p-o' }];
  const shown = composeView('o@x.test', ok(roster), ok(list));

  it('shows what the database now says after a good read', () => {
    const fresh = [{ ...list[0], email: 'n@x.test', role: 'member', claimed: false }];
    const next = composeRefresh(shown, 'o@x.test', ok(roster), ok([...list, ...fresh]));
    expect(next.kind === 'ready' && next.rows.map((r) => r.email)).toEqual(['o@x.test', 'n@x.test']);
  });

  it('keeps the current view when the roster or the list could not be read', () => {
    expect(composeRefresh(shown, 'o@x.test', bad, null)).toBe(shown);
    expect(composeRefresh(shown, 'o@x.test', ok(roster), bad)).toBe(shown);
  });

  it('hides the section when a good read says the viewer is no longer an owner or admin', () => {
    const demoted = [{ ...roster[0], role: 'member' }];
    expect(composeRefresh(shown, 'o@x.test', ok(demoted), null).kind).toBe('hidden');
  });

  it('starts only for a shown list, with nothing in flight, a visible window and a signed-in address', () => {
    const state = onLoaded(initialPeopleState, shown);
    expect(mayRefresh(state, false, true, 'o@x.test')).toBe(true);
    expect(mayRefresh(initialPeopleState, false, true, 'o@x.test')).toBe(false);
    expect(mayRefresh(state, true, true, 'o@x.test')).toBe(false);
    expect(mayRefresh(state, false, false, 'o@x.test')).toBe(false);
    expect(mayRefresh(state, false, true, '')).toBe(false);
    expect(mayRefresh(onActionStarted(state, 'add', 'a@x.test'), false, true, 'o@x.test')).toBe(false);
    expect(REFRESH_INTERVAL_MS).toBeGreaterThanOrEqual(15_000);
    expect(REFRESH_INTERVAL_MS).toBeLessThanOrEqual(30_000);
  });
});

describe('a change that was only saved is never worded as done', () => {
  it('an applied or state-less (older daemon) answer is a success; every other state is not', () => {
    expect(wasApplied(undefined)).toBe(true);
    expect(wasApplied('')).toBe(true);
    expect(wasApplied('applied')).toBe(true);
    for (const s of ['pending', 'sending', 'needs_confirmation', 'cancelled', 'refused']) expect(wasApplied(s)).toBe(false);
  });

  it('says what is still true: the person is not in, still has access, keeps the role', () => {
    expect(savedNotice('add', 'a@x.com', 'pending')).toContain('Saved on this device. a@x.com is not in the workspace yet.');
    expect(savedNotice('remove', 'a@x.com', 'sending')).toContain('a@x.com still has access until this is sent.');
    expect(savedNotice('role', 'a@x.com', 'pending')).toContain('keeps the current role until this is sent.');
    expect(savedNotice('add', 'a@x.com', 'needs_confirmation')).toContain('needs your confirmation');
    expect(savedNotice('remove', 'a@x.com', 'cancelled')).toContain('Nothing was changed');
    expect(savedNotice('add', 'a@x.com', 'weird')).toContain('not applied');
  });

  it('the three notices use the saved wording when the state is not applied, and the usual one when it is', () => {
    expect(addedNotice({ outcome: 'queued', email: 'a@x.com', role: 'member', person_node_id: '', intent_state: 'pending' })).toContain('not in the workspace yet');
    expect(addedNotice({ outcome: 'added', email: 'a@x.com', role: 'member', person_node_id: 'p', intent_state: 'applied' })).toContain('was added.');
    expect(REMOVED_NOTICE('a@x.com', { outcome: 'queued', email: 'a@x.com', person_node_id: '', intent_state: 'pending' })).toContain('still has access');
    expect(REMOVED_NOTICE('a@x.com', { outcome: 'removed', email: 'a@x.com', person_node_id: '', intent_state: 'applied' })).toBe('a@x.com was removed.');
    expect(REMOVED_NOTICE('a@x.com', { outcome: 'already_removed', email: 'a@x.com', person_node_id: '' })).toBe('a@x.com was already removed.');
    expect(REMOVED_NOTICE('a@x.com')).toBe('a@x.com was removed.');
    expect(ROLE_CHANGED_NOTICE('a@x.com', 'tenant_admin', { intent_state: 'pending' })).toContain('keeps the current role');
    expect(ROLE_CHANGED_NOTICE('a@x.com', 'tenant_admin', { intent_state: 'applied' })).toBe('a@x.com is now an admin.');
    expect(ROLE_CHANGED_NOTICE('a@x.com', 'member')).toBe('a@x.com is now a member.');
  });
});

describe('the view from the last good read', () => {
  const cached = (role: string, over: Partial<{ people: boolean; roster: boolean }> = {}) => ({
    people: over.people === false ? null : { read_at_ms: 2000, rows: [entry({ email: 'a@example.com' })] },
    roster: over.roster === false ? null : { read_at_ms: 1000, rows: [member({ email: 'me@example.com', role })] }
  });
  it('is the rows of the cached list, for the cached role, as of the older read', () => {
    const v = composeCachedView('me@example.com', cached('tenant_admin'));
    expect(v).toMatchObject({ kind: 'ready', viewer: 'tenant_admin', asOf: 1000 });
    expect(v && v.kind === 'ready' && v.rows.map((r) => r.email)).toEqual(['a@example.com']);
  });
  it('shows nothing for a member, an unknown address, a list never read, or no cache', () => {
    expect(composeCachedView('me@example.com', cached('member'))).toBeNull();
    expect(composeCachedView('other@example.com', cached('owner'))).toBeNull();
    expect(composeCachedView('me@example.com', cached('owner', { people: false }))).toBeNull();
    expect(composeCachedView('me@example.com', cached('owner', { roster: false }))).toBeNull();
    expect(composeCachedView('me@example.com', null)).toBeNull();
  });
});

describe('a failed background read keeps the rows and says they are the last good read', () => {
  const ready: Extract<PeopleView, { kind: 'ready' }> = { kind: 'ready', viewer: 'owner', rows: [] };
  const down = { ok: false, message: 'down' } as const;
  it('stamps the time of the last good read when the roster read fails, and keeps an earlier stamp', () => {
    expect(composeRefresh(ready, 'me@example.com', down, null, 5000)).toEqual({ ...ready, asOf: 5000 });
    expect(composeRefresh({ ...ready, asOf: 1000 }, 'me@example.com', down, null, 5000)).toEqual({ ...ready, asOf: 1000 });
    expect(composeRefresh(ready, 'me@example.com', down, null)).toBe(ready);
  });
  it('a refused list with a good roster is not offline, and a good read clears the stamp', () => {
    expect(composeRefresh(ready, 'me@example.com', { ok: true, value: [member({ email: 'me@example.com', role: 'owner' })] }, down, 5000)).toBe(ready);
    const live = composeRefresh({ ...ready, asOf: 1000 }, 'me@example.com', { ok: true, value: [member({ email: 'me@example.com', role: 'owner' })] }, { ok: true, value: [] }, 5000);
    expect(live.kind === 'ready' && live.asOf).toBeUndefined();
  });
  it('the saved changes are read only while visible and not for a hidden section', () => {
    expect(mayPollIntents({ kind: 'loading' }, true)).toBe(true);
    expect(mayPollIntents(ready, true)).toBe(true);
    expect(mayPollIntents(ready, false)).toBe(false);
    expect(mayPollIntents({ kind: 'hidden' }, true)).toBe(false);
  });
});
