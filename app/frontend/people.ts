// The People logic of the Sync interface, free of Svelte and Tauri so it is tested alone: who
// sees the section, which controls a row offers, how an address is checked, and how the list
// follows the database (ADR-096 section 5).
//
// THE DATABASE ENFORCES EVERY RULE HERE. add_person, remove_person, list_people and
// set_tenant_role check the caller inside and refuse what the caller may not do. This module
// only decides which controls to HIDE, so nobody is offered an action the database will refuse.
// A refusal that gets through anyway (a role that changed since the list was read) is shown as
// the database's own text, never replaced by a guess.

/** The three roles of a workspace (`owner` is never set from the app). */
export type Role = 'owner' | 'tenant_admin' | 'member';

/** The roles an address can be added with. */
export type AddableRole = 'member' | 'tenant_admin';

/** One entry of the plugin's `list_people`: an address the owner or an admin added. */
export type PersonEntry = { email: string; role: string; status: string; claimed: boolean };

/** One entry of the plugin's `list_tenant_members`: the roster, the only place a person id exists. */
export type Member = { person_id: string; email: string; role: string; status: string };

/** The plugin's `add_person` reply. */
export type AddedPerson = { outcome: string; email: string; role: string; person_node_id: string };

// ─── Roles and what each may see ─────────────────────────────────────────────────────────

/** A role string the database or the daemon sent as a `Role`; `null` for anything unknown. */
export function normalizeRole(raw: string | null | undefined): Role | null {
  switch ((raw ?? '').trim().toLowerCase().replace('-', '_')) {
    case 'owner':
      return 'owner';
    case 'tenant_admin':
      return 'tenant_admin';
    case 'member':
      return 'member';
    default:
      return null;
  }
}

/**
 * The signed-in person's role, read from the roster by the address they signed in with. `null`
 * when the address is unknown, the roster has no active row for it, or the role is not one of
 * the three: an unknown role shows nothing.
 */
export function viewerRole(members: readonly Member[], signedInEmail: string): Role | null {
  const email = signedInEmail.trim().toLowerCase();
  if (!email) return null;
  const mine = members.find((m) => m.status === 'active' && m.email.trim().toLowerCase() === email);
  return mine ? normalizeRole(mine.role) : null;
}

/** What a role may do in the People section. */
export type Rights = {
  /** The section is rendered at all. */
  visible: boolean;
  /** The Add person form is offered. */
  canAdd: boolean;
  /** The Add person form offers the admin role. */
  canAddAdmin: boolean;
  /** Rows offer a role change. */
  canChangeRole: boolean;
};

const NO_RIGHTS: Rights = { visible: false, canAdd: false, canAddAdmin: false, canChangeRole: false };

/** ADR-096 section 5: the owner and tenant admins see the section; only the owner touches roles and admins. */
export function rightsOf(role: Role | null): Rights {
  switch (role) {
    case 'owner':
      return { visible: true, canAdd: true, canAddAdmin: true, canChangeRole: true };
    case 'tenant_admin':
      return { visible: true, canAdd: true, canAddAdmin: false, canChangeRole: false };
    default:
      return NO_RIGHTS;
  }
}

/** The roles the Add person form offers this viewer, in order. */
export function addableRoles(role: Role | null): AddableRole[] {
  const rights = rightsOf(role);
  if (!rights.canAdd) return [];
  return rights.canAddAdmin ? ['member', 'tenant_admin'] : ['member'];
}

// ─── The rows ────────────────────────────────────────────────────────────────────────────

export type PersonRow = {
  email: string;
  /** The role as the database gave it; an unknown role string is kept for display. */
  role: Role | string;
  status: 'active' | 'removed' | 'other';
  /** Whether the person signed in and bound the workspace. */
  claimed: boolean;
  /** The person node id a role change needs; `null` until the person has signed in. */
  personId: string | null;
  /** Whether the address is in the people list (the owner and members who signed in before the list existed are not). */
  listed: boolean;
  /** The signed-in person's own row. */
  isViewer: boolean;
};

const lower = (s: string) => s.trim().toLowerCase();

/**
 * The people list as rows. `list_people` has the addresses, status and claimed flag but no person
 * id and no owner; the roster has the ids, the owner and every bound member. A row takes its id from
 * the roster by address; the roster's owner and any bound member missing from the list are added
 * (not `listed`, so they cannot be removed by address). Removed people come last, as the database sorts them.
 */
export function buildRows(people: readonly PersonEntry[], members: readonly Member[], signedInEmail: string): PersonRow[] {
  const me = lower(signedInEmail);
  const byEmail = new Map<string, Member>();
  for (const m of members) if (m.email && m.status === 'active') byEmail.set(lower(m.email), m);

  const rows: PersonRow[] = [];
  const seen = new Set<string>();
  for (const p of people) {
    const email = lower(p.email);
    seen.add(email);
    const member = byEmail.get(email);
    rows.push({
      email,
      // The roster's role is the bound identity's current one, the list's the entry's or the same identity's.
      role: normalizeRole(p.role) ?? p.role,
      status: p.status === 'removed' ? 'removed' : p.status === 'active' ? 'active' : 'other',
      claimed: p.claimed,
      personId: p.status === 'removed' ? null : (member?.person_id ?? null),
      listed: true,
      isViewer: email === me
    });
  }
  for (const m of members) {
    const email = lower(m.email);
    if (!email || m.status !== 'active' || seen.has(email)) continue;
    rows.push({ email, role: normalizeRole(m.role) ?? m.role, status: 'active', claimed: true, personId: m.person_id, listed: false, isViewer: email === me });
  }
  // Stable: owner first, then admins, then members, then the removed.
  const rank = (r: PersonRow) => (r.status === 'removed' ? 3 : r.role === 'owner' ? 0 : r.role === 'tenant_admin' ? 1 : 2);
  return rows
    .map((r, i) => [r, i] as const)
    .sort((a, b) => rank(a[0]) - rank(b[0]) || a[1] - b[1])
    .map(([r]) => r);
}

/** What one row offers the viewer. */
export type RowActions = {
  remove: boolean;
  /** Add the address again (a removed row). */
  readd: boolean;
  changeRole: boolean;
  /** Why a role change is not offered although the viewer may change roles, or `null`. */
  roleChangeNote: string | null;
};

const NONE: RowActions = { remove: false, readd: false, changeRole: false, roleChangeNote: null };

/** The role change the control would make: the other of `member` and `tenant_admin`. */
export function otherRole(role: Role | string): AddableRole {
  return role === 'tenant_admin' ? 'member' : 'tenant_admin';
}

export const NOT_SIGNED_IN_NOTE = 'The role can be changed after this person has signed in.';

/**
 * The controls of a row. A tenant admin gets none on a tenant admin row; nobody gets any on the
 * owner's row or on their own; only the owner changes roles, and only for a person who has signed in.
 */
export function rowActions(viewer: Role | null, row: PersonRow): RowActions {
  const rights = rightsOf(viewer);
  // A role or status the app does not know offers nothing: unknown fails closed, like the viewer's role.
  if (!rights.visible || row.role === 'owner' || row.isViewer || normalizeRole(row.role) === null) return NONE;
  if (row.status === 'other') return NONE;
  const adminRow = row.role === 'tenant_admin';
  const mayTouch = !adminRow || viewer === 'owner';
  if (row.status === 'removed') return { ...NONE, readd: mayTouch };
  const changeRole = rights.canChangeRole && row.personId !== null;
  return {
    remove: mayTouch && row.listed,
    readd: false,
    changeRole,
    roleChangeNote: rights.canChangeRole && row.personId === null ? NOT_SIGNED_IN_NOTE : null
  };
}

// ─── Addresses ───────────────────────────────────────────────────────────────────────────

export const INVALID_EMAIL = 'Enter a valid email address.';
export const ALREADY_IN_WORKSPACE = 'This person is already in the workspace.';

/** The database's own shape check (`^[^@\s]+@[^@\s]+\.[^@\s]+$`); a convenience, the database decides. */
const EMAIL_SHAPE = /^[^@\s]+@[^@\s]+\.[^@\s]+$/;

export type EmailCheck = { ok: true; email: string } | { ok: false; message: string };

/** Trims and lowercases the address and checks its shape. */
export function checkEmail(input: string): EmailCheck {
  const email = input.trim().toLowerCase();
  return EMAIL_SHAPE.test(email) ? { ok: true, email } : { ok: false, message: INVALID_EMAIL };
}

// ─── The texts ───────────────────────────────────────────────────────────────────────────

const ROLE_NAMES: Record<Role, string> = { owner: 'Owner', tenant_admin: 'Admin', member: 'Member' };

/** The role as a person reads it. */
export function roleName(role: Role | string): string {
  const known = normalizeRole(role);
  return known ? ROLE_NAMES[known] : String(role);
}

export const ADD_EXPLANATION =
  'Add a person by email address. NodeSpace does not email them: tell them to sign in with the account that uses this address, and they join the workspace.';

/** What removal means, said before it happens. */
export function removeConfirmation(email: string): string {
  return `Remove ${email} from this workspace? They lose access. Nothing is deleted: what they wrote stays in the workspace, and their private collection stays but no one can read it. Their device deletes the workspace's data from that computer. You can add them again.`;
}

export function roleConfirmation(email: string, to: AddableRole): string {
  return to === 'tenant_admin'
    ? `Make ${email} an admin? Admins can add and remove members.`
    : `Make ${email} a member? They can no longer add or remove people.`;
}

/** After a successful add; `reactivated` is an address that was removed before. */
export function addedNotice(result: AddedPerson): string {
  return result.outcome === 'reactivated'
    ? `${result.email} was added again. If they signed in before, they regain access the next time they sign in.`
    : `${result.email} was added. They can now sign in with that address.`;
}

export const REMOVED_NOTICE = (email: string) => `${email} was removed.`;
export const ROLE_CHANGED_NOTICE = (email: string, to: AddableRole) => `${email} is now ${to === 'tenant_admin' ? 'an admin' : 'a member'}.`;

// ─── The list follows the database ───────────────────────────────────────────────────────

/** What a load of the section produced. */
export type PeopleView =
  | { kind: 'loading' }
  /** Nothing is rendered: a member, an unknown role, or no session. */
  | { kind: 'hidden' }
  /** The role is known but the list could not be read; `message` is the database's or the daemon's text. */
  | { kind: 'failed'; viewer: Role; message: string }
  | { kind: 'ready'; viewer: Role; rows: PersonRow[] };

export type Loaded<T> = { ok: true; value: T } | { ok: false; message: string };

/**
 * The view out of the two reads. The viewer's role comes from the roster: if that read fails or the
 * role is not the owner's or an admin's, nothing is shown. A refused list (the role changed since the
 * roster was read) is shown with the database's text; the component offers no controls for it.
 */
export function composeView(signedInEmail: string, members: Loaded<readonly Member[]>, people: Loaded<readonly PersonEntry[]> | null): PeopleView {
  if (!members.ok) return { kind: 'hidden' };
  const viewer = viewerRole(members.value, signedInEmail);
  if (!rightsOf(viewer).visible || viewer === null) return { kind: 'hidden' };
  if (people === null) return { kind: 'loading' };
  if (!people.ok) return { kind: 'failed', viewer, message: people.message };
  return { kind: 'ready', viewer, rows: buildRows(people.value, members.value, signedInEmail) };
}

/** What the section remembers besides the view. */
export type PeopleState = {
  view: PeopleView;
  /** The call in flight, by kind and address; one at a time, so a double click cannot repeat it. */
  pending: { kind: 'add' | 'remove' | 'role'; email: string } | null;
  /** The last refusal, shown until the next action. */
  error: string | null;
  /** The last success. */
  notice: string | null;
};

export const initialPeopleState: PeopleState = { view: { kind: 'loading' }, pending: null, error: null, notice: null };

/** A fresh read replaces the view; the list is only ever what the database last said. */
export function onLoaded(state: PeopleState, view: PeopleView): PeopleState {
  return { ...state, view };
}

export function onActionStarted(state: PeopleState, kind: 'add' | 'remove' | 'role', email: string): PeopleState {
  return { ...state, pending: { kind, email }, error: null, notice: null };
}

/**
 * A call the database refused: the rows are NOT changed (nothing was applied optimistically) and the
 * text is shown as given.
 */
export function onActionRefused(state: PeopleState, message: string): PeopleState {
  return { ...state, pending: null, error: message };
}

/**
 * A call the database accepted: the rows are not edited locally either; the caller re-reads the list
 * and `onLoaded` brings the confirmed rows in. Only the notice is set here.
 */
export function onActionDone(state: PeopleState, notice: string): PeopleState {
  return { ...state, pending: null, error: null, notice };
}

/** Whether a control of this row is disabled while a call is in flight. */
export function isBusy(state: PeopleState): boolean {
  return state.pending !== null;
}
