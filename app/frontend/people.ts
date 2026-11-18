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

/**
 * One entry of the plugin's `list_people`: the owner (first) and every address the owner or an admin
 * added. `person_node_id` is the key of a role change; empty when the cloud predates the column.
 */
export type PersonEntry = { email: string; role: string; status: string; claimed: boolean; person_node_id: string };

/** One entry of the plugin's `list_tenant_members`: the roster, read for the viewer's own role. */
export type Member = { person_id: string; email: string; role: string; status: string };

/**
 * The plugin's `add_person` reply. `intent_state` is `applied` (or empty, an older daemon) when the cloud
 * answered; any other state means the change is only saved on this device and nothing has happened yet.
 */
export type AddedPerson = { outcome: string; email: string; role: string; person_node_id: string; intent_id?: string; intent_state?: string };

/** The plugin's `remove_person` reply (see {@link AddedPerson} for the state). */
export type RemovedPerson = { outcome: string; email: string; person_node_id: string; intent_id?: string; intent_state?: string };

/** The plugin's `set_person_role` reply. */
export type RoleChanged = { intent_id?: string; intent_state?: string };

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
  /** Empty for an owner whose address the database does not know. */
  email: string;
  /** The role as the database gave it; an unknown role string is kept for display. */
  role: Role | string;
  status: 'active' | 'removed' | 'other';
  /** Whether the person signed in and bound the workspace. */
  claimed: boolean;
  /** The person node id from the same `list_people` row; `null` when the cloud sent none. Never looked up by address. */
  personId: string | null;
  /** The signed-in person's own row. */
  isViewer: boolean;
};

const lower = (s: string) => s.trim().toLowerCase();

/**
 * The people list as rows, one per `list_people` entry and nothing else: the owner is the first entry,
 * the id of a row is the id of its own entry (no join by address). Order as the database sorts: owner,
 * admins, members, the removed.
 */
export function buildRows(people: readonly PersonEntry[], signedInEmail: string): PersonRow[] {
  const me = lower(signedInEmail);
  const rows: PersonRow[] = people.map((p) => {
    const email = lower(p.email ?? '');
    return {
      email,
      role: normalizeRole(p.role) ?? p.role,
      status: p.status === 'removed' ? 'removed' : p.status === 'active' ? 'active' : 'other',
      claimed: p.claimed,
      personId: p.person_node_id ? p.person_node_id : null,
      isViewer: email !== '' && email === me
    };
  });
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
export const NO_ID_NOTE = 'The role cannot be changed until the workspace is updated.';

/**
 * The controls of a row. A tenant admin gets none on a tenant admin row; nobody gets any on the
 * owner's row or on their own; only the owner changes roles, and only for a person who has signed in
 * and whose row carries its person node id.
 */
export function rowActions(viewer: Role | null, row: PersonRow): RowActions {
  const rights = rightsOf(viewer);
  // A role or status the app does not know offers nothing: unknown fails closed, like the viewer's role.
  if (!rights.visible || row.role === 'owner' || row.isViewer || normalizeRole(row.role) === null) return NONE;
  if (row.status === 'other') return NONE;
  const adminRow = row.role === 'tenant_admin';
  const mayTouch = !adminRow || viewer === 'owner';
  if (row.status === 'removed') return { ...NONE, readd: mayTouch && row.email !== '' };
  const changeRole = rights.canChangeRole && row.claimed && row.personId !== null;
  return {
    remove: mayTouch && row.email !== '',
    readd: false,
    changeRole,
    roleChangeNote: !rights.canChangeRole || changeRole ? null : !row.claimed ? NOT_SIGNED_IN_NOTE : NO_ID_NOTE
  };
}

/** The role Add again re-adds a removed person with: the role the row shows, if this viewer may add it. */
export function readdRole(row: PersonRow, addable: readonly AddableRole[]): AddableRole {
  return row.role === 'tenant_admin' && addable.includes('tenant_admin') ? 'tenant_admin' : 'member';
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

/** Whether the cloud answered: a change in any other state has NOT happened yet. */
export function wasApplied(state: string | undefined): boolean {
  return state === undefined || state === '' || state === 'applied';
}

/** What a saved, held or cancelled change says to the person; the sentence for what is still true is the point. */
export function savedNotice(kind: 'add' | 'remove' | 'role', who: string, state: string | undefined): string {
  if (state === 'needs_confirmation') return 'This change needs your confirmation before it is sent. See the changes below.';
  if (state === 'cancelled') return 'The change was cancelled before it was sent. Nothing was changed.';
  if (state !== 'pending' && state !== 'sending') return 'The change was not applied. Nothing was changed.';
  const still =
    kind === 'add' ? `${who} is not in the workspace yet.` : kind === 'remove' ? `${who} still has access until this is sent.` : `${who} keeps the current role until this is sent.`;
  return `Saved on this device. ${still} It is sent when the workspace can be reached.`;
}

/** After an add; `reactivated` is an address that was removed before. A change only saved here says what is not true yet. */
export function addedNotice(result: AddedPerson): string {
  if (!wasApplied(result.intent_state)) return savedNotice('add', result.email, result.intent_state);
  return result.outcome === 'reactivated'
    ? `${result.email} was added again. If they signed in before, they regain access the next time they sign in.`
    : `${result.email} was added. They can now sign in with that address.`;
}

export const REMOVED_NOTICE = (email: string, result?: RemovedPerson) =>
  result && !wasApplied(result.intent_state)
    ? savedNotice('remove', email, result.intent_state)
    : result?.outcome === 'already_removed'
      ? `${email} was already removed.`
      : `${email} was removed.`;
export const ROLE_CHANGED_NOTICE = (email: string, to: AddableRole, result?: RoleChanged) =>
  result && !wasApplied(result.intent_state)
    ? savedNotice('role', email, result.intent_state)
    : `${email} is now ${to === 'tenant_admin' ? 'an admin' : 'a member'}.`;

// ─── The list follows the database ───────────────────────────────────────────────────────

/** What a load of the section produced. */
export type PeopleView =
  | { kind: 'loading' }
  /** Nothing is rendered: a member, an unknown role, or no session. */
  | { kind: 'hidden' }
  /** The role is known but the list could not be read; `message` is the database's or the daemon's text. */
  | { kind: 'failed'; viewer: Role; message: string }
  /** `asOf` (ms) is set when the rows are the last good read, shown because the workspace could not be reached. */
  | { kind: 'ready'; viewer: Role; rows: PersonRow[]; asOf?: number };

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
  return { kind: 'ready', viewer, rows: buildRows(people.value, signedInEmail) };
}

/** The plugin's `get_cached_people`. */
export type CachedPeople = { people: { read_at_ms: number; rows: PersonEntry[] } | null; roster: { read_at_ms: number; rows: Member[] } | null };

/**
 * The view from the last good read, for when the workspace cannot be reached: the viewer's role comes from the cached
 * roster (a display hint only: the cloud still decides when a change is sent). `null` when either list was never read or
 * the cached role may not see the section.
 */
export function composeCachedView(signedInEmail: string, cached: CachedPeople | null): PeopleView | null {
  if (!cached || !cached.people || !cached.roster) return null;
  const viewer = viewerRole(cached.roster.rows, signedInEmail);
  if (!rightsOf(viewer).visible || viewer === null) return null;
  return { kind: 'ready', viewer, rows: buildRows(cached.people.rows, signedInEmail), asOf: Math.min(cached.people.read_at_ms, cached.roster.read_at_ms) };
}

/**
 * The view after a background re-read of the list. A read that failed (the roster or the list) keeps
 * the rows on screen as they were: a refresh nobody asked for never replaces a list with an error.
 * A read that succeeded shows what the database now says, including that the viewer may no longer
 * see the section.
 */
export function composeRefresh(
  current: PeopleView,
  signedInEmail: string,
  members: Loaded<readonly Member[]>,
  people: Loaded<readonly PersonEntry[]> | null,
  lastGoodAt?: number
): PeopleView {
  // The workspace could not be reached: the rows stay, now said to be the last good read and when it was made.
  if (!members.ok) return current.kind === 'ready' && current.asOf === undefined && lastGoodAt !== undefined ? { ...current, asOf: lastGoodAt } : current;
  if (people !== null && !people.ok) return current;
  return composeView(signedInEmail, members, people);
}

/** Whether the saved changes are read on the interval: only while the window is visible and the section is not hidden (a plain member has none to show). */
export function mayPollIntents(view: PeopleView, visible: boolean): boolean {
  return visible && view.kind !== 'hidden';
}

/** Whether a background re-read may start now: a list is shown, nothing else is being read or sent, the window is visible. */
export function mayRefresh(state: PeopleState, inFlight: boolean, visible: boolean, signedInEmail: string): boolean {
  const shown = state.view.kind === 'ready' || state.view.kind === 'failed';
  return shown && !inFlight && visible && !isBusy(state) && signedInEmail !== '';
}

/** Milliseconds between reads of the saved changes (a local call to the daemon) while the section is open. */
export const INTENT_POLL_MS = 5_000;

/** Seconds between background re-reads while the window is visible. */
export const REFRESH_INTERVAL_MS = 20_000;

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
