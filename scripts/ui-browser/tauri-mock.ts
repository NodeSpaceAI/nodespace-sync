// The Tauri bridge for the browser simulation: stands in for `@tauri-apps/api/core` (invoke) and
// `@tauri-apps/api/event` (listen), and holds a small fake daemon behind the plugin's commands.
//
// Drift guards: a call to a command the plugin does not register fails the way Tauri does
// ("Command <name> not found"), `__REGISTERED__` being the plugin's own build.rs COMMANDS list;
// the journeys test also requires a default handler for every registered command and nothing
// else. The list_workspaces reply is the shared fixture the plugin crate's own test pins.
import type { SyncStatus, Workspace } from '../../app/frontend/account';
import type { AddedPerson, CachedPeople, Member, PersonEntry } from '../../app/frontend/people';
import type { IntentEntry } from '../../app/frontend/people-queue';
import type { ConflictEvent } from '../../app/frontend/workspace-state';
import type { UninstallReport } from '../../app/frontend/uninstall';
import type { ChatSyncInfo } from '../../app/frontend/chat-sync';
import listWorkspacesFixture from '../../app/frontend/fixtures/list-workspaces.json';

declare const __REGISTERED__: string[];
declare const __STATES__: Record<string, number>;
declare const __REASONS__: Record<string, number>;
declare const __EVENTS__: { status: string; conflict: string };

/** The argument keys each command takes (the plugin's `person_id` arrives as `personId`). */
const ARG_KEYS: Record<string, string> = {
  add_person: 'email,role',
  confirm_bind: 'choice',
  remove_person: 'email',
  set_person_role: 'personId,role',
  cancel_intent: 'intentId',
  confirm_intent: 'intentId',
  discard_intent: 'intentId',
  set_chat_sync: 'confirmedUploadCount,enabled',
  switch_workspace: 'databaseId',
  list_members: 'collectionId',
  set_member: 'collectionId,permission,personId',
  remove_member: 'collectionId,personId',
  open_collection_to_everyone: 'collectionId',
  collection_admin_state: 'collectionId',
  delete_saved_copy: 'entryId',
  dismiss_refused_relationship: 'edgeId'
};

const PREFIX = 'plugin:nodespace-sync|';

type Args = Record<string, unknown> | undefined;
type Handler = (args: Args) => unknown | Promise<unknown>;
type Listener = (event: { payload: unknown }) => void;

export const SIGNED_OUT: SyncStatus = { state: __STATES__.AUTH_REQUIRED, state_name: 'AUTH_REQUIRED', detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: '' };

const listeners = new Map<string, Set<Listener>>();
const calls: { command: string; args: Args }[] = [];
const rejections = new Map<string, string>();
const holds = new Map<string, { promise: Promise<void>; release: () => void }>();

let status: SyncStatus = { ...SIGNED_OUT };
/** The status before the browser sign-in in progress began (what a cancel restores). */
let beforeSignIn: SyncStatus | null = null;
let workspaces: Workspace[] = structuredClone(listWorkspacesFixture) as Workspace[];
let members: Member[] = [];
let people: PersonEntry[] = [];
/** The changes saved on this device and the last good lists, as the daemon would report them (a journey seeds both). */
let intents: IntentEntry[] = [];
let cached: CachedPeople = { people: null, roster: null };
/**
 * The collections of the fake workspace and who holds which tier on them. A collection with
 * members is restricted (there is no flag); `creator` is the person node that created it. The
 * rules below are a small copy of what the cloud enforces (collection_admin_state, set_member,
 * remove_member, open_collection_to_everyone and the last-admin / last-member triggers) so that
 * a journey sees the refusals a person would; the real ones are the cloud's.
 */
export type FakeCollection = { id: string; creator: string; isPrivate?: boolean; members: { person_id: string; permission: string }[] };
let collections: FakeCollection[] = [];
let uninstallReport: UninstallReport = { outcome: 'removed', signed_out: true, sign_out_error: null, detail: '' };
/** The "Sync AI chats" setting as the daemon holds it: off by default, with the chats on this device not yet in the workspace. */
const CHAT_SYNC_DEFAULT: ChatSyncInfo = { value: 'off', upload_count: 3, private_collection_ready: true, workspace_name: '' };
let chatSync: ChatSyncInfo = { ...CHAT_SYNC_DEFAULT };

export function emit(event: string, payload: unknown) {
  // Before core connects the plugin to the daemon nothing is forwarded (see `link` below).
  if (!forwarding(event)) return;
  for (const l of listeners.get(event) ?? []) l({ payload });
}

/**
 * Core connects the plugin to the daemon only after its daemon start attempt, seconds after the
 * webview is up on a first launch. With the preset `linkLater`, the simulation starts in that
 * window, as the plugin behaves there (app/plugin: `every_command_fails_cleanly_before_the_daemon_is_connected`
 * and the subscriptions asked before connect): every command fails with NO_LINK except the two
 * subscriptions, which are kept, and the uninstall, which runs and reports that it could not sign out;
 * nothing is forwarded. `control.link()` is core's connect: the
 * kept subscriptions start and the status forwarder's first event is the daemon's current state.
 */
const NO_LINK = 'the Sync daemon is not connected yet';
let linked = true;
const requested = { status: false, conflicts: false };
const forwarding = (event: string) => linked && (event === __EVENTS__.status ? requested.status || !linkLater : requested.conflicts || !linkLater);
let linkLater = false;

/** A status event as the plugin forwards it: `state` is the proto number of `state_name`. */
function setStatus(next: Partial<SyncStatus>) {
  const name = next.state_name ?? status.state_name;
  if (!(name in __STATES__)) throw new Error(`${name} is not a daemon state`);
  // A report carries the reason it names and none otherwise: a reason never lingers into the next report.
  const reasonName = next.reason_name ?? 'REASON_UNSPECIFIED';
  if (!(reasonName in __REASONS__)) throw new Error(`${reasonName} is not a daemon reason`);
  status = { ...status, ...next, state_name: name, state: __STATES__[name], reason_name: reasonName, reason: __REASONS__[reasonName] };
  emit(__EVENTS__.status, status);
}

const viewerRole = () => members.find((m) => m.status === 'active' && m.email === status.user_email)?.role ?? null;

/** Whether the daemon has a workspace session to read the AI chat setting from. */
const signedIn = () => status.state_name !== 'AUTH_REQUIRED' && status.state_name !== 'AUTHENTICATING';
const NOT_SIGNED_IN = 'the AI chat setting is available while you are signed in to a workspace';
const chatSyncReply = (): ChatSyncInfo => ({ ...chatSync, workspace_name: workspaces.find((w) => w.current)?.display_name ?? '' });

/** The daemon's refusal, as the plugin hands it to the frontend: the message alone. */
const refuse = (message: string) => Promise.reject(message);
// A collection admin command refused for the caller's standing rejects as the plugin does: { message, marker }.
const refuseStanding = (message: string) => Promise.reject({ message, marker: 'access_refused' });

const viewerPerson = () => members.find((m) => m.status === 'active' && m.email === status.user_email)?.person_id ?? '';
const collectionOf = (args: Args) => {
  const found = collections.find((c) => c.id === String(args?.collectionId));
  return found ?? null;
};
function collectionState(c: FakeCollection) {
  const me = viewerPerson();
  const role = viewerRole();
  const restricted = c.members.length > 0;
  const isAdmin = c.members.some((m) => m.person_id === me && m.permission === 'admin');
  const hasAdmin = c.members.some((m) => m.permission === 'admin' && members.some((x) => x.person_id === m.person_id && x.status === 'active'));
  const backstop = role === 'owner' && restricted && !hasAdmin && !c.isPrivate;
  const sees = !restricted || c.members.some((m) => m.person_id === me) || backstop;
  if (!sees) return { caller_is_admin: false, has_active_admin: false, is_restricted: false, is_private: false, caller_may_restrict: false, caller_is_backstop: false };
  const stakeholder = role === 'owner' || role === 'tenant_admin' || c.creator === me;
  return {
    caller_is_admin: isAdmin,
    has_active_admin: hasAdmin,
    is_restricted: restricted,
    is_private: Boolean(c.isPrivate),
    caller_may_restrict: restricted ? isAdmin || backstop : stakeholder,
    caller_is_backstop: backstop
  };
}
const NOT_AUTHORIZED = (id: string) => refuseStanding(`not authorized to change members of collection ${id}`);
/** The cloud's gate for set_member / remove_member: the admin of a restricted collection (or the backstop), a stakeholder on an open one. */
function mayChangeMembers(c: FakeCollection) {
  const s = collectionState(c);
  return s.is_restricted ? s.caller_is_admin || s.caller_is_backstop : s.caller_may_restrict;
}

const handlers: Record<string, Handler> = {
  current_status: () => status,
  subscribe_status: () => undefined,
  subscribe_conflicts: () => undefined,
  sign_in: () => {
    // The daemon reports AUTHENTICATING once the browser sign-in starts.
    beforeSignIn = { ...status };
    // The daemon stamps the live session's email on every event, so a second-workspace attempt keeps it.
    setStatus({ state_name: 'AUTHENTICATING', detail: '' });
    return 'attempt-1';
  },
  cancel_sign_in: () => {
    // The daemon puts the status back to what it was before the attempt; with none in progress it changes nothing.
    if (status.state_name !== 'AUTHENTICATING' || !beforeSignIn) return false;
    const prior = beforeSignIn;
    beforeSignIn = null;
    setStatus(prior);
    return true;
  },
  sign_out: () => {
    setStatus({ ...SIGNED_OUT });
  },
  sign_out_and_unbind: () => {
    setStatus({ ...SIGNED_OUT });
  },
  list_workspaces: () => workspaces,
  // The conflict journal is empty here; the section hides itself while it is.
  list_saved_copies: () => ({ copies: [], total: 0 }),
  delete_saved_copy: () => 1,
  clear_saved_copies: () => 0,
  // Nothing was refused here; the section hides itself while nothing is.
  list_refused_relationships: () => ({ relationships: [], total: 0 }),
  dismiss_refused_relationship: () => false,
  dismiss_all_refused_relationships: () => 0,
  switch_workspace: (args) => {
    // The daemon activates that workspace's database: it becomes the one this device is bound to.
    const id = String(args?.databaseId ?? '');
    if (!id) return refuse('switch_workspace needs the id of a database');
    const target = workspaces.find((w) => w.database_id === id);
    if (!target) return refuse('unknown database');
    workspaces = workspaces.map((w) => ({ ...w, current: w === target, active: w === target }));
  },
  list_tenant_members: () => members,
  list_people: () => {
    const role = viewerRole();
    return role === 'owner' || role === 'tenant_admin' ? people : refuse('permission denied: only the owner or an admin can list people');
  },
  add_person: (args) => {
    const role = viewerRole();
    if (role !== 'owner' && role !== 'tenant_admin') return refuse('permission denied: members cannot add people');
    const email = String(args?.email);
    const asked = String(args?.role);
    if (asked === 'tenant_admin' && role !== 'owner') return refuse('permission denied: only the owner can add an admin');
    if (people.some((p) => p.email === email && p.status === 'active')) return refuse('This person is already in the workspace.');
    // A removed address keeps its person node id and takes the role chosen now (cloud: add_person on a removed address).
    const before = people.find((p) => p.email === email);
    const id = before?.person_node_id || `p-${email}`;
    people = people.filter((p) => p.email !== email).concat({ email, role: asked, status: 'active', claimed: before?.claimed ?? false, person_node_id: id });
    const added: AddedPerson = { outcome: before ? 'reactivated' : 'added', email, role: asked, person_node_id: id };
    return added;
  },
  remove_person: (args) => {
    const role = viewerRole();
    if (role !== 'owner' && role !== 'tenant_admin') return refuse('permission denied: members cannot remove people');
    const email = String(args?.email);
    people = people.map((p) => (p.email === email ? { ...p, status: 'removed' } : p));
    members = members.map((m) => (m.email === email ? { ...m, status: 'removed' } : m));
    return { outcome: 'removed', email, person_node_id: people.find((p) => p.email === email)?.person_node_id ?? '' };
  },
  set_person_role: (args) => {
    if (viewerRole() !== 'owner') return refuse('permission denied: only the owner can change roles');
    const id = String(args?.personId);
    const next = String(args?.role);
    // Keyed by the person node id of the list row, like the database; an unclaimed person has no identity row.
    const target = people.find((p) => p.person_node_id === id);
    if (!target || !target.claimed || target.status !== 'active') return refuse('no tenant identity for that person');
    if (target.role === 'owner') return refuse('permission denied: the owner role cannot be changed here');
    members = members.map((m) => (m.person_id === id ? { ...m, role: next } : m));
    people = people.map((p) => (p.person_node_id === id ? { ...p, role: next } : p));
  },
  // The People calls are answered by the simulated cloud at once; a journey seeds saved changes to see how they read.
  list_intents: () => structuredClone(intents),
  cancel_intent: (args) => {
    const i = intents.find((x) => x.intent_id === String(args?.intentId));
    if (!i) return refuse('There is no such change.');
    if (i.state === 'sending') return refuse('It is being sent; you can undo it afterwards.');
    if (i.state !== 'pending' && i.state !== 'needs_confirmation') return refuse('Only a change that has not been sent can be cancelled.');
    i.state = 'cancelled';
    return structuredClone(i);
  },
  confirm_intent: (args) => {
    const i = intents.find((x) => x.intent_id === String(args?.intentId));
    if (!i || i.state !== 'needs_confirmation') return refuse('There is no such held change.');
    i.state = 'pending';
    i.last_error_kind = '';
    return structuredClone(i);
  },
  discard_intent: (args) => {
    const i = intents.find((x) => x.intent_id === String(args?.intentId));
    if (!i) return refuse('There is no such change.');
    if (i.state === 'needs_confirmation') intents = intents.filter((x) => x !== i);
    else i.result_shown = true;
    return structuredClone(i);
  },
  get_cached_people: () => structuredClone(cached),
  list_members: (args) => {
    const c = collectionOf(args);
    if (!c) return refuse('no such collection');
    return { members: structuredClone(c.members), stakeholder_gate_allows_caller: collectionState(c).caller_may_restrict };
  },
  collection_admin_state: (args) => {
    const c = collectionOf(args);
    return c ? collectionState(c) : { caller_is_admin: false, has_active_admin: false, is_restricted: false, is_private: false, caller_may_restrict: false, caller_is_backstop: false };
  },
  set_member: (args) => {
    const c = collectionOf(args);
    if (!c) return refuse('no such collection');
    if (!mayChangeMembers(c)) return NOT_AUTHORIZED(c.id);
    const person = String(args?.personId);
    const permission = String(args?.permission);
    if (!['admin', 'modify', 'readOnly'].includes(permission)) return refuse(`invalid permission: ${permission}`);
    const before = c.members.find((m) => m.person_id === person);
    if (before?.permission === 'admin' && permission !== 'admin' && c.members.filter((m) => m.permission === 'admin').length === 1) {
      return refuse(`cannot remove or demote the last admin of restricted collection ${c.id}`);
    }
    const opening = c.members.length === 0;
    c.members = c.members.filter((m) => m.person_id !== person).concat({ person_id: person, permission });
    // The first member restricts the collection and the actor becomes its admin, in the same step.
    if (opening && person !== viewerPerson()) c.members.push({ person_id: viewerPerson(), permission: 'admin' });
  },
  remove_member: (args) => {
    const c = collectionOf(args);
    if (!c) return refuse('no such collection');
    if (!mayChangeMembers(c)) return NOT_AUTHORIZED(c.id);
    const person = String(args?.personId);
    const held = c.members.find((m) => m.person_id === person);
    if (held?.permission === 'admin' && c.members.filter((m) => m.permission === 'admin').length === 1) {
      return refuse(`cannot remove or demote the last admin of restricted collection ${c.id}`);
    }
    if (c.members.length === 1 && held) return refuse(`cannot remove the last member of restricted collection ${c.id}: it would be open to everyone`);
    c.members = c.members.filter((m) => m.person_id !== person);
  },
  open_collection_to_everyone: (args) => {
    const c = collectionOf(args);
    if (!c) return refuse('no such collection');
    const s = collectionState(c);
    if (!(s.is_restricted ? s.caller_is_admin || s.caller_is_backstop : s.caller_may_restrict)) return refuseStanding(`not authorized to open collection ${c.id}`);
    if (c.isPrivate) return refuse(`collection ${c.id} is private to its owner and cannot be opened to everyone`);
    c.members = [];
  },
  get_chat_sync: () => (signedIn() ? chatSyncReply() : refuse(NOT_SIGNED_IN)),
  set_chat_sync: (args) => {
    if (!signedIn()) return refuse(NOT_SIGNED_IN);
    if (args?.enabled === true) {
      // Turning on needs the number of chats the person was shown to be the current one.
      const count = chatSync.upload_count;
      if (args.confirmedUploadCount !== count) {
        return refuse(`confirm the upload of ${count} ${count === 1 ? 'chat' : 'chats'} before turning on Sync AI chats`);
      }
      // The chats on this device are uploaded: none are waiting any more.
      chatSync = { ...chatSync, value: 'on', upload_count: 0 };
    } else {
      chatSync = { ...chatSync, value: 'off' };
    }
    return chatSyncReply();
  },
  confirm_first_sync: () => {
    setStatus({ state_name: 'SYNCING', detail: '', first_sync: null });
  },
  confirm_bind: () => {
    setStatus({ state_name: 'SYNCING', detail: '', bind_choice: null });
  },
  uninstall_sync: () => uninstallReport
};

/**
 * Core's own commands (not the plugin's), answered only when a page installs a reply through
 * `control.host`: the shell page mounts core's real first-launch wizard, which asks core for
 * the onboarding status. Every other core command fails the way Tauri fails for an unknown one.
 * Not recorded in `calls`, which holds the plugin's commands only.
 */
const host = new Map<string, unknown>();

export async function invoke<T>(command: string, args?: Args): Promise<T> {
  if (host.has(command)) return structuredClone(host.get(command)) as T;
  if (!command.startsWith(PREFIX)) throw `Command ${command} not found`;
  const name = command.slice(PREFIX.length);
  calls.push({ command: name, args });
  // Tauri's own answer to a command the plugin does not register.
  if (!__REGISTERED__.includes(name)) throw `Command ${name} not found`;
  // Tauri maps camelCase argument keys to the Rust parameters; the plugin's names are
  // person_id / email / role, so the frontend must send exactly these keys.
  const keys = Object.keys(args ?? {}).sort().join(',');
  if (keys !== (ARG_KEYS[name] ?? '')) throw `invalid args for command ${name}: got [${keys}], expected [${ARG_KEYS[name] ?? ''}]`;
  if (name === 'subscribe_status') requested.status = true;
  if (name === 'subscribe_conflicts') requested.conflicts = true;
  if (!linked && name === 'uninstall_sync') return { ...uninstallReport, signed_out: false, sign_out_error: NO_LINK } as T;
  if (!linked && name !== 'subscribe_status' && name !== 'subscribe_conflicts') throw NO_LINK;
  const held = holds.get(name);
  if (held) {
    holds.delete(name);
    await held.promise;
  }
  const rejection = rejections.get(name);
  if (rejection !== undefined) throw rejection;
  const handler = handlers[name];
  if (!handler) throw `The simulation has no handler for ${name}`;
  return (await handler(args)) as T;
}

export async function listen(event: string, handler: Listener): Promise<() => void> {
  if (event !== __EVENTS__.status && event !== __EVENTS__.conflict) throw `The plugin emits no event named ${event}`;
  if (!listeners.has(event)) listeners.set(event, new Set());
  listeners.get(event)!.add(handler);
  return () => listeners.get(event)?.delete(handler);
}

/** Core modules the shell page imports ask whether they run under Tauri; here they do. */
export function isTauri() {
  return true;
}

/** Replaces the page's tauri internals for components that read them directly (none today). */
export function convertFileSrc(path: string) {
  return path;
}

/** What the journeys test drives. */
const control = {
  workspacesFixture: () => structuredClone(listWorkspacesFixture),
  /** A raw invoke from the page, for the drift checks; a failure comes back as its text. */
  invokeRaw: (command: string) => invoke(command).catch((e) => String(e)),
  /** The fake collections as they are now (what the cloud would hold). */
  collections: () => structuredClone(collections),
  registeredHandlers: () => Object.keys(handlers),
  reset() {
    listeners.forEach((set) => set.clear());
    calls.length = 0;
    rejections.clear();
    holds.clear();
    status = { ...SIGNED_OUT };
    workspaces = structuredClone(listWorkspacesFixture) as Workspace[];
    members = [];
    people = [];
    intents = [];
    cached = { people: null, roster: null };
    collections = [];
    uninstallReport = { outcome: 'removed', signed_out: true, sign_out_error: null, detail: '' };
    chatSync = { ...CHAT_SYNC_DEFAULT };
  },
  /** Merges onto the current status and emits it, as the plugin's forwarder does. */
  setStatus,
  seed(data: { workspaces?: Workspace[]; members?: Member[]; people?: PersonEntry[]; intents?: IntentEntry[]; cached?: CachedPeople; collections?: FakeCollection[]; uninstall?: UninstallReport; chatSync?: Partial<ChatSyncInfo> }) {
    if (data.workspaces) workspaces = data.workspaces;
    if (data.members) members = data.members;
    if (data.people) people = data.people;
    if (data.intents) intents = structuredClone(data.intents);
    if (data.cached) cached = structuredClone(data.cached);
    if (data.collections) collections = structuredClone(data.collections);
    if (data.uninstall) uninstallReport = data.uninstall;
    if (data.chatSync) chatSync = { ...chatSync, ...data.chatSync };
  },
  emitConflict: (event: ConflictEvent) => emit(__EVENTS__.conflict, event),
  /** The next call of `command` fails with `message` until cleared (message null). */
  reject(command: string, message: string | null) {
    if (message === null) rejections.delete(command);
    else rejections.set(command, message);
  },
  /** The next call of `command` waits until `release(command)`. */
  hold(command: string) {
    let release = () => {};
    const promise = new Promise<void>((resolve) => (release = resolve));
    holds.set(command, { promise, release });
    holdReleases.set(command, release);
  },
  release(command: string) {
    holdReleases.get(command)?.();
    holdReleases.delete(command);
  },
  /** Answers core's own `command` with `reply` from now on (see `host` above). */
  host(command: string, reply: unknown) {
    host.set(command, reply);
  },
  /** Core connects the plugin (preset `linkLater`): kept subscriptions start, the status forwarder sends the current state. */
  link() {
    linked = true;
    if (requested.status) emit(__EVENTS__.status, status);
  },
  calls: () => calls.map((c) => ({ command: c.command, args: c.args })),
  clearCalls: () => void (calls.length = 0)
};
const holdReleases = new Map<string, () => void>();

// A journey that needs the very first read to fail sets this before the page loads.
for (const [command, message] of Object.entries((window as any).__mockPreset?.reject ?? {})) rejections.set(command, String(message));
if ((window as any).__mockPreset?.linkLater) {
  linkLater = true;
  linked = false;
}

(window as unknown as { __mock: typeof control }).__mock = control;
