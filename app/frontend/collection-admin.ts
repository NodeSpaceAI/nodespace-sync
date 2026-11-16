// The types of the collection admin commands (sync#535). The plugin passes the database's
// answers through and decides nothing: the database refuses what the caller may not do, and a
// refused call rejects with its own text. See `collections.rs` in app/plugin.

/** The three tiers on a collection's `member_of` edge. */
export type CollectionPermission = 'admin' | 'modify' | 'readOnly';

/** One member of a collection with the tier they hold. */
export type CollectionMember = { person_id: string; permission: CollectionPermission | string };

/**
 * The plugin's `list_members` reply. `stakeholder_gate_allows_caller` is `null` when the cloud
 * could not say: hide nothing on its account and rely on the refusal.
 */
export type CollectionRoster = { members: CollectionMember[]; stakeholder_gate_allows_caller: boolean | null };

/**
 * The plugin's `collection_admin_state` reply: what the caller may do on one collection. Every flag
 * is false for a collection the caller cannot read, so a false flag may mean the caller cannot see the collection rather than "no".
 */
export type CollectionAdminState = {
  caller_is_admin: boolean;
  has_active_admin: boolean;
  is_restricted: boolean;
  is_private: boolean;
  caller_may_restrict: boolean;
  caller_is_backstop: boolean;
};

// ─── The logic of the collaboration interface (sync#535), free of Svelte and Tauri ────────────────
//
// The database enforces every rule; this only hides the controls the caller may not use (from
// `collection_admin_state`) and words the refusals that still arrive. There is no restriction
// toggle: a collection is restricted by having members, and opened again by "Open to everyone".

/** The node types the sidebar tree shows as collections: core's only (a collection keeps its core type once bound, ADR-105). */
export const COLLECTION_NODE_TYPES: readonly string[] = ['collection'];
export const isCollectionNodeType = (nodeType: string) => COLLECTION_NODE_TYPES.includes(nodeType);

/** The level names the person sees, on the permission each maps to (the order is the roster's). */
export const LEVELS: readonly { permission: CollectionPermission; label: string; help: string }[] = [
  { permission: 'admin', label: 'Admin', help: 'can change who has access.' },
  { permission: 'modify', label: 'Editor', help: 'can read and edit.' },
  { permission: 'readOnly', label: 'Viewer', help: 'can read only.' }
];

/** "Admin", "Editor" or "Viewer"; a tier this version does not know is shown as the database named it. */
export function levelName(permission: string): string {
  return LEVELS.find((l) => l.permission === permission)?.label ?? permission;
}

export const isKnownPermission = (permission: string): permission is CollectionPermission => LEVELS.some((l) => l.permission === permission);

/** What the person is offered on one collection. Every field is false unless the database said yes. */
export type Controls = {
  /** The lock button on the tree row, and the roster behind it. */
  lock: boolean;
  /** Change a member's level and remove a member (a restricted collection only). */
  manage: boolean;
  /** Add a member: on an open collection this is the first member, which restricts it. */
  addMember: boolean;
  /** Offer the Admin level (the admin grant). */
  grantAdmin: boolean;
  /** "Open to everyone" (a restricted collection only). */
  openToEveryone: boolean;
  /** The caller acts as the workspace owner because the collection has no active admin. */
  asBackstop: boolean;
};

const NONE: Controls = { lock: false, manage: false, addMember: false, grantAdmin: false, openToEveryone: false, asBackstop: false };

/**
 * The controls for a collection from the database's answer for the caller (`null` = unknown or failed:
 * nothing is offered). A private collection offers nothing, to anyone. On a restricted collection the
 * admin acts; the owner acts only as the backstop, that is when no admin is active. On an open
 * collection only a caller the database lets restrict it (its creator, the owner, a tenant admin) is
 * offered the first member, and the Admin level goes with the same answer.
 */
export function controlsOf(state: CollectionAdminState | null): Controls {
  if (!state || state.is_private) return NONE;
  if (state.is_restricted) {
    const asBackstop = !state.caller_is_admin && state.caller_is_backstop && !state.has_active_admin;
    const acts = state.caller_is_admin || asBackstop;
    return acts
      ? { lock: true, manage: true, addMember: state.caller_may_restrict, grantAdmin: state.caller_may_restrict, openToEveryone: true, asBackstop }
      : NONE;
  }
  return state.caller_may_restrict
    ? { lock: true, manage: false, addMember: true, grantAdmin: true, openToEveryone: false, asBackstop: false }
    : NONE;
}

/** The levels a control may offer: Admin only where the database lets the caller grant it. */
export const offeredLevels = (controls: Controls) => LEVELS.filter((l) => l.permission !== 'admin' || controls.grantAdmin);

// ─── The roster ──────────────────────────────────────────────────────────────────────────────────

/** A workspace member as the roster directory (`list_tenant_members`) knows them. */
export type DirectoryEntry = { person_id: string; email: string; role?: string; status?: string };

export type RosterRow = {
  personId: string;
  /** The address, or a placeholder when the directory does not know the person. */
  name: string;
  /** The tier as the database sent it. */
  permission: string;
  level: string;
  /** The person was removed from the workspace but still holds the grant. */
  removed: boolean;
};

const tierOrder = (permission: string) => {
  const at = LEVELS.findIndex((l) => l.permission === permission);
  return at === -1 ? LEVELS.length : at;
};

/** The rows, Admins first, then Editors and Viewers, each group by name. */
export function rosterRows(roster: CollectionRoster, directory: readonly DirectoryEntry[]): RosterRow[] {
  const byId = new Map(directory.map((d) => [d.person_id, d]));
  return roster.members
    .map((m) => {
      const known = byId.get(m.person_id);
      return {
        personId: m.person_id,
        name: known?.email || `Unknown person (${m.person_id.slice(0, 8)})`,
        permission: m.permission,
        level: levelName(m.permission),
        removed: known?.status === 'removed'
      };
    })
    .sort((a, b) => tierOrder(a.permission) - tierOrder(b.permission) || a.name.localeCompare(b.name));
}

/** The workspace members who could be added: active, and not on the roster already. */
export function addablePeople(roster: CollectionRoster, directory: readonly DirectoryEntry[]): DirectoryEntry[] {
  const held = new Set(roster.members.map((m) => m.person_id));
  return directory
    .filter((d) => d.email && d.status !== 'removed' && !held.has(d.person_id))
    .sort((a, b) => a.email.localeCompare(b.email));
}

// ─── The words ───────────────────────────────────────────────────────────────────────────────────

export const LOCK_LABEL = 'Who can use this collection';
/** The lock's label on one row: with the collection's name, so the locks of different rows are told apart (the plain label while the name is not known). */
export const lockLabel = (name: string | null): string => (name?.trim() ? `Who can use "${name.trim()}"` : LOCK_LABEL);
/** The two buttons of the "Open to everyone" step carry different labels: the one that asks, and the one that confirms. */
export const OPEN_BUTTON_LABEL = 'Open to everyone';
export const OPEN_CONFIRM_BUTTON_LABEL = 'Yes, open to everyone';
export const OPEN_EXPLANATION = 'This collection is open: everyone in the workspace can see and edit it. Adding a person limits it to the people on this list, and you become its admin.';
export const RESTRICTED_EXPLANATION = 'Only the people on this list can use this collection. Their level decides what they can do. Admins decide who is on the list.';
export const BACKSTOP_NOTE = 'This collection has no admin. You can manage it because you own the workspace: make someone an admin, or open it to everyone.';
/** Shown while the session is down: the screen is the last known state and changes are off until the connection returns. */
export const OFFLINE_NOTE = 'You are offline. This is what was last known; changes are off until the connection returns.';
export const PRIVATE_NOTE = 'This collection is private to its owner. Nobody else can see it, and its access cannot be changed here.';
export const NO_LONGER_ALLOWED = "You can't change who can use this collection. If this changed while the window was open, close it and open it again.";
/** Shown once a change went through and left the caller with nothing more to do here (the collection has an admin now, or it is open). */
export const DONE_HERE = 'You have nothing more to change here.';
export const PEOPLE_ELSEWHERE = 'To add someone who is not listed, ask a workspace owner or admin to add them in Settings, Sync, People.';
export const EVERYONE_LISTED = 'Everyone in the workspace is on this list already.';
export const NOBODY_ELSE = 'There is nobody else in the workspace to add yet.';

/** The last-admin refusal and the way out of it (ADR-037 section 7). */
export const LAST_ADMIN_MESSAGE = "You can't remove or demote the last admin of this collection.";
export const LAST_ADMIN_GUIDANCE = 'Make someone else an admin first, then change this person.';
/** The last member can't leave a restricted collection: it would silently open to everyone. */
export const LAST_MEMBER_MESSAGE = "You can't remove the last person from this collection, because it would then be open to everyone.";
export const LAST_MEMBER_GUIDANCE = 'To open it on purpose, use Open to everyone.';
export const PRIVATE_COLLECTION_MESSAGE = 'This collection is private to its owner and cannot be opened to everyone.';
export const HOLDS_CHAT_NODES_MESSAGE = 'This collection holds AI chats and cannot be opened to everyone.';

/**
 * The stable hints the tenant database puts on the refusals this dialog words, one value per refusal. They are the
 * contract: the database may reword its message, and a refusal that carries one of these is told by it. The names are
 * defined here once; the database's own migration raises each refusal with the matching hint.
 */
export const REFUSAL_HINTS = {
  lastAdmin: 'last_admin',
  lastMember: 'last_member',
  privateCollectionMember: 'private_collection_member',
  privateCollectionOpen: 'private_collection_open',
  holdsChatNodes: 'holds_chat_nodes'
} as const;

/** The confirmation before "Open to everyone" (proposed copy: the docs specify none). */
export const OPEN_CONFIRM_TITLE = 'Open this collection to everyone in the workspace?';
export const openConfirmLines = (name: string | null): string[] => [
  `After this, everyone in the workspace can see and edit ${name ? `"${name}"` : 'this collection'}.`,
  'Nothing in it is deleted. Every note stays where it is.',
  'The list of people is cleared, so the Admin, Editor and Viewer levels people hold now are lost.',
  "This can't be undone automatically. Only the workspace owner, a workspace admin or the person who created the collection can limit it again, by adding people to it."
];

export type Refusal = { message: string; guidance: string | null };

/** The marker the plugin puts on a refusal of the caller's standing (the cloud's `access_refused` hint, whatever the SQLSTATE). */
export const ACCESS_REFUSED = 'access_refused';

/**
 * What a failed plugin command carries: the text, the stable marker when the plugin sent one, and the database's own
 * hint when the daemon passed one on. The collection admin commands reject with `{ message, marker?, hint? }` (an Error
 * has a message too); every other failure is a string, or anything else, stringified.
 */
export function failureParts(error: unknown): { text: string; marker: string | null; hint: string | null } {
  if (typeof error === 'string') return { text: error, marker: null, hint: null };
  if (error && typeof error === 'object') {
    const { message, marker, hint } = error as { message?: unknown; marker?: unknown; hint?: unknown };
    if (typeof message === 'string') {
      return { text: message, marker: typeof marker === 'string' ? marker : null, hint: typeof hint === 'string' ? hint : null };
    }
  }
  return { text: String(error), marker: null, hint: null };
}

/**
 * The words for a refused change. The plugin hands over the database's own text, the database's stable hint when the
 * refusal carries one, and, for a refusal of the caller's standing, the stable `access_refused` marker. A hint this
 * app knows names the refusal (the database's wording can change). Without one, as from a tenant that has not added
 * the hints yet, the trigger errors are told by their text, and a refusal of standing by the marker alone; any other
 * text is shown as it is.
 */
export function explainRefusal(error: unknown): Refusal {
  const { text: raw, marker, hint } = failureParts(error);
  const text = raw.trim();
  switch (hint) {
    case REFUSAL_HINTS.lastAdmin:
      return { message: LAST_ADMIN_MESSAGE, guidance: LAST_ADMIN_GUIDANCE };
    case REFUSAL_HINTS.lastMember:
      return { message: LAST_MEMBER_MESSAGE, guidance: LAST_MEMBER_GUIDANCE };
    case REFUSAL_HINTS.privateCollectionMember:
    case REFUSAL_HINTS.privateCollectionOpen:
      return { message: PRIVATE_COLLECTION_MESSAGE, guidance: null };
    case REFUSAL_HINTS.holdsChatNodes:
      return { message: HOLDS_CHAT_NODES_MESSAGE, guidance: null };
  }
  if (/last admin/i.test(text)) return { message: LAST_ADMIN_MESSAGE, guidance: LAST_ADMIN_GUIDANCE };
  if (/last (registered )?member/i.test(text)) return { message: LAST_MEMBER_MESSAGE, guidance: LAST_MEMBER_GUIDANCE };
  if (/private to its owner/i.test(text)) return { message: PRIVATE_COLLECTION_MESSAGE, guidance: null };
  if (/holds chat nodes/i.test(text)) return { message: HOLDS_CHAT_NODES_MESSAGE, guidance: null };
  if (marker === ACCESS_REFUSED) {
    return { message: "You don't have permission to change who can use this collection.", guidance: 'Its access may have changed since you opened this window.' };
  }
  return { message: text || 'The change was refused.', guidance: null };
}
