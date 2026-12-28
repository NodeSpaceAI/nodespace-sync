// The account logic of the Sync interface, free of Svelte and Tauri so it is tested alone:
// the daemon's status events become the one view the account card renders (ADR-096 sections 5
// and 7). Nothing here asks for an email address or a password, and nothing names an identity
// provider: the browser page lists the providers.

/** What the plugin's `current_status` returns and `sync:status` carries (app/plugin commands.rs). */
export type SyncStatus = {
  /** The daemon's `SyncStatusEvent.State` number. */
  state: number;
  /** That state's proto name, such as `AUTH_REQUIRED`; `UNKNOWN` for a number the plugin does not know. */
  state_name: string;
  /** The daemon's display text. Shown, never matched: the app acts on `reason_name`. */
  detail: string;
  /** The daemon's `SyncStatusEvent.Reason` number. */
  reason: number;
  /** That reason's proto name (see `STATUS_REASONS`); `UNKNOWN` for a number the plugin does not know. */
  reason_name: string;
  /** Email of the signed-in person; empty when signed out. */
  user_email: string;
  /** The workspace (tenant schema) the session is on; empty when signed out or from a daemon that does not report it. */
  workspace?: string;
  /** Present with `AWAITING_FIRST_SYNC_CONFIRMATION` (the daemon's bind flow). */
  first_sync?: {
    workspace_name: string;
    node_count: number;
    /** Set only when confirming also upgrades the owner's own database: what the form is prefilled with. */
    owner_details?: { first_name: string; last_name: string; email: string } | null;
  } | null;
  /** Present with `AWAITING_BIND_CHOICE`: the workspace and the database that is kept (ADR-106). */
  bind_choice?: { workspace_name: string; owner_first_bind: boolean; current_database_name: string } | null;
};

/** One row of the daemon's workspace discovery (the plugin's `list_workspaces`). */
export type Workspace = {
  tenant_schema: string;
  display_name: string;
  person_node_id: string;
  role: string;
  status: string;
  source: string;
  /** Whether this device's database is bound to this workspace (the plugin compares the bound person with the row's). */
  current: boolean;
  /** The database on this device bound to this workspace; empty until the person signed in to it here. */
  database_id: string;
  /** Whether that database is the active one (the one that syncs). */
  active: boolean;
};

// ─── The typed reason ────────────────────────────────────────────────────────────────────

/**
 * The daemon's `SyncStatusEvent.Reason` names, in the proto's order. The app tells removed from
 * suspended, "Sign in again" from signed out, a sign-in that did not finish and each bind
 * refusal by this value, never by the daemon's wording. A test holds this list equal to the
 * proto's enum (scripts/status-reason-agree.test.ts).
 */
export const STATUS_REASONS = [
  'REASON_UNSPECIFIED',
  'REMOVED',
  'SUSPENDED',
  'SESSION_EXPIRED',
  'SIGN_IN_FAILED',
  'BIND_UID_CONFLICT',
  'BIND_PERSON_CONFLICT',
  'BIND_REFUSED',
  'SIGN_IN_REMOVED',
  'SIGN_IN_NO_WORKSPACE'
] as const;

export type StatusReason = (typeof STATUS_REASONS)[number];

/** The bind refusal a reason names, or `null`. */
const BIND_REASONS: Record<string, BindFailure> = {
  BIND_UID_CONFLICT: 'uid_conflict',
  BIND_PERSON_CONFLICT: 'person_conflict',
  BIND_REFUSED: 'refused'
};

// ─── The texts ───────────────────────────────────────────────────────────────────────────

/**
 * The failing `bind_identity` outcomes and their texts, verbatim from ADR-096 section 5. The
 * daemon reports the same text in the `detail` of the `ERROR` status after a failed bind, and the
 * card shows that text; these are only the fallback when a status carries none. Which outcome it
 * was comes from the status's `reason_name`, never from the text.
 */
export const BIND_FAILURES = {
  uid_conflict: 'This account is already linked to another person in this workspace.',
  person_conflict: 'This person is already linked to another account.',
  refused: 'This account cannot join this workspace. Contact your admin or owner.'
} as const;

export type BindFailure = keyof typeof BIND_FAILURES;

/** The bind failure a status reports by its reason, or `null`. */
export function bindFailureOf(status: Pick<SyncStatus, 'reason_name'>): BindFailure | null {
  return BIND_REASONS[status.reason_name] ?? null;
}

/**
 * A browser sign-in the workspace refused before anything was bound (ADR-096 section 3): the
 * address was removed from the workspace, or no workspace has it on its list. The daemon reports
 * it at once with the message the browser page shows, naming the address; these are only the
 * fallback when a status carries no text. Which refusal it was comes from the status's
 * `reason_name`, never from the text.
 */
export const SIGN_IN_REFUSALS = {
  removed: 'You were removed from the workspace. Ask your workspace owner or admin if you should be added again.',
  no_workspace:
    'No workspace has the address you signed in with on its list. Ask your workspace owner or admin to add it, then sign in again.'
} as const;

export type SignInRefusal = keyof typeof SIGN_IN_REFUSALS;

/** The refusal a status reports by its reason, or `null`. */
export function signInRefusalOf(status: Pick<SyncStatus, 'reason_name'>): SignInRefusal | null {
  if (status.reason_name === 'SIGN_IN_REMOVED') return 'removed';
  if (status.reason_name === 'SIGN_IN_NO_WORKSPACE') return 'no_workspace';
  return null;
}

/** What "Sign out and unbind" does, asked before it runs (ADR-096 section 7). */
export const UNBIND_CONFIRM_TEXT =
  'This disconnects this database from the workspace. The database and your local-only AI chats stay on this device. You are also signed out of your other workspaces here; sign in again to use them.';

/** First-launch and signed-out explanation (ADR-084 section 2, ADR-096 section 5). */
export const SIGN_IN_EXPLANATION =
  'Syncing needs a NodeSpace account. Your workspace owner or admin adds your email address in the app, then you sign in with the account you use for it. Until then you can keep using your local database; nothing leaves this device.';

/**
 * The first-launch prompt's offer to someone who only wants the free app (ADR-084 section 2): one
 * sentence and a link to core's public download, the releases page the uninstall text and the
 * website already name. It sits beside the Sync explanation, not in it, because the card shows that
 * text too and has no use for the link.
 */
export const CORE_DOWNLOAD_URL = 'https://github.com/NodeSpaceAI/nodespace-core/releases/latest';
export const CORE_DOWNLOAD_OFFER = 'Only want the free NodeSpace, without syncing?';
export const CORE_DOWNLOAD_LABEL = 'Download NodeSpace';

/** Where the first-launch prompt records that it was shown: a per-device convenience, the prompt works without it. */
export const FIRST_LAUNCH_SEEN_KEY = 'nodespace-sync:first-launch-prompt-seen';

/** The card when the Sync service does not answer: what it means, before the Sign in and Try again buttons. */
export const SYNC_UNAVAILABLE_TEXT = 'The Sync service is not running, or is still starting. Your local database works as usual.';
/** Sign in pressed while the service still does not answer. */
export const SIGN_IN_NEEDS_SERVICE = 'Sign-in can start once the Sync service answers. Try again in a moment.';
/** A status read that got no status back within its bound. */
export const SYNC_NO_ANSWER = 'The Sync service did not answer.';

export const SIGN_IN_FAILED_FALLBACK = 'The sign-in did not finish.';
export const SIGN_IN_TIMED_OUT = 'The browser sign-in took too long. Nothing was changed.';

/** How long the app waits for the browser sign-in: the daemon's 300 s limit plus a margin. */
export const SIGN_IN_WAIT_MS = 330_000;

// ─── The view ────────────────────────────────────────────────────────────────────────────

/** How a signed-in session is doing. */
export type Health = 'connecting' | 'connected' | 'syncing' | 'offline' | 'problem';

export type AccountView =
  | { kind: 'loading' }
  | { kind: 'unavailable'; detail: string }
  | { kind: 'signed-out' }
  | { kind: 'signing-in' }
  | { kind: 'sign-in-failed'; message: string }
  | { kind: 'bind-failed'; outcome: BindFailure; message: string }
  | { kind: 'sign-in-refused'; refusal: SignInRefusal; message: string }
  | { kind: 'sign-in-again' }
  | { kind: 'signed-in'; email: string; health: Health; detail: string }
  | { kind: 'first-sync-pending'; email: string; workspaceName: string }
  | { kind: 'bind-choice-pending'; workspaceName: string }
  | { kind: 'workspace-stopped'; email: string; reason: 'removed' | 'suspended'; message: string };

/** The status as a view, without regard to a sign-in the person just started. */
export function viewOfStatus(status: SyncStatus | null): AccountView {
  if (!status) return { kind: 'unavailable', detail: '' };
  const email = status.user_email;
  const detail = status.detail;
  // A workspace that stopped the session: the reason says which, the state only that it stopped.
  if (status.reason_name === 'REMOVED') return { kind: 'workspace-stopped', email, reason: 'removed', message: detail };
  if (status.reason_name === 'SUSPENDED') return { kind: 'workspace-stopped', email, reason: 'suspended', message: detail };
  switch (status.state_name) {
    case 'AUTH_REQUIRED':
      return status.reason_name === 'SESSION_EXPIRED' ? { kind: 'sign-in-again' } : { kind: 'signed-out' };
    case 'DISCONNECTED':
      // With an email the session is signed in but cut off. Without one, a detail means the
      // plugin lost the daemon; none means the database is simply not bound.
      if (email) return { kind: 'signed-in', email, health: 'offline', detail };
      return detail ? { kind: 'unavailable', detail } : { kind: 'signed-out' };
    case 'AUTHENTICATING':
      return email ? { kind: 'signed-in', email, health: 'connecting', detail } : { kind: 'signing-in' };
    case 'CONNECTING':
      return email ? { kind: 'signed-in', email, health: 'connecting', detail } : { kind: 'signing-in' };
    case 'SYNCING':
      return { kind: 'signed-in', email, health: 'syncing', detail };
    case 'CONNECTED':
      return { kind: 'signed-in', email, health: 'connected', detail };
    case 'ERROR': {
      // Refused in the browser before anything was bound: nobody is signed in by it.
      const refusal = signInRefusalOf(status);
      if (refusal) return { kind: 'sign-in-refused', refusal, message: detail || SIGN_IN_REFUSALS[refusal] };
      const outcome = bindFailureOf(status);
      // A failure reported with a session (a second workspace that could not be bound while the
      // first keeps syncing) is a problem of that session, not a signed-out sign-in.
      if (email && outcome) return { kind: 'signed-in', email, health: 'problem', detail };
      if (outcome) return { kind: 'bind-failed', outcome, message: detail || BIND_FAILURES[outcome] };
      // A browser sign-in that did not finish while a session is live (a second workspace): the
      // attempt failed, the session did not, so its card stays and shows the failure.
      if (status.reason_name === 'SIGN_IN_FAILED' && email) return { kind: 'signed-in', email, health: 'problem', detail };
      if (status.reason_name === 'SIGN_IN_FAILED') return { kind: 'sign-in-failed', message: SIGN_IN_FAILED_FALLBACK };
      // Any other error while nobody is signed in is a sign-in that could not finish (the
      // daemon's refusals such as "the active database changed"); with a session it is a
      // sync problem the session survives.
      return email ? { kind: 'signed-in', email, health: 'problem', detail } : { kind: 'sign-in-failed', message: detail || SIGN_IN_FAILED_FALLBACK };
    }
    case 'AWAITING_FIRST_SYNC_CONFIRMATION':
      return { kind: 'first-sync-pending', email, workspaceName: status.first_sync?.workspace_name ?? '' };
    case 'AWAITING_BIND_CHOICE':
      return { kind: 'bind-choice-pending', workspaceName: status.bind_choice?.workspace_name ?? '' };
    default:
      return { kind: 'unavailable', detail };
  }
}

// ─── The hold-off before "Connecting" ────────────────────────────────────────────────────

/** How long a steady session keeps its status when it drops to Connecting: a routine socket close is over in about half a second. */
export const CONNECTING_HOLD_OFF_MS = 1500;

const isSteady = (view: AccountView) => view.kind === 'signed-in' && (view.health === 'connected' || view.health === 'syncing');
const isConnecting = (view: AccountView) => view.kind === 'signed-in' && view.health === 'connecting';

/** What the card remembers to hold "Connecting" off: the last steady view, and whether the hold-off has run out. */
export type Hold = { steady: AccountView | null; expired: boolean };
export const noHold: Hold = { steady: null, expired: false };

/** The hold after `view` arrived: a steady view is remembered, Connecting after one keeps it, anything else forgets it. */
export function stepHold(hold: Hold, view: AccountView): Hold {
  if (isSteady(view)) return { steady: view, expired: false };
  if (isConnecting(view) && hold.steady) return hold;
  return noHold;
}

/** Whether the hold-off timer should be running: a steady session dropped to Connecting and the wait is not over. */
export const holdingOff = (hold: Hold, view: AccountView): boolean => isConnecting(view) && hold.steady !== null && !hold.expired;

/** The view to show: the last steady one while the hold-off runs, else the real one. */
export const viewShown = (hold: Hold, view: AccountView): AccountView => (holdingOff(hold, view) ? hold.steady! : view);

/** What the card remembers between events. */
export type AccountState = {
  /** Whether the first status read finished (successfully or not). */
  loaded: boolean;
  status: SyncStatus | null;
  /** Why the daemon could not be reached (a plugin command failed), or `null`. */
  unreachable: string | null;
  /** A browser sign-in the person started and the daemon has not finished. */
  attempt: boolean;
  /** The attempt began while a session was live (a second workspace): that session's own events do not end it. */
  fromSession: boolean;
  /** A local failure to start or finish the attempt, shown until the next try. */
  error: string | null;
  /** The status the person cancelled waiting on: the progress view is not shown for that very event. */
  cancelledOn: SyncStatus | null;
};

export const initialAccountState: AccountState = { loaded: false, status: null, unreachable: null, attempt: false, fromSession: false, error: null, cancelledOn: null };

/** The states that end a pending attempt: it either succeeded or failed on the daemon's side. */
/** What a second-workspace attempt produces: its confirmation screen, a refusal, or the workspace stopping. */
const ATTEMPT_RESULT = new Set(['ERROR', 'EVICTED', 'SUBSCRIPTION_EXPIRED', 'AWAITING_FIRST_SYNC_CONFIRMATION']);
const ENDS_ATTEMPT = new Set(['ERROR', 'SYNCING', 'CONNECTED', 'EVICTED', 'SUBSCRIPTION_EXPIRED', 'AWAITING_FIRST_SYNC_CONFIRMATION']);

export function onStatusRead(state: AccountState, status: SyncStatus | null): AccountState {
  // An event that arrived while the read was in flight is newer than the read.
  if (state.loaded) return state;
  return { ...state, loaded: true, status, unreachable: null };
}

/**
 * A read the person asked for from the unavailable view (Try again), with the status the card held
 * when the read began: it replaces what the card shows unless an event arrived meanwhile (newer).
 */
export function onStatusRechecked(state: AccountState, status: SyncStatus, before: SyncStatus | null): AccountState {
  if (state.status !== before) return state;
  return { ...state, loaded: true, status, unreachable: null };
}

/** Whether a view's main action starts a browser sign-in (Sign in, Sign in again, Try again after a failure). */
export function offersSignIn(view: AccountView): boolean {
  return ['signed-out', 'sign-in-again', 'sign-in-failed', 'bind-failed', 'sign-in-refused'].includes(view.kind);
}

export function onStatusFailed(state: AccountState, reason: string): AccountState {
  return { ...state, loaded: true, unreachable: reason };
}

export function onStatusEvent(state: AccountState, status: SyncStatus): AccountState {
  // An attempt started on a live session (the daemon stamps that session's email on every event)
  // ends only on what the attempt itself produces; the first workspace's SYNCING and CONNECTED do not.
  // The choice of database is the attempt's last wait: any event after it (a cancel, the bind's
  // result) ends the attempt, and the choice itself does not.
  const choiceWait = status.state_name === 'AWAITING_BIND_CHOICE';
  const leftChoice = state.status?.state_name === 'AWAITING_BIND_CHOICE' && !choiceWait;
  const ended = !choiceWait && (leftChoice || (state.attempt && state.fromSession
    ? ATTEMPT_RESULT.has(status.state_name) || status.state_name === 'AUTH_REQUIRED'
    : ENDS_ATTEMPT.has(status.state_name) || status.user_email !== ''));
  return { ...state, loaded: true, status, unreachable: null, attempt: ended ? false : state.attempt, fromSession: ended ? false : state.fromSession, error: ended ? null : state.error };
}

export function onSignInStarted(state: AccountState): AccountState {
  return { ...state, attempt: true, fromSession: (state.status?.user_email ?? '') !== '', error: null, cancelledOn: null };
}

export function onSignInEnded(state: AccountState, error: string | null): AccountState {
  return { ...state, attempt: false, fromSession: false, error, cancelledOn: error === null ? state.status : null };
}

/** The one view the card renders. A pending attempt hides the idle states the daemon keeps reporting. */
export function viewOf(state: AccountState): AccountView {
  if (state.error) {
    // A sign-in that failed on this side (the wait ran out, the daemon refused to start it)
    // while a session is live is that attempt's failure, not the session's: the card stays.
    const live = state.unreachable === null && state.loaded ? viewOfStatus(state.status) : null;
    if (live?.kind === 'signed-in') return { ...live, health: 'problem', detail: state.error };
    return { kind: 'sign-in-failed', message: state.error };
  }
  if (state.unreachable !== null) return { kind: 'unavailable', detail: state.unreachable };
  if (!state.loaded) return { kind: 'loading' };
  const view = viewOfStatus(state.status);
  if (state.attempt && ['signed-out', 'sign-in-again', 'signing-in', 'sign-in-failed', 'bind-failed', 'sign-in-refused'].includes(view.kind)) {
    return { kind: 'signing-in' };
  }
  // A second workspace's browser sign-in: the first session keeps reporting, the card waits with Cancel.
  if (state.attempt && state.fromSession && view.kind === 'signed-in') return { kind: 'signing-in' };
  // Cancelled while the daemon was reporting the browser sign-in: that report is not shown again.
  if (view.kind === 'signing-in' && !state.attempt && state.cancelledOn === state.status) return { kind: 'signed-out' };
  return view;
}

// ─── The workspace line ──────────────────────────────────────────────────────────────────

const ROLE_LABELS: Record<string, string> = { owner: 'Owner', tenant_admin: 'Admin', 'tenant-admin': 'Admin', member: 'Member' };

export function roleLabel(role: string): string {
  return ROLE_LABELS[role] ?? role;
}

/**
 * The workspace this device's database is bound to, out of the person's discovery rows. The
 * daemon's rows mark no bound workspace (`source` `bound` says only that the person has an
 * identity there, and a person can have one in several), so the plugin marks `current` on the
 * row whose person is the database's bound identity. None marked means none is named rather
 * than a guessed one.
 */
export function boundWorkspace(rows: readonly Workspace[]): Workspace | null {
  const current = rows.filter((w) => w.current);
  return current.length === 1 ? current[0] : null;
}

/** What the account card offers for a workspace other than the one this device is on. */
export type WorkspaceAction =
  /** Its database is on this device: make it the active one. */
  | 'switch'
  /** No database for it here yet: the browser sign-in creates one. */
  | 'sign-in'
  /** The workspace has stopped for this person (removed or suspended): nothing to switch to. */
  | 'none';

/** The workspaces the person can move to: every row but the one this device's database is bound to. */
export function otherWorkspaces(rows: readonly Workspace[]): Workspace[] {
  return rows.filter((w) => !w.current);
}

export function workspaceAction(workspace: Workspace): WorkspaceAction {
  if (workspace.status !== 'active') return 'none';
  return workspace.database_id ? 'switch' : 'sign-in';
}

export const WORKSPACE_STATUS_LABELS: Record<string, string> = { removed: 'Removed', suspended: 'Suspended' };

export const HEALTH_LABELS: Record<Health, string> = {
  connecting: 'Connecting',
  connected: 'Connected',
  syncing: 'Syncing',
  offline: 'Offline',
  problem: 'Problem'
};
