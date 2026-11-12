// The account logic alone: how daemon statuses become views, the exact bind-failure texts, and the
// attempt bookkeeping. Runs under core's vitest (see sync-extension.test.ts).
import { describe, expect, it } from 'vitest';
import {
  BIND_FAILURES,
  CONNECTING_HOLD_OFF_MS,
  holdingOff,
  noHold,
  stepHold,
  viewShown,
  type AccountView,
  SIGN_IN_FAILED_FALLBACK,
  SIGN_IN_REFUSALS,
  bindFailureOf,
  signInRefusalOf,
  boundWorkspace,
  initialAccountState,
  onSignInEnded,
  SIGN_IN_TIMED_OUT,
  onSignInStarted,
  onStatusEvent,
  onStatusFailed,
  onStatusRead,
  onStatusRechecked,
  offersSignIn,
  otherWorkspaces,
  roleLabel,
  viewOf,
  viewOfStatus,
  workspaceAction,
  type SyncStatus,
  type Workspace
} from './account';

function status(state_name: string, extra: Partial<SyncStatus> = {}): SyncStatus {
  return { state: 0, state_name, detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: '', ...extra };
}

describe('the bind-failure texts (ADR-096 section 5)', () => {
  it('are exactly the documented sentences', () => {
    expect(BIND_FAILURES).toEqual({
      uid_conflict: 'This account is already linked to another person in this workspace.',
      person_conflict: 'This person is already linked to another account.',
      refused: 'This account cannot join this workspace. Contact your admin or owner.'
    });
  });

  it('are told apart by the typed reason only, never by the text', () => {
    expect(bindFailureOf({ reason_name: 'BIND_REFUSED' })).toBe('refused');
    expect(bindFailureOf({ reason_name: 'BIND_UID_CONFLICT' })).toBe('uid_conflict');
    expect(bindFailureOf({ reason_name: 'BIND_PERSON_CONFLICT' })).toBe('person_conflict');
    expect(bindFailureOf({ reason_name: 'REASON_UNSPECIFIED' })).toBeNull();
    expect(bindFailureOf({ reason_name: 'UNKNOWN' })).toBeNull();
  });
});

describe('viewOfStatus', () => {
  it('no status at all is unavailable', () => {
    expect(viewOfStatus(null)).toEqual({ kind: 'unavailable', detail: '' });
  });

  it('AUTH_REQUIRED is signed out, except after a rejected refresh', () => {
    expect(viewOfStatus(status('AUTH_REQUIRED', { detail: 'signed out' }))).toEqual({ kind: 'signed-out' });
    expect(viewOfStatus(status('AUTH_REQUIRED', { detail: 'no token — awaiting sign-in' }))).toEqual({ kind: 'signed-out' });
    expect(viewOfStatus(status('AUTH_REQUIRED', { reason_name: 'SESSION_EXPIRED' }))).toEqual({ kind: 'sign-in-again' });
  });

  it('"Sign in again" is decided by the reason, whatever the daemon words its text', () => {
    // The old wording without the reason is signed out; any wording with the reason is "Sign in again".
    expect(viewOfStatus(status('AUTH_REQUIRED', { detail: 'refresh failed — awaiting re-sign-in' }))).toEqual({ kind: 'signed-out' });
    expect(viewOfStatus(status('AUTH_REQUIRED', { detail: 'something else entirely', reason_name: 'SESSION_EXPIRED' }))).toEqual({
      kind: 'sign-in-again'
    });
  });

  it('AUTHENTICATING without an account is the browser sign-in in progress', () => {
    expect(viewOfStatus(status('AUTHENTICATING', { detail: 'opening the browser to sign in' }))).toEqual({ kind: 'signing-in' });
  });

  it('AUTHENTICATING with an account is a resumed session connecting', () => {
    expect(viewOfStatus(status('AUTHENTICATING', { user_email: 'a@example.com' }))).toMatchObject({
      kind: 'signed-in',
      health: 'connecting'
    });
  });

  it('CONNECTING with an account is a session whose connection is down, still signed in', () => {
    // The daemon reports CONNECTING while a live session's realtime connection is lost and
    // reconnecting: the card keeps the account (and Sign out), never shows a sign-in.
    expect(viewOfStatus(status('CONNECTING', { user_email: 'a@example.com' }))).toEqual({
      kind: 'signed-in',
      email: 'a@example.com',
      health: 'connecting',
      detail: ''
    });
  });

  it('CONNECTED and SYNCING are signed in with the account', () => {
    expect(viewOfStatus(status('CONNECTED', { user_email: 'a@example.com' }))).toEqual({
      kind: 'signed-in',
      email: 'a@example.com',
      health: 'connected',
      detail: ''
    });
    expect(viewOfStatus(status('SYNCING', { user_email: 'a@example.com' }))).toMatchObject({ health: 'syncing' });
  });

  it('DISCONNECTED is signed out, offline or unavailable by what it carries', () => {
    expect(viewOfStatus(status('DISCONNECTED'))).toEqual({ kind: 'signed-out' });
    expect(viewOfStatus(status('DISCONNECTED', { user_email: 'a@example.com' }))).toMatchObject({ kind: 'signed-in', health: 'offline' });
    expect(viewOfStatus(status('DISCONNECTED', { detail: 'status stream ended' }))).toEqual({
      kind: 'unavailable',
      detail: 'status stream ended'
    });
  });

  it('each failing bind outcome shows its exact text', () => {
    for (const [outcome, text] of Object.entries(BIND_FAILURES)) {
      const reason_name = { uid_conflict: 'BIND_UID_CONFLICT', person_conflict: 'BIND_PERSON_CONFLICT', refused: 'BIND_REFUSED' }[outcome];
      expect(viewOfStatus(status('ERROR', { detail: text, reason_name }))).toEqual({ kind: 'bind-failed', outcome, message: text });
    }
  });

  it('a bind failure is told by its reason: reworded text still counts, the exact old text without the reason does not', () => {
    expect(viewOfStatus(status('ERROR', { detail: 'Reworded refusal.', reason_name: 'BIND_REFUSED' }))).toEqual({
      kind: 'bind-failed',
      outcome: 'refused',
      message: 'Reworded refusal.'
    });
    expect(viewOfStatus(status('ERROR', { detail: '', reason_name: 'BIND_REFUSED' }))).toMatchObject({ message: BIND_FAILURES.refused });
    expect(viewOfStatus(status('ERROR', { detail: BIND_FAILURES.refused })).kind).toBe('sign-in-failed');
  });

  it('a browser sign-in that did not finish is a sign-in failure with a plain message', () => {
    expect(viewOfStatus(status('ERROR', { detail: 'any wording', reason_name: 'SIGN_IN_FAILED' }))).toEqual({
      kind: 'sign-in-failed',
      message: SIGN_IN_FAILED_FALLBACK
    });
    // Without the reason the text is shown as it is: the old prefix decides nothing.
    expect(viewOfStatus(status('ERROR', { detail: 'PKCE failed: timed out' }))).toEqual({
      kind: 'sign-in-failed',
      message: 'PKCE failed: timed out'
    });
  });

  it('a sign-in refused in the browser shows the daemon message, by its reason, with a fallback text', () => {
    const removed = 'm@example.test was removed from the workspace. Ask your workspace owner or admin if you should be added again.';
    expect(viewOfStatus(status('ERROR', { detail: removed, reason_name: 'SIGN_IN_REMOVED' }))).toEqual({
      kind: 'sign-in-refused',
      refusal: 'removed',
      message: removed
    });
    expect(viewOfStatus(status('ERROR', { reason_name: 'SIGN_IN_NO_WORKSPACE' }))).toEqual({
      kind: 'sign-in-refused',
      refusal: 'no_workspace',
      message: SIGN_IN_REFUSALS.no_workspace
    });
    expect(viewOfStatus(status('ERROR', { reason_name: 'SIGN_IN_REMOVED' }))).toMatchObject({ message: SIGN_IN_REFUSALS.removed });
    // The same words without the reason are not a refusal.
    expect(viewOfStatus(status('ERROR', { detail: removed })).kind).toBe('sign-in-failed');
    expect(signInRefusalOf({ reason_name: 'SIGN_IN_REMOVED' })).toBe('removed');
    expect(signInRefusalOf({ reason_name: 'SIGN_IN_NO_WORKSPACE' })).toBe('no_workspace');
    expect(signInRefusalOf({ reason_name: 'SIGN_IN_FAILED' })).toBeNull();
    expect(signInRefusalOf({ reason_name: 'REMOVED' })).toBeNull();
  });

  it('another error with nobody signed in shows the daemon text, with a session it is a problem of that session', () => {
    expect(viewOfStatus(status('ERROR', { detail: 'Could not open the database: locked' }))).toEqual({
      kind: 'sign-in-failed',
      message: 'Could not open the database: locked'
    });
    expect(viewOfStatus(status('ERROR', { detail: 'push failed', user_email: 'a@example.com' }))).toEqual({
      kind: 'signed-in',
      email: 'a@example.com',
      health: 'problem',
      detail: 'push failed'
    });
  });

  it('the workspace states keep the person signed in and carry the daemon message', () => {
    expect(viewOfStatus(status('EVICTED', { user_email: 'a@example.com', detail: 'You have been removed from this workspace.', reason_name: 'REMOVED' }))).toEqual({
      kind: 'workspace-stopped',
      email: 'a@example.com',
      reason: 'removed',
      message: 'You have been removed from this workspace.'
    });
    expect(viewOfStatus(status('SUBSCRIPTION_EXPIRED', { user_email: 'a@example.com', reason_name: 'SUSPENDED' }))).toMatchObject({
      kind: 'workspace-stopped',
      reason: 'suspended'
    });
  });

  it('removed and suspended are told apart by the reason, not by the wording or the state name', () => {
    const stopped = (detail: string, reason_name: string) =>
      viewOfStatus(status('EVICTED', { user_email: 'a@example.com', detail, reason_name }));
    // Swapped wording: the reason still decides.
    expect(stopped('Sync is suspended. Please contact your admin or owner.', 'REMOVED')).toMatchObject({ reason: 'removed' });
    expect(stopped('You have been removed from this workspace.', 'SUSPENDED')).toMatchObject({ reason: 'suspended' });
    // The documented wording without a reason is not a stop.
    expect(stopped('You have been removed from this workspace.', 'REASON_UNSPECIFIED').kind).toBe('unavailable');
  });

  it('the first-sync wait names the workspace', () => {
    expect(
      viewOfStatus(status('AWAITING_FIRST_SYNC_CONFIRMATION', { user_email: 'a@example.com', first_sync: { workspace_name: 'Acme', node_count: 3 } }))
    ).toEqual({ kind: 'first-sync-pending', email: 'a@example.com', workspaceName: 'Acme' });
  });

  it('the bind-choice wait names the workspace', () => {
    expect(
      viewOfStatus(status('AWAITING_BIND_CHOICE', { bind_choice: { workspace_name: 'Acme', owner_first_bind: false, current_database_name: 'Mine' } }))
    ).toEqual({ kind: 'bind-choice-pending', workspaceName: 'Acme' });
  });

  it('a state the plugin does not know is unavailable', () => {
    expect(viewOfStatus(status('UNKNOWN', { detail: 'x' }))).toEqual({ kind: 'unavailable', detail: 'x' });
  });
});

describe('the attempt bookkeeping', () => {
  const read = (s: SyncStatus | null) => onStatusRead(initialAccountState, s);

  it('shows loading until the first read finishes', () => {
    expect(viewOf(initialAccountState)).toEqual({ kind: 'loading' });
    expect(viewOf(read(status('AUTH_REQUIRED')))).toEqual({ kind: 'signed-out' });
  });

  it('an unreachable daemon is unavailable with the reason', () => {
    expect(viewOf(onStatusFailed(initialAccountState, 'the Sync daemon is not connected yet'))).toEqual({
      kind: 'unavailable',
      detail: 'the Sync daemon is not connected yet'
    });
  });

  it('Try again replaces what the card shows with the answer, unless an event arrived during the read', () => {
    const failed = onStatusFailed(initialAccountState, 'the Sync daemon is not connected yet');
    expect(viewOf(onStatusRechecked(failed, status('AUTH_REQUIRED'), failed.status))).toEqual({ kind: 'signed-out' });
    // An event that arrived during the read stands: the recheck does not overwrite it with its older read.
    const evented = onStatusEvent(failed, status('CONNECTED', { user_email: 'me@example.com' }));
    expect(onStatusRechecked(evented, status('AUTH_REQUIRED'), failed.status)).toBe(evented);
    // Unavailable because of a DISCONNECTED report (no read failure): the answer still replaces it.
    const lost = onStatusEvent(read(status('AUTH_REQUIRED')), status('DISCONNECTED', { detail: 'status stream ended' }));
    expect(viewOf(lost).kind).toBe('unavailable');
    expect(viewOf(onStatusRechecked(lost, status('AUTH_REQUIRED'), lost.status))).toEqual({ kind: 'signed-out' });
    // A later status event recovers the card by itself as well.
    expect(viewOf(onStatusEvent(failed, status('AUTH_REQUIRED')))).toEqual({ kind: 'signed-out' });
  });

  it('the views whose action starts a browser sign-in', () => {
    expect(offersSignIn({ kind: 'signed-out' })).toBe(true);
    expect(offersSignIn({ kind: 'sign-in-again' })).toBe(true);
    expect(offersSignIn({ kind: 'sign-in-failed', message: 'x' })).toBe(true);
    expect(offersSignIn({ kind: 'bind-failed', outcome: 'tenant_mismatch', message: 'x' } as never)).toBe(true);
    expect(offersSignIn({ kind: 'sign-in-refused', refusal: 'removed', message: 'x' })).toBe(true);
    expect(offersSignIn({ kind: 'signed-in', email: 'a@b', health: 'connected', detail: '' })).toBe(false);
    expect(offersSignIn({ kind: 'signing-in' })).toBe(false);
    expect(offersSignIn({ kind: 'unavailable', detail: '' })).toBe(false);
  });

  it('a started attempt shows the progress over the idle states the daemon keeps reporting', () => {
    let state = onSignInStarted(read(status('AUTH_REQUIRED')));
    expect(viewOf(state)).toEqual({ kind: 'signing-in' });
    // The orchestrator repeats AUTH_REQUIRED while no token exists; that must not end the wait.
    state = onStatusEvent(state, status('AUTH_REQUIRED', { detail: 'no token — awaiting sign-in' }));
    expect(viewOf(state)).toEqual({ kind: 'signing-in' });
    state = onStatusEvent(state, status('AUTHENTICATING'));
    expect(viewOf(state)).toEqual({ kind: 'signing-in' });
  });

  it('a started attempt also covers Sign in again', () => {
    expect(viewOf(onSignInStarted(read(status('AUTH_REQUIRED', { reason_name: 'SESSION_EXPIRED' }))))).toEqual({ kind: 'signing-in' });
  });

  it('the daemon finishing the attempt ends the wait: signed in, a bind failure, or a failed sign-in', () => {
    const waiting = onSignInStarted(read(status('AUTH_REQUIRED')));
    expect(viewOf(onStatusEvent(waiting, status('CONNECTED', { user_email: 'a@example.com' }))).kind).toBe('signed-in');
    expect(viewOf(onStatusEvent(waiting, status('ERROR', { detail: BIND_FAILURES.refused, reason_name: 'BIND_REFUSED' }))).kind).toBe('bind-failed');
    expect(viewOf(onStatusEvent(waiting, status('ERROR', { detail: 'PKCE failed: x', reason_name: 'SIGN_IN_FAILED' }))).kind).toBe('sign-in-failed');
    expect(onStatusEvent(waiting, status('CONNECTED', { user_email: 'a@example.com' })).attempt).toBe(false);
  });

  it('a refusal from the browser ends the wait at once and offers Sign in; starting again shows the progress', () => {
    const waiting = onSignInStarted(read(status('AUTH_REQUIRED')));
    const refused = onStatusEvent(waiting, status('ERROR', { detail: 'No workspace has s@example.test on its list.', reason_name: 'SIGN_IN_NO_WORKSPACE' }));
    expect(refused.attempt).toBe(false);
    expect(viewOf(refused)).toEqual({ kind: 'sign-in-refused', refusal: 'no_workspace', message: 'No workspace has s@example.test on its list.' });
    expect(offersSignIn(viewOf(refused))).toBe(true);
    expect(viewOf(onSignInStarted(refused))).toEqual({ kind: 'signing-in' });
  });

  it('after the daemon reports a failure the wait is over, so a later idle status shows signed out', () => {
    let state = onSignInStarted(read(status('AUTH_REQUIRED')));
    state = onStatusEvent(state, status('ERROR', { detail: BIND_FAILURES.refused, reason_name: 'BIND_REFUSED' }));
    expect(viewOf(onStatusEvent(state, status('AUTH_REQUIRED', { detail: 'signed out' })))).toEqual({ kind: 'signed-out' });
  });

  it('a session that stalls after sign-in does not leave the wait pending', () => {
    let state = onSignInStarted(read(status('AUTH_REQUIRED')));
    state = onStatusEvent(state, status('DISCONNECTED', { user_email: 'a@example.com' }));
    expect(viewOf(onStatusEvent(state, status('AUTH_REQUIRED', { detail: 'signed out' })))).toEqual({ kind: 'signed-out' });
  });

  it('Try again over a shown failure shows the progress at once', () => {
    const failed = read(status('ERROR', { detail: BIND_FAILURES.refused, reason_name: 'BIND_REFUSED' }));
    expect(viewOf(failed).kind).toBe('bind-failed');
    expect(viewOf(onSignInStarted(failed))).toEqual({ kind: 'signing-in' });
  });

  it('cancelling while the daemon reports the browser sign-in returns to signed out', () => {
    const waiting = onSignInStarted(read(status('AUTHENTICATING', { detail: 'opening the browser to sign in' })));
    expect(viewOf(onSignInEnded(waiting, null))).toEqual({ kind: 'signed-out' });
  });

  it('a local failure shows until the next attempt starts', () => {
    const failed = onSignInEnded(onSignInStarted(read(status('AUTH_REQUIRED'))), 'InitiateOAuth failed: no sync host');
    expect(viewOf(failed)).toEqual({ kind: 'sign-in-failed', message: 'InitiateOAuth failed: no sync host' });
    expect(viewOf(onSignInStarted(failed))).toEqual({ kind: 'signing-in' });
  });

  it('cancelling returns to what the daemon reports', () => {
    expect(viewOf(onSignInEnded(onSignInStarted(read(status('AUTH_REQUIRED'))), null))).toEqual({ kind: 'signed-out' });
  });
});

describe('the workspace line', () => {
  const row = (over: Partial<Workspace>): Workspace => ({
    tenant_schema: 'tenant_a',
    display_name: 'Acme',
    person_node_id: 'p1',
    role: 'member',
    status: 'active',
    source: 'bound',
    current: false,
    database_id: '',
    active: false,
    ...over
  });

  it('names the workspace the plugin marked current, among several the person has an identity in', () => {
    const rows = [row({}), row({ tenant_schema: 'tenant_b', display_name: 'Other', current: true })];
    expect(boundWorkspace(rows)?.display_name).toBe('Other');
  });

  it('names none when no row is marked, rather than guess from `source`', () => {
    expect(boundWorkspace([row({}), row({ tenant_schema: 'tenant_b', display_name: 'Other' })])).toBeNull();
    expect(boundWorkspace([row({})])).toBeNull();
    expect(boundWorkspace([])).toBeNull();
  });

  it('labels the roles', () => {
    expect(roleLabel('owner')).toBe('Owner');
    expect(roleLabel('tenant_admin')).toBe('Admin');
    expect(roleLabel('member')).toBe('Member');
    expect(roleLabel('guest')).toBe('guest');
  });
});

describe('moving between workspaces', () => {
  const ws = (tenant_schema: string, extra: Partial<Workspace> = {}) => ({
    tenant_schema,
    display_name: tenant_schema,
    person_node_id: 'p',
    role: 'member',
    status: 'active',
    source: 'bound',
    current: false,
    database_id: '',
    active: false,
    ...extra
  }) as Workspace;

  it('lists every workspace but the one this device is on', () => {
    const rows = [ws('a', { current: true, database_id: 'db-a' }), ws('b', { database_id: 'db-b' }), ws('c')];
    expect(otherWorkspaces(rows).map((w) => w.tenant_schema)).toEqual(['b', 'c']);
    expect(otherWorkspaces([ws('a')]).map((w) => w.tenant_schema)).toEqual(['a']);
  });

  it('switches to a workspace whose database is here and signs in to one that has none', () => {
    expect(workspaceAction(ws('b', { database_id: 'db-b' }))).toBe('switch');
    expect(workspaceAction(ws('c'))).toBe('sign-in');
  });

  it('offers nothing for a workspace that has stopped for the person', () => {
    expect(workspaceAction(ws('b', { database_id: 'db-b', status: 'removed' }))).toBe('none');
    expect(workspaceAction(ws('c', { status: 'suspended' }))).toBe('none');
  });
});

describe('a bind failure that arrives with a session', () => {
  it('is a problem of the signed-in session, not a signed-out sign-in', () => {
    const view = viewOfStatus(status('ERROR', { user_email: 'me@example.com', detail: BIND_FAILURES.refused, reason_name: 'BIND_REFUSED' }));
    expect(view).toEqual({ kind: 'signed-in', email: 'me@example.com', health: 'problem', detail: BIND_FAILURES.refused });
    expect(viewOfStatus(status('ERROR', { detail: BIND_FAILURES.refused, reason_name: 'BIND_REFUSED' })).kind).toBe('bind-failed');
  });
});

describe('a browser sign-in that did not finish while a session is live', () => {
  it('is a problem the signed-in card shows, not the signed-out sign-in failure', () => {
    const failed = status('ERROR', { user_email: 'me@example.com', detail: 'PKCE failed: timed out', reason_name: 'SIGN_IN_FAILED' });
    expect(viewOfStatus(failed)).toEqual({ kind: 'signed-in', email: 'me@example.com', health: 'problem', detail: 'PKCE failed: timed out' });
    // Nobody signed in: still the sign-in failure.
    expect(viewOfStatus({ ...failed, user_email: '' }).kind).toBe('sign-in-failed');
  });

  it('ends the second-workspace wait and leaves the live card showing the failure', () => {
    const live = status('CONNECTED', { user_email: 'me@example.com' });
    const waiting = onSignInStarted(onStatusRead(initialAccountState, live));
    const ended = onStatusEvent(waiting, { ...live, state_name: 'ERROR', detail: 'PKCE failed: closed', reason_name: 'SIGN_IN_FAILED' });
    expect(ended.attempt).toBe(false);
    expect(viewOf(ended)).toMatchObject({ kind: 'signed-in', health: 'problem', detail: 'PKCE failed: closed' });
    // Sign in again from there starts a fresh wait.
    expect(viewOf(onSignInStarted(ended))).toEqual({ kind: 'signing-in' });
  });
});

describe('a sign-in that failed on this side while a session is live', () => {
  const live = status('CONNECTED', { user_email: 'me@example.com' });
  it('keeps the signed-in card with the error, for a wait that ran out or a refused start', () => {
    const started = onSignInStarted(onStatusRead(initialAccountState, live));
    expect(viewOf(onSignInEnded(started, SIGN_IN_TIMED_OUT))).toEqual({
      kind: 'signed-in',
      email: 'me@example.com',
      health: 'problem',
      detail: SIGN_IN_TIMED_OUT
    });
  });
  it('is still the sign-in failure when nobody is signed in', () => {
    const started = onSignInStarted(onStatusRead(initialAccountState, status('AUTH_REQUIRED')));
    expect(viewOf(onSignInEnded(started, SIGN_IN_TIMED_OUT))).toEqual({ kind: 'sign-in-failed', message: SIGN_IN_TIMED_OUT });
  });
});

describe('the bind-choice wait of a sign-in', () => {
  const waiting = (extra: Partial<SyncStatus> = {}) => status('AWAITING_BIND_CHOICE', { bind_choice: { workspace_name: 'Acme', owner_first_bind: true, current_database_name: 'Mine' }, ...extra });

  it('does not end the attempt, and shows the wait', () => {
    const started = onSignInStarted(onStatusRead(initialAccountState, status('AUTH_REQUIRED')));
    const state = onStatusEvent(started, waiting());
    expect(state.attempt).toBe(true);
    expect(viewOf(state)).toEqual({ kind: 'bind-choice-pending', workspaceName: 'Acme' });
    // Even with an email stamped on the event, the wait is not the attempt's result.
    expect(onStatusEvent(started, waiting({ user_email: 'me@example.com' })).attempt).toBe(true);
  });

  it('ends the attempt on the first event after it, so a cancel returns to signed out', () => {
    const started = onSignInStarted(onStatusRead(initialAccountState, status('AUTH_REQUIRED')));
    const waitingState = onStatusEvent(started, waiting());
    const after = onStatusEvent(waitingState, status('DISCONNECTED'));
    expect(after.attempt).toBe(false);
    expect(viewOf(after)).toEqual({ kind: 'signed-out' });
  });

  it('on a live session also ends on the event after the wait', () => {
    const live = (name: string, extra: Partial<SyncStatus> = {}) => status(name, { user_email: 'me@example.com', ...extra });
    const started = onSignInStarted(onStatusRead(initialAccountState, live('CONNECTED')));
    const waitingState = onStatusEvent(started, waiting({ user_email: 'me@example.com' }));
    expect(waitingState.attempt).toBe(true);
    expect(onStatusEvent(waitingState, live('CONNECTED')).attempt).toBe(false);
  });
});

describe('a second workspace sign-in on a live session', () => {
  const live = (name: string, extra: Partial<SyncStatus> = {}) => status(name, { user_email: 'me@example.com', ...extra });
  const started = () => onSignInStarted(onStatusRead(initialAccountState, live('CONNECTED')));

  it('keeps waiting, with the progress view, while the first session keeps reporting', () => {
    let state = onStatusEvent(started(), live('AUTHENTICATING'));
    state = onStatusEvent(state, live('SYNCING'));
    state = onStatusEvent(state, live('CONNECTED'));
    expect(state.attempt).toBe(true);
    expect(viewOf(state)).toEqual({ kind: 'signing-in' });
  });

  it('ends on the confirmation screen, a refusal, or Cancel', () => {
    expect(onStatusEvent(started(), live('AWAITING_FIRST_SYNC_CONFIRMATION')).attempt).toBe(false);
    expect(onStatusEvent(started(), live('ERROR', { reason_name: 'BIND_REFUSED' })).attempt).toBe(false);
    const cancelled = onSignInEnded(started(), null);
    expect(cancelled.attempt).toBe(false);
    expect(viewOf(onStatusEvent(cancelled, live('CONNECTED'))).kind).toBe('signed-in');
  });
});

describe('the hold-off before Connecting', () => {
  const signedIn = (health: 'connected' | 'syncing' | 'connecting' | 'offline' | 'problem'): AccountView => ({ kind: 'signed-in', email: 'me@example.com', health, detail: '' });

  it('keeps the steady view while a steady session is Connecting, until the wait runs out', () => {
    const steady = signedIn('connected');
    const connecting = signedIn('connecting');
    let hold = stepHold(noHold, steady);
    hold = stepHold(hold, connecting);
    expect(holdingOff(hold, connecting)).toBe(true);
    expect(viewShown(hold, connecting)).toBe(steady);
    hold = { ...hold, expired: true };
    expect(holdingOff(hold, connecting)).toBe(false);
    expect(viewShown(hold, connecting)).toBe(connecting);
    // Still Connecting after the wait: the hold stays spent.
    expect(stepHold(hold, connecting).expired).toBe(true);
    expect(CONNECTING_HOLD_OFF_MS).toBeGreaterThan(500);
  });

  it('shows Connecting at once when there was no steady session, and anything but Connecting at once', () => {
    const connecting = signedIn('connecting');
    expect(viewShown(stepHold(noHold, connecting), connecting)).toBe(connecting);
    const held = stepHold(stepHold(noHold, signedIn('syncing')), connecting);
    for (const next of [signedIn('offline'), signedIn('problem'), { kind: 'signed-out' } as AccountView]) {
      expect(viewShown(stepHold(held, next), next)).toBe(next);
    }
    // After a non-Connecting view the memory is gone: a later Connecting is not held.
    expect(holdingOff(stepHold(stepHold(held, signedIn('offline')), connecting), connecting)).toBe(false);
  });

  it('a new steady view starts a fresh hold-off', () => {
    const hold = stepHold({ steady: signedIn('connected'), expired: true }, signedIn('syncing'));
    expect(hold.expired).toBe(false);
  });
});
