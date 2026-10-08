// The account logic alone: how daemon statuses become views, the exact bind-failure texts, and the
// attempt bookkeeping. Runs under core's vitest (see sync-extension.test.ts).
import { describe, expect, it } from 'vitest';
import {
  BIND_FAILURES,
  SIGN_IN_FAILED_FALLBACK,
  bindFailureOf,
  boundWorkspace,
  initialAccountState,
  onSignInEnded,
  onSignInStarted,
  onStatusEvent,
  onStatusFailed,
  onStatusRead,
  roleLabel,
  viewOf,
  viewOfStatus,
  type SyncStatus,
  type Workspace
} from './account';

function status(state_name: string, extra: Partial<SyncStatus> = {}): SyncStatus {
  return { state: 0, state_name, detail: '', user_email: '', ...extra };
}

describe('the bind-failure texts (ADR-096 section 5)', () => {
  it('are exactly the documented sentences', () => {
    expect(BIND_FAILURES).toEqual({
      uid_conflict: 'This account is already linked to another person in this workspace.',
      person_conflict: 'This person is already linked to another account.',
      refused: 'This account cannot join this workspace. Contact your admin or owner.'
    });
  });

  it('are told apart by the exact detail only', () => {
    expect(bindFailureOf(BIND_FAILURES.refused)).toBe('refused');
    expect(bindFailureOf(BIND_FAILURES.uid_conflict)).toBe('uid_conflict');
    expect(bindFailureOf(BIND_FAILURES.person_conflict)).toBe('person_conflict');
    expect(bindFailureOf(BIND_FAILURES.refused + ' ')).toBeNull();
    expect(bindFailureOf('internal detail')).toBeNull();
  });
});

describe('viewOfStatus', () => {
  it('no status at all is unavailable', () => {
    expect(viewOfStatus(null)).toEqual({ kind: 'unavailable', detail: '' });
  });

  it('AUTH_REQUIRED is signed out, except after a rejected refresh', () => {
    expect(viewOfStatus(status('AUTH_REQUIRED', { detail: 'signed out' }))).toEqual({ kind: 'signed-out' });
    expect(viewOfStatus(status('AUTH_REQUIRED', { detail: 'no token — awaiting sign-in' }))).toEqual({ kind: 'signed-out' });
    expect(viewOfStatus(status('AUTH_REQUIRED', { detail: 'refresh failed — awaiting re-sign-in' }))).toEqual({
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
      expect(viewOfStatus(status('ERROR', { detail: text }))).toEqual({ kind: 'bind-failed', outcome, message: text });
    }
  });

  it('a browser sign-in that did not finish is a sign-in failure with a plain message', () => {
    expect(viewOfStatus(status('ERROR', { detail: 'PKCE failed: timed out waiting for the callback' }))).toEqual({
      kind: 'sign-in-failed',
      message: SIGN_IN_FAILED_FALLBACK
    });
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
    expect(viewOfStatus(status('EVICTED', { user_email: 'a@example.com', detail: 'You have been removed from this workspace.' }))).toEqual({
      kind: 'workspace-stopped',
      email: 'a@example.com',
      reason: 'removed',
      message: 'You have been removed from this workspace.'
    });
    expect(viewOfStatus(status('SUBSCRIPTION_EXPIRED', { user_email: 'a@example.com' }))).toMatchObject({
      kind: 'workspace-stopped',
      reason: 'suspended'
    });
  });

  it('the first-sync wait names the workspace', () => {
    expect(
      viewOfStatus(status('AWAITING_FIRST_SYNC_CONFIRMATION', { user_email: 'a@example.com', first_sync: { workspace_name: 'Acme', node_count: 3 } }))
    ).toEqual({ kind: 'first-sync-pending', email: 'a@example.com', workspaceName: 'Acme' });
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
    expect(viewOf(onSignInStarted(read(status('AUTH_REQUIRED', { detail: 'refresh failed' }))))).toEqual({ kind: 'signing-in' });
  });

  it('the daemon finishing the attempt ends the wait: signed in, a bind failure, or a failed sign-in', () => {
    const waiting = onSignInStarted(read(status('AUTH_REQUIRED')));
    expect(viewOf(onStatusEvent(waiting, status('CONNECTED', { user_email: 'a@example.com' }))).kind).toBe('signed-in');
    expect(viewOf(onStatusEvent(waiting, status('ERROR', { detail: BIND_FAILURES.refused }))).kind).toBe('bind-failed');
    expect(viewOf(onStatusEvent(waiting, status('ERROR', { detail: 'PKCE failed: x' }))).kind).toBe('sign-in-failed');
    expect(onStatusEvent(waiting, status('CONNECTED', { user_email: 'a@example.com' })).attempt).toBe(false);
  });

  it('after the daemon reports a failure the wait is over, so a later idle status shows signed out', () => {
    let state = onSignInStarted(read(status('AUTH_REQUIRED')));
    state = onStatusEvent(state, status('ERROR', { detail: BIND_FAILURES.refused }));
    expect(viewOf(onStatusEvent(state, status('AUTH_REQUIRED', { detail: 'signed out' })))).toEqual({ kind: 'signed-out' });
  });

  it('a session that stalls after sign-in does not leave the wait pending', () => {
    let state = onSignInStarted(read(status('AUTH_REQUIRED')));
    state = onStatusEvent(state, status('DISCONNECTED', { user_email: 'a@example.com' }));
    expect(viewOf(onStatusEvent(state, status('AUTH_REQUIRED', { detail: 'signed out' })))).toEqual({ kind: 'signed-out' });
  });

  it('Try again over a shown failure shows the progress at once', () => {
    const failed = read(status('ERROR', { detail: BIND_FAILURES.refused }));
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
