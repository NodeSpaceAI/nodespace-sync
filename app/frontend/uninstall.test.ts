// The uninstall confirmation and flow: what the person is told, and that nothing is removed
// until they confirm.
import { describe, expect, it, vi } from 'vitest';
import {
  UNINSTALL_DATABASE_NOTE,
  UNINSTALL_KEEPS,
  UNINSTALL_NOTHING_TEXT,
  UNINSTALL_LABEL,
  UNINSTALL_REMOVES,
  confirmUninstall,
  declineUninstall,
  initialUninstallState,
  requestUninstall,
  stateOfReport,
  uninstallCancelledText,
  type UninstallReport
} from './uninstall';

const report = (outcome: UninstallReport['outcome'], detail = ''): UninstallReport => ({
  outcome,
  signed_out: true,
  sign_out_error: null,
  detail
});

describe('the uninstall confirmation', () => {
  it('names the command as the docs do', () => {
    expect(UNINSTALL_LABEL).toBe('Uninstall NodeSpace Sync...');
  });

  it('says what is removed and what stays', () => {
    const removes = UNINSTALL_REMOVES.join(' ');
    expect(removes).toContain('app');
    expect(removes).toContain('background service');
    expect(removes).toContain('saved sign-ins');
    const keeps = UNINSTALL_KEEPS.join(' ');
    expect(keeps).toContain('~/.nodespace');
    expect(keeps).toContain('local-only AI chats');
    expect(keeps).toContain('nodespace command-line tool');
    expect(UNINSTALL_DATABASE_NOTE).toContain('reinstall NodeSpace Sync or export');
  });
});

describe('the uninstall flow', () => {
  it('the command only opens the confirmation and runs nothing', () => {
    expect(requestUninstall(initialUninstallState)).toEqual({ kind: 'confirming' });
  });

  it('declining the confirmation returns to idle and runs nothing', async () => {
    const run = vi.fn();
    const state = declineUninstall(requestUninstall(initialUninstallState));
    expect(state).toEqual({ kind: 'idle' });
    expect(await confirmUninstall(state, run)).toEqual({ kind: 'idle' });
    expect(run).not.toHaveBeenCalled();
  });

  it('confirming runs the uninstall exactly once', async () => {
    const run = vi.fn(async () => report('removed'));
    const onRunning = vi.fn();
    const next = await confirmUninstall({ kind: 'confirming' }, run, onRunning);
    expect(run).toHaveBeenCalledTimes(1);
    expect(onRunning).toHaveBeenCalledTimes(1);
    expect(next).toEqual({ kind: 'removed' });
  });

  it('a second confirm while it is running does nothing', async () => {
    const run = vi.fn(async () => report('removed'));
    expect(await confirmUninstall({ kind: 'running' }, run)).toEqual({ kind: 'running' });
    expect(run).not.toHaveBeenCalled();
  });

  it('an unconfirmed state never runs it', async () => {
    const run = vi.fn(async () => report('removed'));
    expect(await confirmUninstall(initialUninstallState, run)).toEqual({ kind: 'idle' });
    expect(run).not.toHaveBeenCalled();
  });

  it('a declined password prompt is not a failure', () => {
    expect(stateOfReport(report('cancelled'))).toEqual({ kind: 'cancelled', signedOut: true, signOutError: null });
    expect(uninstallCancelledText({ signedOut: true, signOutError: null })).toContain('You were signed out');
  });

  it('a declined prompt after a failed sign-out does not claim the person was signed out', () => {
    const state = stateOfReport({ ...report('cancelled'), signed_out: false, sign_out_error: 'daemon timeout' });
    expect(state).toEqual({ kind: 'cancelled', signedOut: false, signOutError: 'daemon timeout' });
    if (state.kind !== 'cancelled') throw new Error('expected cancelled');
    const text = uninstallCancelledText(state);
    expect(text).not.toContain('You were signed out');
    expect(text).toContain('sign-in is unchanged');
    expect(text).toContain('daemon timeout');
  });

  it('a run that found nothing to remove is neither removed nor a failure', () => {
    expect(stateOfReport(report('nothing_to_remove', UNINSTALL_NOTHING_TEXT))).toEqual({ kind: 'nothing' });
    expect(UNINSTALL_NOTHING_TEXT).toContain('nothing was removed');
  });

  it('a failed run shows what the script said', () => {
    expect(stateOfReport(report('failed', 'not removed without administrator rights: the app'))).toEqual({
      kind: 'failed',
      message: 'not removed without administrator rights: the app'
    });
  });

  it('a plugin error is shown as a failure', async () => {
    const next = await confirmUninstall({ kind: 'confirming' }, async () => {
      throw 'the Sync daemon is not connected yet';
    });
    expect(next).toEqual({ kind: 'failed', message: 'the Sync daemon is not connected yet' });
  });
});
