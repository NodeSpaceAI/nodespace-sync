// The wording and rules for changes saved on this device. The point of every sentence: a saved change
// is a request, so each one says what is still true until it is sent.
import { describe, expect, it } from 'vitest';
import {
  autoDismiss,
  clockTime,
  describeIntent,
  needsAttention,
  newlyApplied,
  offlineBanner,
  overlayFor,
  overlayNote,
  pendingAdds,
  refusalReason,
  unbindWarning,
  unsentCount,
  visibleIntents,
  type IntentEntry
} from './people-queue';

const intent = (over: Partial<IntentEntry>): IntentEntry => ({
  intent_id: 'i1',
  kind: 'add_person',
  target_address: 'ann@example.com',
  target_person_id: '',
  role: 'member',
  state: 'pending',
  attempts: 0,
  retries: 0,
  last_error_kind: '',
  result_outcome: '',
  result_http_status: 0,
  result_code: '',
  result_hint: '',
  result_message: '',
  created_at_ms: 1,
  finished_at_ms: 0,
  next_attempt_at_ms: 0,
  result_shown: false,
  ...over
});
const nameOf = () => 'this person';
const line = (over: Partial<IntentEntry>, now = 1000) => describeIntent(intent(over), nameOf, now);

describe('a saved change says what is still true', () => {
  it('an add leaves the person outside, a removal leaves them with access, a role change keeps the old role, a leave keeps you a member', () => {
    expect(line({}).detail).toContain('ann@example.com is not in the workspace yet.');
    expect(line({ kind: 'remove_person' }).detail).toContain('ann@example.com still has access until this is sent.');
    expect(line({ kind: 'remove_from_tenant', target_address: '', target_person_id: 'p' }).detail).toContain('this person still has access until this is sent.');
    expect(line({ kind: 'set_tenant_role', role: 'tenant_admin' }).detail).toContain('keeps the current role until this is sent.');
    expect(line({ kind: 'leave_tenant' }).detail).toContain('You are still a member until this is sent.');
  });

  it('titles name the request', () => {
    expect(line({ role: 'tenant_admin' }).title).toBe('Add ann@example.com as an admin');
    expect(line({ kind: 'remove_person' }).title).toBe('Remove ann@example.com');
    expect(line({ kind: 'set_tenant_role', role: 'member' }).title).toBe('Make ann@example.com a member');
    expect(line({ kind: 'leave_tenant' }).title).toBe('Leave the workspace');
  });

  it('a waiting change can be cancelled, and says why it waits', () => {
    const l = line({ last_error_kind: 'auth_expired' });
    expect(l).toMatchObject({ tone: 'waiting', canCancel: true, canConfirm: false, canDiscard: false, canDismiss: false });
    expect(l.detail).toContain('Waiting to be sent.');
    expect(l.detail).toContain('Sign in again to send it.');
    expect(line({ last_error_kind: 'transient' }).detail).toContain('could not be reached. It will try again.');
    const later = line({ last_error_kind: 'transient', next_attempt_at_ms: 5000 }, 1000).detail;
    expect(later).toContain(`The next try is at ${clockTime(5000)}.`);
    expect(line({ last_error_kind: 'unclassified' }).detail).toContain('not understood');
  });

  it('a change being sent cannot be cancelled and says it can be undone afterwards', () => {
    const l = line({ state: 'sending' });
    expect(l).toMatchObject({ tone: 'sending', canCancel: false, canConfirm: false, canDiscard: false, canDismiss: false });
    expect(l.detail).toContain('cannot be cancelled now');
    expect(l.detail).toContain('undo it afterwards');
  });

  it('a held change asks, by reason, and offers send anyway and discard but not cancel', () => {
    const held = (kind: string, extra: Partial<IntentEntry> = {}) => line({ state: 'needs_confirmation', last_error_kind: kind, ...extra });
    expect(held('too_old').detail).toContain('waited more than 7 days');
    expect(held('target_changed').detail).toContain('ann@example.com has changed since you asked. Send anyway, or discard?');
    expect(held('earlier_on_same_person').detail).toContain('earlier change to the same person did not go through');
    expect(held('attempts_exhausted').detail).toContain('after many tries');
    expect(held('something_new').detail).toContain('needs your confirmation');
    expect(held('too_old')).toMatchObject({ tone: 'held', canConfirm: true, canDiscard: true, canCancel: false });
    // The pending-access sentence stays on a held removal.
    expect(held('too_old', { kind: 'remove_person' }).detail).toContain('still has access until this is sent.');
  });

  it('a refusal is worded by class, never silently dropped, and says nothing changed', () => {
    const refused = (over: Partial<IntentEntry>) => line({ state: 'refused', ...over });
    expect(refused({ result_hint: 'access_refused' }).detail).toBe('Not sent: you no longer have permission to do this. ann@example.com was not added.');
    expect(refused({ result_code: '42501' }).detail).toContain('no longer have permission');
    expect(refused({ result_http_status: 403 }).detail).toContain('no longer have permission');
    expect(refused({ result_http_status: 401 }).detail).toContain('signed out');
    expect(refused({ result_code: '23505' }).detail).toContain('ann@example.com is already in the workspace.');
    expect(refused({ result_code: 'P0002', kind: 'set_tenant_role' }).detail).toContain('has not signed in yet');
    expect(refused({ kind: 'remove_person', result_code: '42501' }).detail).toContain('ann@example.com still has access.');
    expect(refused({ kind: 'set_tenant_role', result_code: '42501' }).detail).toContain("role was not changed.");
    expect(refused({ result_message: 'a custom text' }).detail).toContain('Not sent: a custom text');
    expect(refused({}).detail).toContain('the cloud refused this change.');
    const l = refused({ result_code: '42501', result_message: 'permission denied' });
    expect(l.cloudText).toBe('permission denied');
    expect(l).toMatchObject({ tone: 'refused', canDismiss: true, canCancel: false });
    // The hint beats the message text: the wording does not depend on matching the message.
    expect(refusalReason(intent({ result_hint: 'access_refused', result_message: 'whatever' }), 'x')).toContain('permission');
    expect(refused({ result_shown: true }).canDismiss).toBe(false);
  });

  it('applied outcomes read as done, already done, or the new role', () => {
    const done = (over: Partial<IntentEntry>) => line({ state: 'applied', ...over });
    expect(done({ result_outcome: 'added' }).detail).toContain('Added ann@example.com.');
    expect(done({ result_outcome: 'reactivated' }).detail).toContain('was added again');
    expect(done({ kind: 'remove_person', result_outcome: 'removed' }).detail).toBe('Removed ann@example.com.');
    expect(done({ kind: 'remove_person', result_outcome: 'already_removed' }).detail).toContain('Already done');
    expect(done({ result_outcome: 'already_in_effect' }).detail).toContain('Already done');
    expect(done({ kind: 'set_tenant_role', role: 'tenant_admin' }).detail).toBe('ann@example.com is now an admin.');
    expect(done({ kind: 'leave_tenant' }).detail).toContain('left the workspace');
    expect(done({ result_outcome: 'added' })).toMatchObject({ tone: 'done', canDismiss: true });
  });

  it('cancelled and expired changes say nothing was sent; an unknown state is never shown as done', () => {
    expect(line({ state: 'cancelled' }).detail).toBe('Cancelled. Nothing was sent.');
    expect(line({ state: 'expired' }).detail).toBe('Expired. Nothing was sent.');
    const unknown = line({ state: 'mystery' });
    expect(unknown.tone).toBe('held');
    expect(unknown.detail).toContain('Nothing is assumed to have happened');
    expect(unknown).toMatchObject({ canCancel: false, canConfirm: false, canDismiss: false });
  });

  it('a change with only a person id is named by the caller, and a blank address falls back to it', () => {
    const l = describeIntent(intent({ target_address: '', target_person_id: 'p-1', kind: 'remove_person_by_id' }), () => 'bob@example.com', 0);
    expect(l.title).toBe('Remove bob@example.com');
  });
});

describe('what the section shows and counts', () => {
  const list = [
    intent({ intent_id: 'a', state: 'pending', created_at_ms: 3 }),
    intent({ intent_id: 'b', state: 'needs_confirmation', created_at_ms: 1 }),
    intent({ intent_id: 'c', state: 'applied', created_at_ms: 2 }),
    intent({ intent_id: 'd', state: 'applied', result_shown: true }),
    intent({ intent_id: 'e', state: 'refused' }),
    intent({ intent_id: 'f', state: 'sending' })
  ];
  it('counts open changes for the unbind warning', () => {
    expect(unsentCount(list)).toBe(3);
    expect(unsentCount([])).toBe(0);
  });
  it('shows open changes and finished ones not yet seen, oldest first', () => {
    expect(visibleIntents(list).map((i) => i.intent_id)).toEqual(['b', 'e', 'f', 'c', 'a']);
    expect(visibleIntents(list).some((i) => i.intent_id === 'd')).toBe(false);
  });
  it('counts what needs the person: held changes and unseen refusals', () => {
    expect(needsAttention(list)).toBe(2);
    expect(needsAttention([intent({ state: 'refused', result_shown: true })])).toBe(0);
  });
  it('overlays an open removal or role change on its row, by address or person id, and never a finished one', () => {
    const row = { email: 'ann@example.com', personId: 'p-1' };
    expect(overlayFor(row, [intent({ kind: 'remove_person' })]).removal?.intent_id).toBe('i1');
    expect(overlayFor(row, [intent({ kind: 'remove_person_by_id', target_address: '', target_person_id: 'p-1' })]).removal).not.toBeNull();
    expect(overlayFor(row, [intent({ kind: 'set_tenant_role', target_address: '', target_person_id: 'p-1' })]).role).not.toBeNull();
    expect(overlayFor(row, [intent({ kind: 'remove_person', target_address: 'ANN@example.com ' })]).removal).not.toBeNull();
    expect(overlayFor(row, [intent({ kind: 'remove_person', state: 'applied' })])).toEqual({ removal: null, role: null });
    expect(overlayFor(row, [intent({ kind: 'remove_person', target_address: 'other@example.com' })])).toEqual({ removal: null, role: null });
    expect(overlayFor({ email: '', personId: null }, [intent({ kind: 'remove_person', target_address: '' })])).toEqual({ removal: null, role: null });
  });
  it('words an open removal as still having access, and a role change as not yet changed', () => {
    expect(overlayNote({ removal: intent({}), role: null })).toContain('still has access');
    expect(overlayNote({ removal: null, role: intent({}) })).toContain('the role shown is the current one');
    expect(overlayNote({ removal: null, role: null })).toBeNull();
  });
  it('lists an open add as a row unless the address is already active', () => {
    const rows = [{ email: 'here@example.com', status: 'active' }, { email: 'gone@example.com', status: 'removed' }];
    const adds = [
      intent({ intent_id: 'x', target_address: 'new@example.com' }),
      intent({ intent_id: 'y', target_address: 'HERE@example.com' }),
      intent({ intent_id: 'z', target_address: 'gone@example.com' }),
      intent({ intent_id: 'w', target_address: 'late@example.com', state: 'refused' })
    ];
    expect(pendingAdds(rows, adds).map((i) => i.intent_id)).toEqual(['x', 'z']);
  });
  it('notices a change that went through since the last read', () => {
    const was = [intent({ intent_id: 'a', state: 'sending' })];
    expect(newlyApplied(was, [intent({ intent_id: 'a', state: 'applied' })])).toBe(true);
    expect(newlyApplied(was, [intent({ intent_id: 'a', state: 'refused' })])).toBe(false);
    expect(newlyApplied([], [intent({ intent_id: 'a', state: 'applied' })])).toBe(false);
  });
  it('marks only applied changes that were already on screen as seen; a refusal is never auto-dismissed', () => {
    const now = [intent({ intent_id: 'a', state: 'applied' }), intent({ intent_id: 'b', state: 'applied' }), intent({ intent_id: 'c', state: 'refused' }), intent({ intent_id: 'd', state: 'applied', result_shown: true })];
    expect(autoDismiss(now, new Set(['a', 'c', 'd']))).toEqual(['a']);
  });
});

describe('the unbind warning and the offline banner', () => {
  it('says nothing for none, and says they will never be sent', () => {
    expect(unbindWarning(0)).toBeNull();
    expect(unbindWarning(1)).toBe('1 change to the workspace has not been sent. Unbinding discards it: it will never be sent.');
    expect(unbindWarning(3)).toBe('3 changes to the workspace have not been sent. Unbinding discards them: they will never be sent.');
  });
  it('the banner gives the age and says a change is not in effect until sent', () => {
    const t = offlineBanner(1_700_000_000_000);
    expect(t).toContain(`as of ${clockTime(1_700_000_000_000)}`);
    expect(t).toContain('not in effect until then');
  });
});
