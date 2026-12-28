// The workspace-state logic: every status mapping, the first-sync flow and the conflict burst.
import { describe, expect, it } from 'vitest';
import type { SyncStatus } from './account';
import {
  BURST_GAP_MS,
  CONFLICT_TEXT,
  CONFLICT_TEXT_MANY,
  DELETED_TEXT,
  PUSHED_LOST_TEXT,
  PUSHED_LOST_TEXT_MANY,
  REFUSED_TEXT,
  UNSYNCED_TEXT,
  UNSYNCED_TEXT_MANY,
  REFUSED_TEXT_MANY,
  REMOVED_MESSAGE,
  SUSPENDED_MESSAGE,
  TOAST_VISIBLE_MS,
  dismissToast,
  expireToast,
  firstSyncDescription,
  firstSyncDialogOpen,
  firstSyncOnConfirmEnded,
  firstSyncOnConfirmStarted,
  firstSyncOnDismiss,
  firstSyncOnReview,
  firstSyncOnStatus,
  firstSyncCanConfirm,
  firstSyncDetailsToSend,
  firstSyncOnDetails,
  firstSyncPromptOf,
  ownerDetailsError,
  bindChoiceDescription,
  bindChoiceDialogOpen,
  bindChoiceKeptNote,
  bindChoiceOnConfirmEnded,
  bindChoiceOnConfirmStarted,
  bindChoiceOnDismiss,
  bindChoiceOnReview,
  bindChoiceOnStatus,
  bindChoicePromptOf,
  bindChoiceTitle,
  initialBindChoice,
  initialFirstSync,
  initialToaster,
  nodeCountText,
  noticeOf,
  onConflictEvent,
  toastLines,
  type ConflictEvent
} from './workspace-state';

const status = (state_name: string, extra: Partial<SyncStatus> = {}): SyncStatus => ({ state: 0, state_name, detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: 'me@example.com', ...extra });
const awaiting = (name = 'Acme', count = 42) => status('AWAITING_FIRST_SYNC_CONFIRMATION', { first_sync: { workspace_name: name, node_count: count } });

describe('the first-sync prompt of a status', () => {
  it('is the workspace name and the node count the daemon reported', () => {
    expect(firstSyncPromptOf(awaiting('Acme Inc', 1234))).toEqual({ workspaceName: 'Acme Inc', nodeCount: 1234, ownerDetails: null });
  });

  it('never invents a number: a daemon that sent no count leaves it out', () => {
    expect(firstSyncPromptOf(status('AWAITING_FIRST_SYNC_CONFIRMATION'))).toEqual({ workspaceName: '', nodeCount: null, ownerDetails: null });
    expect(firstSyncDescription({ workspaceName: 'Acme', nodeCount: null, ownerDetails: null })).not.toMatch(/\d/);
  });

  it('is null for every other state', () => {
    for (const name of ['AUTH_REQUIRED', 'CONNECTED', 'SYNCING', 'ERROR', 'EVICTED', 'SUBSCRIPTION_EXPIRED', 'DISCONNECTED']) {
      expect(firstSyncPromptOf(status(name, { first_sync: { workspace_name: 'x', node_count: 1 } }))).toBeNull();
    }
    expect(firstSyncPromptOf(null)).toBeNull();
  });

  describe('the owner details', () => {
    const owner = { first_name: 'Ada', last_name: 'Example', email: 'ada@example.com' };
    const ownerStatus = (details = owner) => status('AWAITING_FIRST_SYNC_CONFIRMATION', { first_sync: { workspace_name: 'Acme', node_count: 1, owner_details: details } });

    it('are in the prompt only when the daemon asked for them', () => {
      expect(firstSyncPromptOf(ownerStatus())?.ownerDetails).toEqual(owner);
      expect(firstSyncPromptOf(awaiting())?.ownerDetails).toBeNull();
    });

    it('need all three, and an email that looks like an address', () => {
      expect(ownerDetailsError(owner)).toBeNull();
      expect(ownerDetailsError({ ...owner, first_name: ' ' })).toBe('Enter your first name to continue.');
      expect(ownerDetailsError({ ...owner, last_name: '' })).toBe('Enter your last name to continue.');
      expect(ownerDetailsError({ ...owner, email: '' })).toBe('Enter your email to continue.');
      expect(ownerDetailsError({ ...owner, email: 'ada' })).toBe('Enter a valid email address.');
    });

    it('confirm is blocked until complete, and nothing is sent when none were asked for', () => {
      const asked = firstSyncOnStatus(initialFirstSync, ownerStatus({ ...owner, last_name: '' }));
      expect(firstSyncCanConfirm(asked)).toBe(false);
      const filled = firstSyncOnDetails(asked, { last_name: ' Example ' });
      expect(firstSyncCanConfirm(filled)).toBe(true);
      expect(firstSyncDetailsToSend(filled)).toEqual(owner);
      const plain = firstSyncOnStatus(initialFirstSync, awaiting());
      expect(firstSyncCanConfirm(plain)).toBe(true);
      expect(firstSyncDetailsToSend(plain)).toBeUndefined();
    });

    it('typed values survive a repeated status but a new wait starts from the prefill', () => {
      const typed = firstSyncOnDetails(firstSyncOnStatus(initialFirstSync, ownerStatus({ ...owner, first_name: '' })), { first_name: 'Grace' });
      expect(firstSyncOnStatus(typed, ownerStatus({ ...owner, first_name: '' })).details.first_name).toBe('Grace');
      expect(firstSyncOnStatus(firstSyncOnStatus(typed, status('CONNECTED')), ownerStatus({ ...owner, first_name: '' })).details.first_name).toBe('');
    });
  });

  it('says the count with singular and plural and thousands separators', () => {
    expect(nodeCountText(0)).toBe('0 nodes');
    expect(nodeCountText(1)).toBe('1 node');
    expect(nodeCountText(2431)).toBe('2,431 nodes');
  });

  it('names the workspace and the count in the sentence, and says nothing is shared until confirmed', () => {
    const text = firstSyncDescription({ workspaceName: 'Acme', nodeCount: 7, ownerDetails: null });
    expect(text).toContain('"Acme"');
    expect(text).toContain('7 nodes of your own content');
    expect(text).toContain('None of your content is shared until you confirm.');
    expect(firstSyncDescription({ workspaceName: '', nodeCount: 7, ownerDetails: null })).toContain('this workspace');
  });
});

describe('the first-sync dialog state', () => {
  const pending = firstSyncOnStatus(initialFirstSync, awaiting());

  it('opens when the daemon awaits the confirmation and not otherwise', () => {
    expect(firstSyncDialogOpen(initialFirstSync)).toBe(false);
    expect(firstSyncDialogOpen(pending)).toBe(true);
    expect(firstSyncDialogOpen(firstSyncOnStatus(pending, status('CONNECTED')))).toBe(false);
  });

  it('Not now closes it for this wait and a further event of the same wait keeps it closed', () => {
    const closed = firstSyncOnDismiss(pending);
    expect(firstSyncDialogOpen(closed)).toBe(false);
    expect(firstSyncDialogOpen(firstSyncOnStatus(closed, awaiting('Acme', 50)))).toBe(false);
    expect(firstSyncOnStatus(closed, awaiting('Acme', 50)).prompt?.nodeCount).toBe(50);
  });

  it('Review brings it back', () => {
    expect(firstSyncDialogOpen(firstSyncOnReview(firstSyncOnDismiss(pending)))).toBe(true);
    expect(firstSyncOnReview(initialFirstSync)).toBe(initialFirstSync);
  });

  it('asks afresh once the wait has ended (the next bind)', () => {
    const closed = firstSyncOnDismiss(pending);
    const left = firstSyncOnStatus(closed, status('SYNCING'));
    expect(left).toEqual(initialFirstSync);
    expect(firstSyncDialogOpen(firstSyncOnStatus(left, awaiting()))).toBe(true);
  });

  it('cannot be dismissed while the confirmation is being sent', () => {
    const sending = firstSyncOnConfirmStarted(pending);
    expect(firstSyncOnDismiss(sending)).toBe(sending);
  });

  it('a confirmation that went through closes it until the wait ends', () => {
    const done = firstSyncOnConfirmEnded(firstSyncOnConfirmStarted(pending), null);
    expect(done.confirming).toBe(false);
    expect(firstSyncDialogOpen(done)).toBe(false);
    // The daemon may repeat the waiting status before it moves on; the dialog does not return.
    expect(firstSyncDialogOpen(firstSyncOnStatus(done, awaiting()))).toBe(false);
    expect(firstSyncOnReview(done)).toBe(done);
  });

  it('a confirmation that returns after the daemon left the wait changes nothing', () => {
    const sending = firstSyncOnConfirmStarted(pending);
    const left = firstSyncOnStatus(sending, status('SYNCING'));
    expect(firstSyncOnConfirmEnded(left, null)).toBe(left);
    expect(firstSyncOnConfirmEnded(left, 'late failure')).toBe(left);
    expect(firstSyncDialogOpen(firstSyncOnStatus(firstSyncOnConfirmEnded(left, null), awaiting()))).toBe(true);
  });

  it('a confirmation that failed stays open with the reason and can be tried again', () => {
    const failed = firstSyncOnConfirmEnded(firstSyncOnConfirmStarted(pending), 'ConfirmFirstSync failed: x');
    expect(firstSyncDialogOpen(failed)).toBe(true);
    expect(failed.error).toBe('ConfirmFirstSync failed: x');
    expect(firstSyncOnConfirmStarted(failed).error).toBeNull();
  });
});

describe('the removed and suspended notices', () => {
  it('removed uses the daemon text, or the docs text when it sent none', () => {
    expect(noticeOf(status('EVICTED', { reason_name: 'REMOVED', detail: 'custom removed text' }))).toMatchObject({ kind: 'removed', message: 'custom removed text' });
    expect(noticeOf(status('EVICTED', { reason_name: 'REMOVED' }))).toMatchObject({ kind: 'removed', message: 'You have been removed from this workspace.' });
    expect(REMOVED_MESSAGE).toBe('You have been removed from this workspace.');
  });

  it('suspended uses the daemon text, or the docs text when it sent none', () => {
    expect(noticeOf(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED', detail: SUSPENDED_MESSAGE }))).toMatchObject({ kind: 'suspended', message: 'Sync is suspended. Please contact your admin or owner.' });
    expect(noticeOf(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED' }))).toMatchObject({ kind: 'suspended', message: SUSPENDED_MESSAGE });
  });

  it('says the local database keeps working while suspended', () => {
    expect(noticeOf(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED' }))?.note).toContain('Your local database keeps working.');
    expect(noticeOf(status('SUBSCRIPTION_EXPIRED', { reason_name: 'SUSPENDED' }))?.note).toContain('resumes by itself');
  });

  it('clears when the status returns to active, and shows for no other state', () => {
    for (const name of ['CONNECTED', 'SYNCING', 'CONNECTING', 'AUTHENTICATING', 'AUTH_REQUIRED', 'ERROR', 'DISCONNECTED', 'AWAITING_FIRST_SYNC_CONFIRMATION', 'UNKNOWN']) {
      expect(noticeOf(status(name))).toBeNull();
    }
    expect(noticeOf(null)).toBeNull();
  });
});

describe('the conflict toast', () => {
  const event = (node: string, cause = 'OCC', at = '2026-10-08T09:00:00Z'): ConflictEvent => ({ node_id: node, cause, detected_at: at });

  it('the first conflict shows one toast with the docs wording', () => {
    const s = onConflictEvent(initialToaster, event('n1'), 1000);
    expect(s.visible).toBe(true);
    expect(toastLines(s)).toEqual([CONFLICT_TEXT]);
    expect(CONFLICT_TEXT).toBe('A conflict was detected. The later edit of this node was kept and the other was replaced.');
  });

  it('a burst is one toast that counts the distinct nodes', () => {
    let s = onConflictEvent(initialToaster, event('n1'), 1000);
    s = onConflictEvent(s, event('n2'), 2000);
    s = onConflictEvent(s, event('n3'), 3000);
    expect(s.visible).toBe(true);
    expect(toastLines(s)).toEqual([CONFLICT_TEXT_MANY(3)]);
  });

  it('the same node twice counts once, and a repeated event changes nothing', () => {
    let s = onConflictEvent(initialToaster, event('n1', 'OCC', 'a'), 1000);
    s = onConflictEvent(s, event('n1', 'OCC', 'b'), 2000);
    expect(toastLines(s)).toEqual([CONFLICT_TEXT]);
    const again = onConflictEvent(s, event('n1', 'OCC', 'b'), 3000);
    expect(again).toBe(s);
  });

  it('a gap longer than the burst gap starts a new toast', () => {
    let s = onConflictEvent(initialToaster, event('n1'), 1000);
    s = dismissToast(s);
    s = onConflictEvent(s, event('n2'), 1000 + BURST_GAP_MS + 1);
    expect(s.visible).toBe(true);
    expect(toastLines(s)).toEqual([CONFLICT_TEXT]);
  });

  it('a dismissed toast stays dismissed while its burst goes on', () => {
    let s = onConflictEvent(initialToaster, event('n1'), 1000);
    s = dismissToast(s);
    s = onConflictEvent(s, event('n2'), 1000 + BURST_GAP_MS);
    expect(s.visible).toBe(false);
    // The burst's later events extend it, so a stream of conflicts never reopens the toast.
    s = onConflictEvent(s, event('n3'), 1000 + 2 * BURST_GAP_MS);
    expect(s.visible).toBe(false);
  });

  it('hides itself after the burst has been quiet, and later events keep it up', () => {
    const s = onConflictEvent(initialToaster, event('n1'), 1000);
    expect(expireToast(s, 1000 + TOAST_VISIBLE_MS - 1)).toBe(s);
    expect(expireToast(s, 1000 + TOAST_VISIBLE_MS).visible).toBe(false);
    const more = onConflictEvent(s, event('n2'), 1000 + TOAST_VISIBLE_MS - 1);
    expect(expireToast(more, 1000 + TOAST_VISIBLE_MS).visible).toBe(true);
  });

  it('a toast that expired inside its burst comes back with the next event; a dismissed one does not', () => {
    let s = onConflictEvent(initialToaster, event('n1'), 1000);
    s = expireToast(s, 1000 + TOAST_VISIBLE_MS);
    expect(s.visible).toBe(false);
    s = onConflictEvent(s, event('n2'), 1000 + TOAST_VISIBLE_MS + 1);
    expect(s.visible).toBe(true);
    expect(toastLines(s)).toEqual([CONFLICT_TEXT_MANY(2)]);
  });

  it('an edit the database refused says so, apart from a version conflict', () => {
    const s = onConflictEvent(initialToaster, event('n1', 'RLS'), 1000);
    expect(toastLines(s)).toEqual([REFUSED_TEXT]);
    expect(REFUSED_TEXT).toContain("You don't have permission to edit this node.");
    const two = onConflictEvent(s, event('n2', 'RLS'), 1500);
    expect(toastLines(two)).toEqual([REFUSED_TEXT_MANY(2)]);
  });

  it('a delete that won says so', () => {
    expect(toastLines(onConflictEvent(initialToaster, event('n1', 'DELETE_WINS'), 1000))).toEqual([DELETED_TEXT]);
  });

  it('an edit another device deleted unseen has its own line, says where the edit is, and counts notes', () => {
    const one = onConflictEvent(initialToaster, event('n1', 'PUSHED_EDIT_LOST'), 1000);
    expect(toastLines(one)).toEqual([PUSHED_LOST_TEXT]);
    expect(PUSHED_LOST_TEXT).toBe('A note you edited was deleted on another device. Your edit is kept in Saved copies (Settings, Sync).');
    const two = onConflictEvent(one, event('n2', 'PUSHED_EDIT_LOST'), 1100);
    expect(toastLines(two)).toEqual([PUSHED_LOST_TEXT_MANY(2)]);
    expect(PUSHED_LOST_TEXT_MANY(2)).toBe('2 notes you edited were deleted on another device. Your edits are kept in Saved copies (Settings, Sync).');
    // Apart from a delete that won over a concurrent edit.
    expect(toastLines(onConflictEvent(one, event('n3', 'DELETE_WINS'), 1200))).toEqual([DELETED_TEXT, PUSHED_LOST_TEXT]);
  });

  it('notes saved at removal say how many and where they are, apart from every other conflict', () => {
    const one = onConflictEvent(initialToaster, event('n1', 'UNSYNCED_AT_REMOVAL'), 1000);
    expect(toastLines(one)).toEqual([UNSYNCED_TEXT]);
    const two = onConflictEvent(onConflictEvent(one, event('n2', 'UNSYNCED_AT_REMOVAL'), 1100), event('n2', 'UNSYNCED_AT_REMOVAL'), 1200);
    expect(toastLines(two)).toEqual([UNSYNCED_TEXT_MANY(2)]);
    expect(UNSYNCED_TEXT_MANY(3)).toBe('3 notes you wrote were not yet synced when you were removed from the workspace. They are saved on this device.');
    expect(toastLines(onConflictEvent(two, event('n3'), 1300))).toEqual([CONFLICT_TEXT, UNSYNCED_TEXT_MANY(2)]);
  });

  it('mixed causes give one line per kind in one toast', () => {
    let s = onConflictEvent(initialToaster, event('n1'), 1000);
    s = onConflictEvent(s, event('n2', 'RLS'), 1100);
    expect(toastLines(s)).toEqual([CONFLICT_TEXT, REFUSED_TEXT]);
  });

  it('a cause this app does not know is a version conflict', () => {
    expect(toastLines(onConflictEvent(initialToaster, event('n1', 'UNSPECIFIED'), 1000))).toEqual([CONFLICT_TEXT]);
  });

  it('shows nothing before any event', () => {
    expect(toastLines(initialToaster)).toEqual([]);
  });
});

describe('the bind choice (ADR-106)', () => {
  const choice = (owner: boolean, name = 'Acme', current = 'My notes') =>
    status('AWAITING_BIND_CHOICE', { bind_choice: { workspace_name: name, owner_first_bind: owner, current_database_name: current } });

  it('reads the prompt only from a status that awaits the choice', () => {
    expect(bindChoicePromptOf(choice(true))).toEqual({ workspaceName: 'Acme', ownerFirstBind: true, currentDatabaseName: 'My notes' });
    expect(bindChoicePromptOf(status('CONNECTED'))).toBeNull();
    expect(bindChoicePromptOf(null)).toBeNull();
  });

  it('names the workspace and says the current database is kept, for a member and for the owner', () => {
    const member = bindChoicePromptOf(choice(false))!;
    expect(bindChoiceDescription(member)).toContain('"Acme"');
    expect(bindChoiceKeptNote(member)).toMatch(/^The database "My notes" is kept as it is\./);
    expect(bindChoiceTitle(member)).toContain('new database');
    const owner = bindChoicePromptOf(choice(true))!;
    expect(bindChoiceKeptNote(owner)).toMatch(/^If you create a new database, the database "My notes" is kept as it is\./);
    expect(bindChoiceTitle(owner)).toContain('Which database');
    expect(bindChoiceKeptNote({ ...member, currentDatabaseName: '' })).toMatch(/^Your current database is kept/);
    // The wording says where the set-aside database stays listed and that nothing is deleted.
    expect(bindChoiceKeptNote(member)).toContain('stays in the Databases list, named after it with "(local copy)" (a number is added if that name is taken)');
    expect(bindChoiceKeptNote(member)).toContain('nothing in it is shared, merged or deleted');
    expect(bindChoiceKeptNote({ ...member, currentDatabaseName: '' })).toContain('Databases list');
  });

  it('opens on the wait, closes on dismiss, reopens on review and resets when the daemon moves on', () => {
    let s = bindChoiceOnStatus(initialBindChoice, choice(false));
    expect(bindChoiceDialogOpen(s)).toBe(true);
    s = bindChoiceOnDismiss(s);
    expect(bindChoiceDialogOpen(s)).toBe(false);
    s = bindChoiceOnReview(s);
    expect(bindChoiceDialogOpen(s)).toBe(true);
    s = bindChoiceOnConfirmStarted(s);
    expect(bindChoiceOnDismiss(s)).toBe(s);
    s = bindChoiceOnConfirmEnded(s, 'refused');
    expect(s.error).toBe('refused');
    expect(bindChoiceDialogOpen(s)).toBe(true);
    s = bindChoiceOnConfirmEnded(bindChoiceOnConfirmStarted(s), null);
    expect(bindChoiceDialogOpen(s)).toBe(false);
    expect(bindChoiceOnStatus(s, status('SYNCING'))).toEqual(initialBindChoice);
  });
});
