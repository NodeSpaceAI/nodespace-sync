// The "Sync AI chats" flow: what the person is told, that turning on needs the shown count to be
// confirmed, that nothing is sent before that, and that a refusal keeps the setting as it was.
import { describe, expect, it, vi } from 'vitest';
import {
  CHAT_SYNC_OFF_TEXT,
  CHAT_SYNC_UNREAD_TEXT,
  cancelTurnOn,
  chatCountText,
  confirmTurnOn,
  describeChatSync,
  initialChatSyncWatch,
  nextChatSyncWatch,
  initialChatSyncState,
  onChatSyncRead,
  parseChatSync,
  CHAT_SYNC_NOT_READY_TEXT,
  requestTurnOn,
  turnOff,
  uploadConfirmation,
  type ChatSyncInfo,
  type ChatSyncState
} from './chat-sync';

const info = (value: ChatSyncInfo['value'], upload_count = 2): ChatSyncInfo => ({
  value,
  upload_count,
  private_collection_ready: true,
  workspace_name: 'Acme'
});
const ready = (value: ChatSyncInfo['value'], count?: number): ChatSyncState => ({ kind: 'ready', info: info(value, count) });

describe('reading the plugin reply', () => {
  it('accepts the documented shape', () => {
    expect(parseChatSync({ value: 'on', upload_count: 3, private_collection_ready: true, workspace_name: 'Acme' })).toEqual(info('on', 3));
  });

  it('shows nothing for anything else, and never reads an unknown value as on', () => {
    for (const bad of [null, undefined, 'on', 1, {}, { value: 'ON', upload_count: 1 }, { value: 'enabled', upload_count: 1 }, { value: true, upload_count: 0 }, { value: 'on', upload_count: -1 }, { value: 'on' }, { state: 6, state_name: 'CONNECTED' }]) {
      expect(parseChatSync(bad)).toBeNull();
    }
  });
});

describe('the texts', () => {
  it('says that chats stay on this Mac while off or unread', () => {
    expect(describeChatSync(info('off'))).toBe(CHAT_SYNC_OFF_TEXT);
    expect(describeChatSync(info('unread'))).toBe(CHAT_SYNC_UNREAD_TEXT);
    expect(CHAT_SYNC_OFF_TEXT).toContain('stay on this Mac');
    expect(CHAT_SYNC_UNREAD_TEXT).toContain('stay on this Mac');
  });

  it('says that only the person reads their chats when on', () => {
    expect(describeChatSync(info('on'))).toContain('only you can read them');
    expect(describeChatSync(info('on'))).toContain('Acme');
  });

  it('shows the number of chats to upload, singular and plural', () => {
    expect(chatCountText(1)).toBe('1 chat');
    expect(chatCountText(0)).toBe('0 chats');
    expect(uploadConfirmation(info('off', 1))).toContain('1 chat on this Mac will be uploaded');
    expect(uploadConfirmation(info('off', 12))).toContain('12 chats on this Mac will be uploaded');
    expect(uploadConfirmation(info('off', 0))).toContain('No AI chats on this Mac will be uploaded now');
  });
});

describe('turning on', () => {
  it('the button only opens the confirmation and sends nothing', () => {
    const state = requestTurnOn(ready('off', 4));
    expect(state).toEqual({ kind: 'confirming', info: info('off', 4) });
  });

  it('is not offered while the private collection is not ready, and says why', () => {
    const notReady: ChatSyncState = { kind: 'ready', info: { ...info('off', 4), private_collection_ready: false } };
    const state = requestTurnOn(notReady);
    expect(state.kind).toBe('failed');
    expect(state.kind === 'failed' && state.message).toBe(CHAT_SYNC_NOT_READY_TEXT);
  });

  it('cannot be requested for an on or unread setting', () => {
    expect(requestTurnOn(ready('on'))).toEqual(ready('on'));
    expect(requestTurnOn(ready('unread'))).toEqual(ready('unread'));
    expect(requestTurnOn(initialChatSyncState)).toEqual(initialChatSyncState);
  });

  it('cancelling returns to the setting', () => {
    expect(cancelTurnOn(requestTurnOn(ready('off')))).toEqual(ready('off'));
    expect(cancelTurnOn(ready('on'))).toEqual(ready('on'));
  });

  it('confirming sends the number the person was shown, once', async () => {
    const set = vi.fn().mockResolvedValue({ ...info('on', 4) });
    const onSaving = vi.fn();
    const next = await confirmTurnOn(requestTurnOn(ready('off', 4)), set, onSaving);
    expect(set).toHaveBeenCalledTimes(1);
    expect(set).toHaveBeenCalledWith(true, 4);
    expect(onSaving).toHaveBeenCalledTimes(1);
    expect(next).toEqual(ready('on', 4));
  });

  it('sends nothing unless the confirmation is open', async () => {
    const set = vi.fn();
    for (const state of [ready('off'), ready('on'), initialChatSyncState, { kind: 'saving', info: info('off') } as ChatSyncState]) {
      expect(await confirmTurnOn(state, set)).toBe(state);
    }
    expect(set).not.toHaveBeenCalled();
  });

  it('a refusal keeps the setting off and shows the daemon\'s message', async () => {
    const set = vi.fn().mockRejectedValue('confirm the upload of 5 chats before turning on Sync AI chats');
    const next = await confirmTurnOn(requestTurnOn(ready('off', 4)), set);
    expect(next).toEqual({
      kind: 'failed',
      info: info('off', 4),
      message: 'confirm the upload of 5 chats before turning on Sync AI chats'
    });
  });

  it('an answer that is not on is not shown as on', async () => {
    const set = vi.fn().mockResolvedValue({ ...info('off') });
    const next = await confirmTurnOn(requestTurnOn(ready('off')), set);
    expect(next.kind).toBe('failed');
  });
});

describe('turning off', () => {
  it('sends off once and shows the answer', async () => {
    const set = vi.fn().mockResolvedValue(info('off', 0));
    const next = await turnOff(ready('on'), set);
    expect(set).toHaveBeenCalledWith(false, 0);
    expect(next).toEqual(ready('off', 0));
  });

  it('sends nothing for a setting that is not on', async () => {
    const set = vi.fn();
    for (const state of [ready('off'), ready('unread'), initialChatSyncState]) expect(await turnOff(state, set)).toBe(state);
    expect(set).not.toHaveBeenCalled();
  });

  it('a refusal keeps the setting on', async () => {
    const set = vi.fn().mockRejectedValue(new Error('the cloud refused the preference'));
    const next = await turnOff(ready('on'), set);
    expect(next).toEqual({ kind: 'failed', info: info('on'), message: 'the cloud refused the preference' });
  });
});

describe('reading again', () => {
  it('replaces the numbers and keeps a refusal on screen', () => {
    const failed: ChatSyncState = { kind: 'failed', info: info('off', 4), message: 'no' };
    expect(onChatSyncRead(failed, info('off', 5))).toEqual({ kind: 'failed', info: info('off', 5), message: 'no' });
    expect(onChatSyncRead(ready('off'), info('on'))).toEqual(ready('on'));
  });

  it('does not disturb a confirmation or a save in progress', () => {
    const confirming: ChatSyncState = { kind: 'confirming', info: info('off') };
    expect(onChatSyncRead(confirming, info('on'))).toBe(confirming);
  });

  it('shows nothing when there is no reply, but keeps a refusal on screen', () => {
    expect(onChatSyncRead(ready('on'), null)).toEqual({ kind: 'hidden' });
    const failed: ChatSyncState = { kind: 'failed', info: info('off'), message: 'no' };
    expect(onChatSyncRead(failed, null)).toBe(failed);
  });
});

describe('when a status report calls for a new read', () => {
  const at = (state_name: string, user_email = 'a@acme.test') => ({ state_name, user_email });

  it('reads when the person arrives, and again when the same person moves from pending to syncing', () => {
    let w = initialChatSyncWatch;
    const steps = [
      ['AWAITING_FIRST_SYNC_CONFIRMATION', true],
      ['SYNCING', true],
      ['CONNECTED', false],
      ['SYNCING', false]
    ] as const;
    for (const [name, read] of steps) {
      const n = nextChatSyncWatch(w, at(name));
      expect([name, n.read]).toEqual([name, read]);
      w = n.watch;
    }
  });

  it('reads on entering a readable state from a problem state, not on leaving it', () => {
    let w = nextChatSyncWatch(initialChatSyncWatch, at('CONNECTED')).watch;
    const away = nextChatSyncWatch(w, at('ERROR'));
    expect(away.read).toBe(false);
    expect(nextChatSyncWatch(away.watch, at('CONNECTED')).read).toBe(true);
  });

  it('hides, and reads nothing, when the workspace has stopped for the person', () => {
    const w = nextChatSyncWatch(initialChatSyncWatch, at('CONNECTED')).watch;
    for (const name of ['EVICTED', 'SUBSCRIPTION_EXPIRED']) {
      const n = nextChatSyncWatch(w, at(name));
      expect([name, n.hide, n.read]).toEqual([name, true, false]);
      // the same person coming back reads again
      expect(nextChatSyncWatch(n.watch, at('CONNECTED')).read).toBe(true);
    }
    expect(nextChatSyncWatch(w, at('ERROR')).hide).toBe(false);
    // a first report that already says so (the page opened after the removal) reads nothing either
    expect(nextChatSyncWatch(initialChatSyncWatch, at('EVICTED'))).toMatchObject({ hide: true, read: false });
  });

  it('reads when the person or the signed-in-ness changes', () => {
    const w = nextChatSyncWatch(initialChatSyncWatch, at('CONNECTED')).watch;
    expect(nextChatSyncWatch(w, at('CONNECTED', 'b@acme.test')).read).toBe(true);
    expect(nextChatSyncWatch(w, at('AUTH_REQUIRED', '')).read).toBe(true);
  });
});
