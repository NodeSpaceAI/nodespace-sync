// The "Sync AI chats" setting (ADR-085 section 4): the texts and the flow, free of Svelte so
// they are tested alone. The setting lives in the person's own row in the workspace; the
// daemon reads and writes it. The flow turns it on only after the person saw how many chats
// will be uploaded and confirmed that number, and shows the daemon's own message when it
// refuses.

export const CHAT_SYNC_TITLE = 'Sync AI chats';
export const CHAT_SYNC_OFF_TEXT =
  'Off. Your AI chats stay on this Mac and are never sent to the workspace.';
export const CHAT_SYNC_UNREAD_TEXT =
  'Your setting could not be read from the workspace yet. Your AI chats stay on this Mac until it can be.';
export const CHAT_SYNC_TURN_ON = 'Turn on';
export const CHAT_SYNC_TURN_OFF = 'Turn off';
export const CHAT_SYNC_CONFIRM = 'Upload and turn on';
export const CHAT_SYNC_CANCEL = 'Cancel';
export const CHAT_SYNC_RETRY = 'Try again';
export const CHAT_SYNC_NOT_READY_TEXT =
  'Your private collection is not ready in the workspace yet, so this cannot be turned on. Nothing was sent; try again in a minute.';
export const CHAT_SYNC_OFF_NOTE =
  'Turning this off stops every AI chat upload from all of your devices. Chats already in the workspace stay there; nothing is deleted.';

/** What the section remembers of the last status report to decide whether to read the setting again. */
export type ChatSyncWatch = { identity: string; ready: boolean };

export const initialChatSyncWatch: ChatSyncWatch = { identity: '', ready: false };

const SIGNED_OUT_STATES = ['AUTH_REQUIRED', 'AUTHENTICATING', 'DISCONNECTED'];
const READABLE_STATES = ['SYNCING', 'CONNECTED'];
/** The workspace has stopped for this person (removed, or suspended): there is nothing to set. */
const STOPPED_STATES = ['EVICTED', 'SUBSCRIPTION_EXPIRED'];

/**
 * Whether a status report calls for reading the setting again. The setting is readable only
 * while the session syncs, so a read is due when the person or the signed-in-ness changes, and
 * when the status moves into SYNCING or CONNECTED from any other state, even for the same
 * person: the first-sync confirmation of a new workspace ends that way, and the daemon may
 * report the states in between as one change. Leaving the readable states alone asks for no
 * read, and a flap between SYNCING and CONNECTED asks for none. When the workspace has stopped
 * for the person (removed or suspended) the section is to be hidden at once, whatever it last
 * read, and nothing is read: the setting belongs to a workspace they are not in.
 */
export function nextChatSyncWatch(
  watch: ChatSyncWatch,
  status: { state_name: string; user_email: string }
): { read: boolean; hide: boolean; watch: ChatSyncWatch } {
  const signedIn = !SIGNED_OUT_STATES.includes(status.state_name);
  const identity = `${signedIn}|${status.user_email}`;
  const ready = READABLE_STATES.includes(status.state_name);
  const hide = STOPPED_STATES.includes(status.state_name);
  const read = !hide && (identity !== watch.identity || (ready && !watch.ready));
  return { read, hide, watch: { identity, ready } };
}

export type ChatSyncValue = 'unread' | 'off' | 'on';

/** The plugin's `get_chat_sync` / `set_chat_sync` reply (`ChatSync` in app/plugin/src/chat_sync.rs). */
export type ChatSyncInfo = {
  value: ChatSyncValue;
  upload_count: number;
  private_collection_ready: boolean;
  workspace_name: string;
};

/**
 * Reads a plugin reply. Anything that is not the documented shape is `null` (the section then
 * shows nothing), and an unknown value is never read as `on`.
 */
export function parseChatSync(reply: unknown): ChatSyncInfo | null {
  if (typeof reply !== 'object' || reply === null) return null;
  const r = reply as Record<string, unknown>;
  if (r.value !== 'unread' && r.value !== 'off' && r.value !== 'on') return null;
  if (typeof r.upload_count !== 'number' || !Number.isFinite(r.upload_count) || r.upload_count < 0) return null;
  return {
    value: r.value,
    upload_count: r.upload_count,
    private_collection_ready: r.private_collection_ready === true,
    workspace_name: typeof r.workspace_name === 'string' ? r.workspace_name : ''
  };
}

export type ChatSyncState =
  | { kind: 'hidden' }
  | { kind: 'ready'; info: ChatSyncInfo }
  | { kind: 'confirming'; info: ChatSyncInfo }
  | { kind: 'saving'; info: ChatSyncInfo }
  | { kind: 'failed'; info: ChatSyncInfo; message: string };

export const initialChatSyncState: ChatSyncState = { kind: 'hidden' };

/** What a finished read shows: the section, or nothing when there is no usable reply. */
export function onChatSyncRead(state: ChatSyncState, info: ChatSyncInfo | null): ChatSyncState {
  if (state.kind === 'saving' || state.kind === 'confirming') return state;
  // A refusal stays on screen even when the read that follows it fails.
  if (!info) return state.kind === 'failed' ? state : { kind: 'hidden' };
  // A refusal stays on screen while the fresh numbers replace the old ones.
  return state.kind === 'failed' ? { kind: 'failed', info, message: state.message } : { kind: 'ready', info };
}

export function chatCountText(count: number): string {
  return count === 1 ? '1 chat' : `${count} chats`;
}

/** The sentence under the setting, from its value. */
export function describeChatSync(info: ChatSyncInfo): string {
  if (info.value === 'off') return CHAT_SYNC_OFF_TEXT;
  if (info.value === 'unread') return CHAT_SYNC_UNREAD_TEXT;
  const where = info.workspace_name ? ` in ${info.workspace_name}` : ' in the workspace';
  return `On. Your AI chats are saved to your private collection${where}, where only you can read them, and follow you to your other devices.`;
}

/** What the confirmation says before the first upload. */
export function uploadConfirmation(info: ChatSyncInfo): string {
  const where = info.workspace_name ? info.workspace_name : 'the workspace';
  if (info.upload_count === 0) {
    return `No AI chats on this Mac will be uploaded now. New chats you make from now on will be saved to your private collection in ${where}, where only you can read them.`;
  }
  return `${chatCountText(info.upload_count)} on this Mac will be uploaded to your private collection in ${where}, where only you can read them, and new chats will follow.`;
}

/**
 * Turning on only opens the confirmation; nothing is sent. Only an off, readable setting can be
 * turned on, and only while the private collection that would hold the chats is ready: without it
 * the daemon would refuse after the person had confirmed, so the confirmation is not offered.
 */
export function requestTurnOn(state: ChatSyncState): ChatSyncState {
  if ((state.kind === 'ready' || state.kind === 'failed') && state.info.value === 'off') {
    if (!state.info.private_collection_ready) {
      return { kind: 'failed', info: state.info, message: CHAT_SYNC_NOT_READY_TEXT };
    }
    return { kind: 'confirming', info: state.info };
  }
  return state;
}

/** Declining the confirmation changes nothing. */
export function cancelTurnOn(state: ChatSyncState): ChatSyncState {
  return state.kind === 'confirming' ? { kind: 'ready', info: state.info } : state;
}

function messageOf(error: unknown): string {
  return typeof error === 'string' ? error : error instanceof Error ? error.message : String(error);
}

/**
 * Turns the setting on after the confirmation, passing the number the person was shown. `set`
 * is the plugin call and is called only from the `confirming` state, so a stray call does
 * nothing. A refusal keeps the setting as it was and carries the daemon's message.
 */
export async function confirmTurnOn(
  state: ChatSyncState,
  set: (enabled: boolean, confirmedUploadCount: number) => Promise<unknown>,
  onSaving: () => void = () => {}
): Promise<ChatSyncState> {
  if (state.kind !== 'confirming') return state;
  onSaving();
  try {
    const next = parseChatSync(await set(true, state.info.upload_count));
    return next && next.value === 'on' ? { kind: 'ready', info: next } : { kind: 'failed', info: state.info, message: 'The setting did not change.' };
  } catch (error) {
    return { kind: 'failed', info: state.info, message: messageOf(error) };
  }
}

/** Turns the setting off. Only an `on` setting can be turned off; nothing else is sent. */
export async function turnOff(
  state: ChatSyncState,
  set: (enabled: boolean, confirmedUploadCount: number) => Promise<unknown>,
  onSaving: () => void = () => {}
): Promise<ChatSyncState> {
  if ((state.kind !== 'ready' && state.kind !== 'failed') || state.info.value !== 'on') return state;
  onSaving();
  try {
    const next = parseChatSync(await set(false, 0));
    return next && next.value === 'off' ? { kind: 'ready', info: next } : { kind: 'failed', info: state.info, message: 'The setting did not change.' };
  } catch (error) {
    return { kind: 'failed', info: state.info, message: messageOf(error) };
  }
}
