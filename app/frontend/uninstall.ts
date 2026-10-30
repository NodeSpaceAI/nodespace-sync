// "Uninstall NodeSpace Sync..." (ADR-084 section 6.1): the confirmation texts and the flow, free
// of Svelte so they are tested alone. The flow calls the plugin's `uninstall_sync` only after
// the person confirmed; the plugin signs out through the daemon and runs the bundled script
// with administrator rights (the system password prompt).

export const UNINSTALL_LABEL = 'Uninstall NodeSpace Sync...';
export const UNINSTALL_CONFIRM_TITLE = 'Uninstall NodeSpace Sync?';

/** What is removed, one item per line of the confirmation. */
export const UNINSTALL_REMOVES = [
  'The NodeSpace Sync app, its background service and its daemon, for every user on this Mac.',
  'Your saved sign-ins for every workspace, from your account. You are signed out first.'
];
/** What is kept, one item per line of the confirmation. */
export const UNINSTALL_KEEPS = [
  'Your databases, models and local-only AI chats under ~/.nodespace (only the daemon\'s own runtime files there are removed).',
  'The nodespace command-line tool.'
];
export const UNINSTALL_DATABASE_NOTE =
  'Databases that were connected to NodeSpace Sync cannot be opened by the free NodeSpace until you reinstall NodeSpace Sync or export their content from it.';
export const UNINSTALL_PASSWORD_NOTE =
  'macOS asks for your administrator password. NodeSpace quits when the removal is done.';
export const UNINSTALL_CONFIRM_BUTTON = 'Uninstall';
export const UNINSTALL_CANCEL_BUTTON = 'Cancel';

export const UNINSTALL_DONE_TEXT =
  'NodeSpace Sync was removed. To go back to the free NodeSpace, download it from github.com/NodeSpaceAI/nodespace-core/releases/latest. NodeSpace is quitting.';
export const UNINSTALL_CANCELLED_TEXT =
  'The administrator password was not entered, so nothing was removed. You were signed out; sign in again from this page.';
export const UNINSTALL_CANCELLED_NOT_SIGNED_OUT_TEXT =
  'The administrator password was not entered, so nothing was removed. Signing out did not complete, so your sign-in is unchanged.';

/** The text for a cancelled run: "signed out" is said only when the sign-out actually happened. */
export function uninstallCancelledText(state: { signedOut: boolean; signOutError: string | null }): string {
  if (state.signedOut) return UNINSTALL_CANCELLED_TEXT;
  return state.signOutError
    ? `${UNINSTALL_CANCELLED_NOT_SIGNED_OUT_TEXT} Sign-out error: ${state.signOutError}`
    : UNINSTALL_CANCELLED_NOT_SIGNED_OUT_TEXT;
}

export const UNINSTALL_NOTHING_TEXT =
  'There is no NodeSpace Sync on this Mac, so nothing was removed.';

/** The plugin's `uninstall_sync` reply (`UninstallReport` in app/plugin/src/uninstall.rs). */
export type UninstallReport = {
  outcome: 'removed' | 'cancelled' | 'nothing_to_remove' | 'failed';
  signed_out: boolean;
  sign_out_error: string | null;
  detail: string;
};

export type UninstallState =
  | { kind: 'idle' }
  | { kind: 'confirming' }
  | { kind: 'running' }
  | { kind: 'removed' }
  | { kind: 'cancelled'; signedOut: boolean; signOutError: string | null }
  | { kind: 'nothing' }
  | { kind: 'failed'; message: string };

export const initialUninstallState: UninstallState = { kind: 'idle' };

/** The command opens the confirmation; nothing runs yet. */
export function requestUninstall(state: UninstallState): UninstallState {
  return state.kind === 'running' ? state : { kind: 'confirming' };
}

/** Declining the confirmation changes nothing. */
export function declineUninstall(state: UninstallState): UninstallState {
  return state.kind === 'running' ? state : { kind: 'idle' };
}

/** How a finished run reads. */
export function stateOfReport(report: UninstallReport): UninstallState {
  if (report.outcome === 'removed') return { kind: 'removed' };
  if (report.outcome === 'cancelled') {
    return { kind: 'cancelled', signedOut: report.signed_out, signOutError: report.sign_out_error };
  }
  if (report.outcome === 'nothing_to_remove') return { kind: 'nothing' };
  return {
    kind: 'failed',
    message: report.detail || 'The uninstall did not complete. It may be partly done.'
  };
}

/**
 * Runs the uninstall after the confirmation. `run` is the plugin call; it is the only thing
 * that removes anything, and it is called only from the `confirming` state, so a stray call
 * (a second click, an unconfirmed state) does nothing. Returns the state to show.
 */
export async function confirmUninstall(
  state: UninstallState,
  run: () => Promise<UninstallReport>,
  onRunning: () => void = () => {}
): Promise<UninstallState> {
  if (state.kind !== 'confirming') return state;
  onRunning();
  try {
    return stateOfReport(await run());
  } catch (error) {
    return { kind: 'failed', message: typeof error === 'string' ? error : error instanceof Error ? error.message : String(error) };
  }
}
