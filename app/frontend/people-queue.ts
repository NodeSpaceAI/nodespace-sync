// The changes saved on this device, as the People section shows them: free of Svelte and Tauri so
// the wording and the rules are tested alone.
//
// A saved change is a REQUEST, never a grant. Until the cloud accepts it nobody's access or role
// is different, and every sentence here says which of the two is still true: an add leaves the
// person outside the workspace, a removal leaves them inside with full access, a role change
// leaves the old role. The cloud decides when it is sent and whether it is allowed; this module
// only words what the daemon reports.

/** The states the daemon reports for a saved change. */
export type IntentState = 'pending' | 'sending' | 'needs_confirmation' | 'applied' | 'refused' | 'cancelled' | 'expired';

/** One entry of the plugin's `list_intents` (the daemon's `IntentInfo`). */
export type IntentEntry = {
  intent_id: string;
  /** `add_person`, `remove_person`, `remove_person_by_id`, `set_tenant_role`, `remove_from_tenant` or `leave_tenant`. */
  kind: string;
  /** Empty once the result has been seen, and while signed out. */
  target_address: string;
  target_person_id: string;
  role: string;
  state: string;
  attempts: number;
  retries: number;
  /** Why it waits or is held: `transient`, `auth_expired`, `unclassified`, `too_old`, `target_changed`, `earlier_on_same_person`, `attempts_exhausted`. */
  last_error_kind: string;
  result_outcome: string;
  result_http_status: number;
  result_code: string;
  result_hint: string;
  result_message: string;
  created_at_ms: number;
  finished_at_ms: number;
  next_attempt_at_ms: number;
  result_shown: boolean;
};

/** What the section needs to name the person of a change that carries only a person id. */
export type NameOf = (intent: IntentEntry) => string;

const OPEN: readonly string[] = ['pending', 'sending', 'needs_confirmation'];

/** Saved here and not finished: waiting, being sent, or held for the person's answer. */
export function isOpen(intent: IntentEntry): boolean {
  return OPEN.includes(intent.state);
}

/** How many changes would be lost if the database were unbound now. */
export function unsentCount(intents: readonly IntentEntry[]): number {
  return intents.filter(isOpen).length;
}

const ADD = 'add_person';
const REMOVALS: readonly string[] = ['remove_person', 'remove_person_by_id', 'remove_from_tenant'];
const ROLE = 'set_tenant_role';
const LEAVE = 'leave_tenant';

export const isAdd = (i: IntentEntry) => i.kind === ADD;
export const isRemoval = (i: IntentEntry) => REMOVALS.includes(i.kind);
export const isRoleChange = (i: IntentEntry) => i.kind === ROLE;
export const isLeave = (i: IntentEntry) => i.kind === LEAVE;

const roleWord = (role: string) => (role === 'tenant_admin' ? 'an admin' : 'a member');

/** What the change asks for, in one line. `who` names the person. */
export function intentTitle(intent: IntentEntry, who: string): string {
  switch (intent.kind) {
    case ADD:
      return `Add ${who} as ${roleWord(intent.role)}`;
    case ROLE:
      return `Make ${who} ${roleWord(intent.role)}`;
    case LEAVE:
      return 'Leave the workspace';
    default:
      return `Remove ${who}`;
  }
}

/** The sentence that says what is still true while a change has not been sent. */
function notYet(intent: IntentEntry, who: string): string {
  if (isAdd(intent)) return `${who} is not in the workspace yet.`;
  if (isLeave(intent)) return 'You are still a member until this is sent.';
  if (isRoleChange(intent)) return `${who} keeps the current role until this is sent.`;
  return `${who} still has access until this is sent.`;
}

/** The sentence that says nothing changed, for a change the cloud refused. */
function unchanged(intent: IntentEntry, who: string): string {
  if (isAdd(intent)) return `${who} was not added.`;
  if (isLeave(intent)) return 'You are still a member.';
  if (isRoleChange(intent)) return `${who}'s role was not changed.`;
  return `${who} still has access.`;
}

/** `HH:MM` in the viewer's own time zone. */
export function clockTime(ms: number): string {
  return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
}

/** How long a held change waited before it needs a confirmation (the daemon's limit). */
export const TOO_OLD_DAYS = 7;

function waitingWhy(intent: IntentEntry, now: number): string {
  switch (intent.last_error_kind) {
    case 'auth_expired':
      return ' Sign in again to send it.';
    case 'transient':
      return intent.next_attempt_at_ms > now
        ? ` The workspace could not be reached. The next try is at ${clockTime(intent.next_attempt_at_ms)}.`
        : ' The workspace could not be reached. It will try again.';
    case 'unclassified':
      return ' The last answer was not understood. It will try again.';
    default:
      return '';
  }
}

function heldWhy(intent: IntentEntry, who: string): string {
  switch (intent.last_error_kind) {
    case 'too_old':
      return `It has waited more than ${TOO_OLD_DAYS} days. Check it is still what you want, then send it or discard it.`;
    case 'target_changed':
      return `${who} has changed since you asked. Send anyway, or discard?`;
    case 'earlier_on_same_person':
      return 'An earlier change to the same person did not go through. Send this one anyway, or discard it?';
    case 'attempts_exhausted':
      return 'It could not be sent after many tries. Send it again, or discard it?';
    default:
      return 'This change needs your confirmation before it is sent.';
  }
}

/** Why the cloud said no, as a sentence that starts after "Not sent: ". */
export function refusalReason(intent: IntentEntry, who: string): string {
  const { result_hint: hint, result_code: code, result_http_status: http } = intent;
  if (hint === 'access_refused' || code === '42501' || http === 403) return 'you no longer have permission to do this.';
  if (http === 401) return 'you were signed out. Sign in and try again.';
  if (code === '23505' || code === '22023') return `${who} is already in the workspace.`;
  if (code === 'P0002') return `${who} is not in the workspace, or has not signed in yet.`;
  const text = intent.result_message.trim();
  return text !== '' ? text : 'the cloud refused this change.';
}

function appliedText(intent: IntentEntry, who: string): string {
  switch (intent.result_outcome) {
    case 'added':
      return `Added ${who}. They can now sign in with that address.`;
    case 'reactivated':
      return `${who} was added again. If they signed in before, they regain access the next time they sign in.`;
    case 'removed':
      return `Removed ${who}.`;
    case 'already_removed':
      return `Already done: ${who} was already removed.`;
    case 'already_in_effect':
      return `Already done: ${who} is already as you asked.`;
    default:
      if (isRoleChange(intent)) return `${who} is now ${roleWord(intent.role)}.`;
      if (isLeave(intent)) return 'You left the workspace.';
      return 'Done.';
  }
}

export type IntentTone = 'waiting' | 'sending' | 'held' | 'refused' | 'done' | 'cancelled';

/** One saved change as a line of the People section. */
export type IntentLine = {
  id: string;
  tone: IntentTone;
  title: string;
  /** What is true now, said plainly. */
  detail: string;
  /** The cloud's own words for a refusal, when it sent any and they add something. */
  cloudText: string | null;
  canCancel: boolean;
  /** "Send anyway" for a held change. */
  canConfirm: boolean;
  /** Drop a held change. */
  canDiscard: boolean;
  /** Mark a finished change as seen (a refusal is never dropped without this). */
  canDismiss: boolean;
};

/**
 * The line for one change. `who` is the person's address (or `nameOf` for a change that carries only
 * a person id); `now` is the time in ms, for "next try at".
 */
export function describeIntent(intent: IntentEntry, nameOf: NameOf, now: number): IntentLine {
  const who = intent.target_address.trim() !== '' ? intent.target_address.trim() : nameOf(intent);
  const base = { id: intent.intent_id, title: intentTitle(intent, who), cloudText: null, canCancel: false, canConfirm: false, canDiscard: false, canDismiss: false };
  switch (intent.state) {
    case 'pending':
      return { ...base, tone: 'waiting', detail: `Waiting to be sent. ${notYet(intent, who)}${waitingWhy(intent, now)}`, canCancel: true };
    case 'sending':
      return { ...base, tone: 'sending', detail: `Sending. ${notYet(intent, who)} It cannot be cancelled now; if it goes through you can undo it afterwards.` };
    case 'needs_confirmation':
      return { ...base, tone: 'held', detail: `${heldWhy(intent, who)} ${notYet(intent, who)}`, canConfirm: true, canDiscard: true };
    case 'applied':
      return { ...base, tone: 'done', detail: appliedText(intent, who), canDismiss: !intent.result_shown };
    case 'refused': {
      const text = intent.result_message.trim();
      const reason = refusalReason(intent, who);
      return {
        ...base,
        tone: 'refused',
        detail: `Not sent: ${reason} ${unchanged(intent, who)}`,
        cloudText: text !== '' && text !== reason ? text : null,
        canDismiss: !intent.result_shown
      };
    }
    case 'expired':
      return { ...base, tone: 'cancelled', detail: 'Expired. Nothing was sent.', canDismiss: !intent.result_shown };
    case 'cancelled':
      return { ...base, tone: 'cancelled', detail: 'Cancelled. Nothing was sent.', canDismiss: !intent.result_shown };
    default:
      // A state this app does not know is shown as held, never as done.
      return { ...base, tone: 'held', detail: `This change is in a state this app does not know (${intent.state}). Nothing is assumed to have happened.` };
  }
}

/** Changes worth a line: open ones, and finished ones whose result has not been seen. */
export function visibleIntents(intents: readonly IntentEntry[]): IntentEntry[] {
  return intents.filter((i) => isOpen(i) || !i.result_shown).sort((a, b) => a.created_at_ms - b.created_at_ms);
}

/** Refusals and held changes that need the person: the count for a banner. */
export function needsAttention(intents: readonly IntentEntry[]): number {
  return intents.filter((i) => i.state === 'needs_confirmation' || (i.state === 'refused' && !i.result_shown)).length;
}

const lower = (s: string) => s.trim().toLowerCase();

/** The open changes that touch one row of the list: a removal and a role change, if any. */
export type RowOverlay = { removal: IntentEntry | null; role: IntentEntry | null };

export function overlayFor(row: { email: string; personId: string | null }, intents: readonly IntentEntry[]): RowOverlay {
  const mine = intents.filter(isOpen).filter((i) => {
    if (i.target_person_id !== '' && row.personId !== null && i.target_person_id === row.personId) return true;
    return i.target_address !== '' && row.email !== '' && lower(i.target_address) === row.email;
  });
  return { removal: mine.find(isRemoval) ?? null, role: mine.find(isRoleChange) ?? null };
}

/** The wording on a row that has an open removal or role change. */
export function overlayNote(overlay: RowOverlay): string | null {
  if (overlay.removal) return 'Removal not sent yet: this person still has access.';
  if (overlay.role) return 'Role change not sent yet: the role shown is the current one.';
  return null;
}

/**
 * Open adds of an address that is not an active row: shown as rows "not in the workspace yet".
 * An address already active in the list is not listed (the change will find it already done).
 */
export function pendingAdds(rows: readonly { email: string; status: string }[], intents: readonly IntentEntry[]): IntentEntry[] {
  return intents.filter(isOpen).filter(isAdd).filter((i) => !rows.some((r) => r.status === 'active' && r.email === lower(i.target_address)));
}

/** Whether a change that was open before is applied now (the list should be read again). */
export function newlyApplied(previous: readonly IntentEntry[], next: readonly IntentEntry[]): boolean {
  const wasOpen = new Set(previous.filter(isOpen).map((i) => i.intent_id));
  return next.some((i) => i.state === 'applied' && wasOpen.has(i.intent_id));
}

/**
 * Applied changes to mark as seen: ones the person has had on screen for one read already. A refusal is
 * never in this list: it stays until the person dismisses it, so nothing is lost silently.
 */
export function autoDismiss(intents: readonly IntentEntry[], shownBefore: ReadonlySet<string>): string[] {
  return intents.filter((i) => i.state === 'applied' && !i.result_shown && shownBefore.has(i.intent_id)).map((i) => i.intent_id);
}

// ─── The unbind warning ──────────────────────────────────────────────────────────────────

/** The line "Sign out and unbind" adds to its confirmation, or `null` when nothing would be lost. */
export function unbindWarning(count: number): string | null {
  if (count <= 0) return null;
  const what = count === 1 ? '1 change to the workspace has' : `${count} changes to the workspace have`;
  return `${what} not been sent. Unbinding discards ${count === 1 ? 'it' : 'them'}: ${count === 1 ? 'it' : 'they'} will never be sent.`;
}

// ─── The offline view ────────────────────────────────────────────────────────────────────

/** The banner over a list that is the last good read. */
export function offlineBanner(asOfMs: number): string {
  return `The workspace could not be reached. This list is as of ${clockTime(asOfMs)}. A change you make is saved on this device and sent when the workspace can be reached; it is not in effect until then.`;
}
