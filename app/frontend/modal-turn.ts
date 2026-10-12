/**
 * Turn-taking for Sync's chrome dialogs (the first-launch sign-in prompt and the first-sync
 * confirmation), so that they never sit on top of another modal dialog.
 *
 * Core's dialog is modal while it is open: the body stops taking pointer events and focus is
 * held inside it. Core's app shell can show a modal of its own at the same moment, notably its
 * first-launch setup wizard, which the shell opens on a fresh install just as Sync's prompt opens
 * on the daemon's first signed-out report. The two then stack: Sync's dialog takes the pointer and
 * the focus, every click on the wizard is dead, and the first such click lands on Sync's overlay,
 * which closes Sync's prompt as if the person had dismissed it.
 *
 * So a Sync chrome dialog takes a turn:
 * - it is shown only while no other modal dialog is on screen. "Another modal" is any element with
 *   `aria-modal="true"` that is not inside a Sync chrome dialog (core's wizard and its own dialogs
 *   all carry it) and that is rendered: neither it nor an ancestor is `hidden` or `display: none`,
 *   and it is not `visibility: hidden`;
 * - if another modal appears while it is shown, it steps aside: it closes without recording any
 *   choice, focus goes into that modal, and it comes back once that modal is gone;
 * - only one Sync chrome dialog is shown at a time: while one is shown it keeps its turn and the
 *   others wait; when several wait (after stepping aside together), the first registered goes first.
 *
 * Core offers extensions no signal for its own modals, so the page is watched with a
 * MutationObserver, and only while some Sync chrome dialog wants to be shown. Each such dialog
 * marks its content with {@link SYNC_MODAL_ATTRIBUTE}.
 */

/** The attribute a Sync chrome dialog puts on its content, so the turn never waits on itself. */
export const SYNC_MODAL_ATTRIBUTE = 'data-sync-chrome-modal';

/** Core's focusable selector (its `focusTrap` action), for handing focus to another modal. */
const FOCUSABLE =
  'a[href], button:not([disabled]), textarea:not([disabled]), input:not([disabled]), select:not([disabled]), [tabindex]:not([tabindex="-1"])';

export interface ModalTurn {
  /** Whether the dialog wants to be shown; it is shown when it is also its turn. */
  want(wanted: boolean): void;
  /** Leaves the queue for good (the component is gone). */
  dispose(): void;
}

type Entry = { wanted: boolean; shown: boolean; show: (shown: boolean) => void };

const entries: Entry[] = [];
let observer: MutationObserver | null = null;

/** Another modal dialog on screen, outside every Sync chrome dialog, or null. */
export function otherModal(): HTMLElement | null {
  for (const element of document.querySelectorAll<HTMLElement>('[aria-modal="true"]')) {
    if (element.closest(`[${SYNC_MODAL_ATTRIBUTE}]`) || !rendered(element)) continue;
    return element;
  }
  return null;
}

/** Whether `element` is rendered: neither it nor an ancestor is hidden or undisplayed, and it is visible. */
function rendered(element: HTMLElement): boolean {
  // Visibility is inherited (a child can turn it back on), so the element's own computed value says it.
  if (getComputedStyle(element).visibility === 'hidden') return false;
  for (let e: HTMLElement | null = element; e; e = e.parentElement) {
    if (e.hidden || getComputedStyle(e).display === 'none') return false;
  }
  return true;
}

/** Moves focus into `modal` (its first focusable element, else the modal) unless it is there already. */
function focusInto(modal: HTMLElement) {
  if (!modal.isConnected || modal.contains(document.activeElement)) return;
  (modal.querySelector<HTMLElement>(FOCUSABLE) ?? modal).focus();
}

/**
 * For a Sync chrome dialog's `onCloseAutoFocus`: when it closed because another modal is on
 * screen, focus stays with that modal instead of returning to where it was before the dialog.
 */
export function keepFocusWithOtherModal(event: Event): void {
  const other = otherModal();
  if (!other) return;
  event.preventDefault();
  focusInto(other);
}

function settle() {
  const other = otherModal();
  const holder = entries.find((e) => e.shown && e.wanted);
  const next = other ? null : (holder ?? entries.find((e) => e.wanted) ?? null);
  for (const entry of entries) {
    const show = entry === next;
    if (entry.shown === show) continue;
    entry.shown = show;
    entry.show(show);
    // Stepping aside for another modal: once the dialog's own focus trap has let go (after this
    // task), focus goes to the modal now on top.
    if (!show && other) setTimeout(() => focusInto(other), 0);
  }
  watch(entries.some((e) => e.wanted));
}

function watch(on: boolean) {
  if (on && !observer) {
    observer = new MutationObserver(settle);
    observer.observe(document.body, {
      subtree: true,
      childList: true,
      attributes: true,
      attributeFilter: ['aria-modal', 'hidden', 'style', 'class']
    });
  } else if (!on && observer) {
    observer.disconnect();
    observer = null;
  }
}

/** Joins the queue. `show` is called with true when it is the dialog's turn, false when it is not. */
export function takeModalTurn(show: (shown: boolean) => void): ModalTurn {
  const entry: Entry = { wanted: false, shown: false, show };
  entries.push(entry);
  return {
    want(wanted: boolean) {
      if (!entries.includes(entry) || entry.wanted === wanted) return;
      entry.wanted = wanted;
      settle();
    },
    dispose() {
      const at = entries.indexOf(entry);
      if (at === -1) return;
      entries.splice(at, 1);
      settle();
    }
  };
}

/** Whether the page is being watched (for tests: only while some dialog wants to be shown). */
export function watchingForModals(): boolean {
  return observer !== null;
}
