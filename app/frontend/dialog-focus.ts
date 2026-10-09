/**
 * Initial focus for Sync's two consent dialogs (first-launch sign-in, first-sync confirmation).
 * Core's dialog focuses the first tabbable control, which here is "Not now", and core's button
 * draws keyboard focus with the control's hover look, so the secondary action opened as a filled
 * teal button while the real action looked secondary. Focus goes to the dialog itself instead:
 * neither choice is pre-selected or pre-highlighted, and Tab, Escape and the buttons work as usual.
 */
export function focusNoButton(event: Event, testId: string): void {
  event.preventDefault();
  // The dialog's element is mounted after this runs, so focus it once it exists.
  setTimeout(() => document.querySelector<HTMLElement>(`[data-testid="${testId}"]`)?.focus(), 0);
}
