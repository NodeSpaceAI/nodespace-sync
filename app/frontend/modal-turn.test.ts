// Turn-taking for Sync's chrome dialogs: never on top of another modal, one Sync dialog at a time.
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { SYNC_MODAL_ATTRIBUTE, keepFocusWithOtherModal, otherModal, takeModalTurn, watchingForModals, type ModalTurn } from './modal-turn';
import { installFakeMutationObserver } from './fixtures/fake-mutation-observer';

let observer: ReturnType<typeof installFakeMutationObserver>;
beforeAll(() => (observer = installFakeMutationObserver()));
afterAll(() => observer.restore());

const turns: ModalTurn[] = [];

/** A turn whose shown state is recorded in `log`. */
function join(log: boolean[] = []) {
  const turn = takeModalTurn((shown) => log.push(shown));
  turns.push(turn);
  return { turn, log, shown: () => log.at(-1) ?? false };
}

/** A modal of someone else's (core's wizard has this shape: role dialog, aria-modal, a button). */
function foreignModal(): HTMLElement {
  const modal = document.createElement('div');
  modal.setAttribute('role', 'dialog');
  modal.setAttribute('aria-modal', 'true');
  modal.tabIndex = 0;
  modal.innerHTML = '<button type="button">Next</button>';
  document.body.appendChild(modal);
  return modal;
}

/** Delivers the DOM change to the observer, as the browser does, then lets the focus hand-off timer run. */
async function flush() {
  observer.deliver();
  await new Promise((resolve) => setTimeout(resolve, 0));
}

afterEach(() => {
  while (turns.length) turns.pop()!.dispose();
  document.body.innerHTML = '';
});

describe('a Sync chrome dialog takes a turn', () => {
  it('is shown as soon as it is wanted when no other modal is on screen, and hidden when no longer wanted', () => {
    const a = join();
    expect(a.shown()).toBe(false);
    a.turn.want(true);
    expect(a.shown()).toBe(true);
    a.turn.want(false);
    expect(a.shown()).toBe(false);
  });

  it('waits while another modal is on screen and is shown once it is gone', async () => {
    const wizard = foreignModal();
    const a = join();
    a.turn.want(true);
    expect(a.log).toEqual([]);
    wizard.remove();
    await flush();
    expect(a.shown()).toBe(true);
  });

  it('steps aside when another modal appears, hands it the focus, and comes back after it is gone', async () => {
    const a = join();
    a.turn.want(true);
    expect(a.shown()).toBe(true);
    const wizard = foreignModal();
    await flush();
    expect(a.shown()).toBe(false);
    await flush();
    expect(document.activeElement).toBe(wizard.querySelector('button'));
    wizard.remove();
    await flush();
    expect(a.log).toEqual([true, false, true]);
  });

  it('a modal attribute switched on later counts as well', async () => {
    const a = join();
    a.turn.want(true);
    // The real observer only reports what it watches: the whole page, nodes coming and going, and the
    // attributes that make an element a modal on screen or not.
    expect(observer.watched()).toEqual([
      expect.objectContaining({ subtree: true, childList: true, attributes: true, attributeFilter: expect.arrayContaining(['aria-modal', 'hidden', 'style', 'class']) })
    ]);
    const later = document.createElement('div');
    document.body.appendChild(later);
    await flush();
    expect(a.shown()).toBe(true);
    later.setAttribute('aria-modal', 'true');
    await flush();
    expect(a.shown()).toBe(false);
  });

  it('never waits on a Sync chrome dialog, or on a modal that is hidden', async () => {
    const own = document.createElement('div');
    own.setAttribute(SYNC_MODAL_ATTRIBUTE, '');
    own.innerHTML = '<div role="dialog" aria-modal="true"></div>';
    document.body.appendChild(own);
    const hidden = foreignModal();
    hidden.hidden = true;
    const undisplayed = foreignModal();
    undisplayed.style.display = 'none';
    const invisible = foreignModal();
    invisible.style.visibility = 'hidden';
    const insideHidden = document.createElement('div');
    insideHidden.style.display = 'none';
    insideHidden.appendChild(foreignModal());
    document.body.appendChild(insideHidden);
    expect(otherModal()).toBeNull();
    const a = join();
    a.turn.want(true);
    expect(a.shown()).toBe(true);
    // Shown again: now it counts.
    undisplayed.style.display = '';
    await flush();
    expect(a.shown()).toBe(false);
  });

  it('shows one Sync dialog at a time; the one shown keeps its turn', async () => {
    const first = join();
    const second = join();
    second.turn.want(true);
    expect(second.shown()).toBe(true);
    // An earlier-registered dialog that wants a turn waits for the one already shown.
    first.turn.want(true);
    expect(first.shown()).toBe(false);
    expect(second.shown()).toBe(true);
    second.turn.want(false);
    expect(second.shown()).toBe(false);
    expect(first.shown()).toBe(true);
    // A dialog that leaves (its component is gone) hands the turn on as well.
    second.turn.want(true);
    first.turn.dispose();
    expect(second.shown()).toBe(true);
  });

  it('watches the page only while a dialog wants to be shown', () => {
    expect(watchingForModals()).toBe(false);
    const a = join();
    a.turn.want(true);
    expect(watchingForModals()).toBe(true);
    expect(observer.connected()).toBe(1);
    a.turn.want(false);
    expect(watchingForModals()).toBe(false);
    expect(observer.connected()).toBe(0);
  });
});

describe('the focus when a Sync chrome dialog closes', () => {
  it('stays with another modal on screen instead of returning to where it was', () => {
    const wizard = foreignModal();
    const event = new Event('focusScope.autoFocusOnDestroy', { cancelable: true });
    keepFocusWithOtherModal(event);
    expect(event.defaultPrevented).toBe(true);
    expect(document.activeElement).toBe(wizard.querySelector('button'));
  });

  it('is left to the dialog when no other modal is on screen', () => {
    const event = new Event('focusScope.autoFocusOnDestroy', { cancelable: true });
    keepFocusWithOtherModal(event);
    expect(event.defaultPrevented).toBe(false);
  });
});
