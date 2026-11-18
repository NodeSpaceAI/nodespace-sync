// The first-launch prompt: shown once to a signed-out person, never to a signed-in one.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, mockTauriCore, render, screen, waitFor } from '@nodespace/extension-api/testing';
import FirstLaunchPrompt from './first-launch-prompt.svelte';
import { CORE_DOWNLOAD_LABEL, CORE_DOWNLOAD_OFFER, CORE_DOWNLOAD_URL, FIRST_LAUNCH_SEEN_KEY, SIGN_IN_EXPLANATION } from './account';
import { installFakeMutationObserver } from './fixtures/fake-mutation-observer';

const mockInvoke = vi.fn();
let emit: (status: unknown) => void = () => {};
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (_e: string, handler: (e: { payload: unknown }) => void) => {
    emit = (payload) => handler({ payload });
    return () => {};
  })
}));
vi.mock('@tauri-apps/api/core', () => mockTauriCore({ invoke: (...args: unknown[]) => mockInvoke(...args) }));

const signedOut = { state: 4, state_name: 'AUTH_REQUIRED', detail: 'no token — awaiting sign-in', user_email: '' };
const signedIn = { state: 6, state_name: 'CONNECTED', detail: '', user_email: 'me@example.com' };

/** Lets the prompt's status read finish and its dialog open, if it is going to. */
async function settle() {
  await waitFor(() => expect(mockInvoke).toHaveBeenCalled());
  await new Promise((resolve) => setTimeout(resolve, 50));
}

describe('the first-launch prompt', () => {
  beforeEach(() => {
    cleanup();
    localStorage.clear();
    mockInvoke.mockReset();
  });

  it('explains the account and the local database to a signed-out person', async () => {
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);

    expect(await screen.findByText(SIGN_IN_EXPLANATION)).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Sign in' })).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Not now' })).toBeTruthy();
    expect(document.querySelectorAll('input')).toHaveLength(0);
  });

  it('offers core\'s download to someone who only wants the free app', async () => {
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);

    const offer = await screen.findByTestId('first-launch-core-download');
    expect(offer.textContent?.replace(/\s+/g, ' ').trim()).toBe(`${CORE_DOWNLOAD_OFFER} ${CORE_DOWNLOAD_LABEL}`);
    expect(CORE_DOWNLOAD_OFFER).toBe('Only want the free NodeSpace, without syncing?');
    const link = screen.getByRole('link', { name: 'Download NodeSpace' });
    // The public releases page of core, the one the uninstall text names.
    expect(link.getAttribute('href')).toBe('https://github.com/NodeSpaceAI/nodespace-core/releases/latest');
    expect(CORE_DOWNLOAD_URL).toBe(link.getAttribute('href'));
    expect(link.getAttribute('rel')).toBe('noopener noreferrer');
  });

  it('the link is one core\'s link handler opens in the system browser, and clicking it leaves the prompt as it was', async () => {
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);
    const link = await screen.findByRole('link', { name: 'Download NodeSpace' });

    // Core's app shell opens links through one capture handler on the document (`closest('a')`, an
    // http(s) `href`, then the opener plugin); this stands in for it, with the same selection rule.
    const opened: string[] = [];
    const coreHandler = (event: MouseEvent) => {
      const href = (event.target as HTMLElement).closest('a')?.getAttribute('href');
      if (!href || !/^https?:\/\//.test(href)) return;
      event.preventDefault();
      opened.push(href);
    };
    document.addEventListener('click', coreHandler, true);
    try {
      await fireEvent.click(link);
    } finally {
      document.removeEventListener('click', coreHandler, true);
    }

    expect(opened).toEqual([CORE_DOWNLOAD_URL]);
    // Reading about the free app is not an answer: nothing is remembered and no sign-in starts.
    expect(localStorage.getItem(FIRST_LAUNCH_SEEN_KEY)).toBeNull();
    expect(mockInvoke).not.toHaveBeenCalledWith('plugin:nodespace-sync|sign_in');
    expect(screen.getByRole('button', { name: 'Sign in' })).toBeTruthy();
  });

  it('shows no download link to a signed-in person, who sees no prompt', async () => {
    mockInvoke.mockResolvedValue(signedIn);
    render(FirstLaunchPrompt);

    await settle();
    expect(screen.queryByRole('link', { name: 'Download NodeSpace' })).toBeNull();
  });

  it('Sign in starts the sign-in and is not shown again', async () => {
    mockInvoke.mockImplementation(async (command: string) => (command.endsWith('current_status') ? signedOut : 'attempt-1'));
    render(FirstLaunchPrompt);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));

    await waitFor(() => expect(mockInvoke).toHaveBeenCalledWith('plugin:nodespace-sync|sign_in'));
    expect(localStorage.getItem(FIRST_LAUNCH_SEEN_KEY)).toBe('1');
  });

  it('Not now remembers the choice and a later launch stays quiet', async () => {
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);
    await fireEvent.click(await screen.findByRole('button', { name: 'Not now' }));
    expect(localStorage.getItem(FIRST_LAUNCH_SEEN_KEY)).toBe('1');

    cleanup();
    mockInvoke.mockClear();
    render(FirstLaunchPrompt);
    await new Promise((resolve) => setTimeout(resolve, 50));
    // It does not even read the status again.
    expect(mockInvoke).not.toHaveBeenCalled();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
  });

  it('answered once, it stays closed for this launch even when the device cannot store that', async () => {
    const setItem = vi.spyOn(localStorage, 'setItem').mockImplementation(() => {
      throw new Error('storage unavailable');
    });
    try {
      mockInvoke.mockResolvedValue(signedOut);
      render(FirstLaunchPrompt);
      await fireEvent.click(await screen.findByRole('button', { name: 'Not now' }));
      await waitFor(() => expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull());
      // Nothing was stored: only the prompt's own memory keeps it closed.
      expect(setItem).toHaveBeenCalled();
      expect(localStorage.getItem(FIRST_LAUNCH_SEEN_KEY)).toBeNull();

      emit(signedOut);
      await settle();
      expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
    } finally {
      setItem.mockRestore();
    }
  });

  it('is not shown to a signed-in person', async () => {
    mockInvoke.mockResolvedValue(signedIn);
    render(FirstLaunchPrompt);

    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
  });

  it('is not shown after a rejected refresh, which has its own prompt', async () => {
    mockInvoke.mockResolvedValue({ ...signedOut, detail: 'refresh failed — awaiting re-sign-in', reason_name: 'SESSION_EXPIRED' });
    render(FirstLaunchPrompt);

    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
  });

  it('opens on the first signed-out report when the daemon was not up at launch', async () => {
    mockInvoke.mockImplementation(async (command: string) => {
      if (command.endsWith('current_status')) throw 'the Sync daemon is not connected yet';
      return undefined;
    });
    render(FirstLaunchPrompt);
    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();

    emit(signedOut);

    expect(await screen.findByText(SIGN_IN_EXPLANATION)).toBeTruthy();
  });

  it('a second click while the sign-in is starting does not start a second one', async () => {
    mockInvoke.mockImplementation((command: string) =>
      command.endsWith('sign_in') ? new Promise(() => {}) : Promise.resolve(command.endsWith('current_status') ? signedOut : undefined)
    );
    render(FirstLaunchPrompt);
    const button = await screen.findByRole('button', { name: 'Sign in' });
    await fireEvent.click(button);
    await fireEvent.click(button);

    expect(mockInvoke.mock.calls.filter((c) => String(c[0]).endsWith('sign_in'))).toHaveLength(1);
  });

  it('keeps the prompt open with the reason when the sign-in cannot start', async () => {
    mockInvoke.mockImplementation(async (command: string) => {
      if (command.endsWith('sign_in')) throw 'InitiateOAuth failed: no sync host';
      return command.endsWith('current_status') ? signedOut : undefined;
    });
    render(FirstLaunchPrompt);
    await fireEvent.click(await screen.findByRole('button', { name: 'Sign in' }));

    expect((await screen.findByTestId('first-launch-failure')).textContent).toContain('no sync host');
  });
});

describe('the first-launch prompt next to another modal (core\'s first-launch wizard)', () => {
  let observer: ReturnType<typeof installFakeMutationObserver>;
  beforeEach(() => {
    cleanup();
    document.body.innerHTML = '';
    localStorage.clear();
    mockInvoke.mockReset();
    observer = installFakeMutationObserver();
  });
  afterEach(() => {
    cleanup();
    observer.restore();
  });

  function wizard(): HTMLElement {
    const modal = document.createElement('div');
    modal.setAttribute('role', 'dialog');
    modal.setAttribute('aria-modal', 'true');
    modal.innerHTML = '<button type="button">Next</button>';
    document.body.appendChild(modal);
    return modal;
  }

  it('waits while the other modal is open, opens once it is gone, and the wait is no answer', async () => {
    const other = wizard();
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);
    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
    expect(localStorage.getItem(FIRST_LAUNCH_SEEN_KEY)).toBeNull();

    other.remove();
    observer.deliver();

    expect(await screen.findByText(SIGN_IN_EXPLANATION)).toBeTruthy();
    expect(screen.getByTestId('first-launch-prompt').hasAttribute('data-sync-chrome-modal')).toBe(true);
  });

  it('steps aside for a modal that opens over it, without recording a choice, and comes back', async () => {
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);
    expect(await screen.findByText(SIGN_IN_EXPLANATION)).toBeTruthy();

    const other = wizard();
    observer.deliver();
    await waitFor(() => expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull());
    expect(localStorage.getItem(FIRST_LAUNCH_SEEN_KEY)).toBeNull();

    other.remove();
    observer.deliver();
    expect(await screen.findByText(SIGN_IN_EXPLANATION)).toBeTruthy();
  });

  it('a prompt that stepped aside is withdrawn when the person is no longer signed out meanwhile', async () => {
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);
    expect(await screen.findByText(SIGN_IN_EXPLANATION)).toBeTruthy();
    const other = wizard();
    observer.deliver();
    await waitFor(() => expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull());

    emit(signedIn);
    other.remove();
    observer.deliver();
    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
  });

  it('signed in while it was on screen, then stepped aside: it does not come back', async () => {
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);
    expect(await screen.findByText(SIGN_IN_EXPLANATION)).toBeTruthy();
    // On screen only the person closes it; the report is kept.
    emit(signedIn);
    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeTruthy();

    const other = wizard();
    observer.deliver();
    await waitFor(() => expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull());
    other.remove();
    observer.deliver();
    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
  });

  it('a status event during the first read wins over the older read', async () => {
    let resolveRead: (s: unknown) => void = () => {};
    mockInvoke.mockImplementation((command: string) =>
      command.endsWith('current_status') ? new Promise((resolve) => (resolveRead = resolve)) : Promise.resolve(undefined)
    );
    render(FirstLaunchPrompt);
    await waitFor(() => expect(mockInvoke.mock.calls.some((c) => String(c[0]).endsWith('current_status'))).toBe(true));
    emit(signedIn);
    resolveRead(signedOut);
    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
  });

  it('a prompt still waiting is withdrawn when the person is no longer signed out', async () => {
    const other = wizard();
    mockInvoke.mockResolvedValue(signedOut);
    render(FirstLaunchPrompt);
    await settle();
    emit(signedIn);
    other.remove();
    observer.deliver();
    await settle();
    expect(screen.queryByText(SIGN_IN_EXPLANATION)).toBeNull();
  });
});
