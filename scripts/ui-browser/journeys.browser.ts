// Browser-level journeys for the Sync UI (run with `bun run test:ui-browser`, see the README).
//
// The real Svelte components from app/frontend, mounted with core's real UI primitives in
// headless Chromium, over the mocked Tauri bridge (tauri-mock.ts). Each journey drives the fake
// daemon the way the plugin's `sync:status` / `sync:conflict` events would, takes screenshots
// into a scratch directory (never the repo) and asserts what a person sees: visible text,
// disabled states, and that a destructive action does nothing before its confirmation.
//
// Not named *.test.ts on purpose: it needs a core checkout and a Chromium, so a plain
// `bun test` must not pick it up.
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { pathToFileURL } from 'url';
import { buildHarness, coreApp, pluginSurface, serve } from './harness';
import { invokedCommands } from '../lib/plugin-commands';
import {
  BIND_FAILURES,
  FIRST_LAUNCH_SEEN_KEY,
  SIGN_IN_EXPLANATION,
  SIGN_IN_NEEDS_SERVICE,
  SIGN_IN_REFUSALS,
  SIGN_IN_TIMED_OUT,
  SIGN_IN_WAIT_MS,
  SYNC_UNAVAILABLE_TEXT,
  UNBIND_CONFIRM_TEXT
} from '../../app/frontend/account';
import {
  CONFLICT_TEXT,
  CONFLICT_TEXT_MANY,
  UNSYNCED_TEXT_MANY,
  DELETED_TEXT,
  FIRST_SYNC_NOT_NOW_NOTE,
  FIRST_SYNC_TITLE,
  REMOVED_MESSAGE,
  REMOVED_NOTE,
  SUSPENDED_MESSAGE,
  SUSPENDED_NOTE
} from '../../app/frontend/workspace-state';
import { ADD_EXPLANATION, INVALID_EMAIL, NOT_SIGNED_IN_NOTE, removeConfirmation, roleConfirmation } from '../../app/frontend/people';
import { CHAT_SYNC_OFF_NOTE, CHAT_SYNC_OFF_TEXT } from '../../app/frontend/chat-sync';
import { UNINSTALL_CANCELLED_TEXT, UNINSTALL_DONE_TEXT, UNINSTALL_NOTHING_TEXT } from '../../app/frontend/uninstall';

const WORK = process.env.UI_BROWSER_DIR ?? join(tmpdir(), 'nodespace-sync-ui-browser');
export const SCREENS = process.env.UI_BROWSER_SCREENS ?? join(WORK, 'screens');
// Chromium goes to a scratch cache, never to the user's real one.
process.env.PLAYWRIGHT_BROWSERS_PATH ??= join(WORK, 'pw-browsers');

const OWNER = 'olivia@acme.test';
const ADMIN = 'adam@acme.test';
const MEMBER = 'mia@acme.test';
const NEWBIE = 'nina@acme.test';
const GONE = 'gus@acme.test';

const roster = [
  { person_id: 'p-owner', email: OWNER, role: 'owner', status: 'active' },
  { person_id: 'p-admin', email: ADMIN, role: 'tenant_admin', status: 'active' },
  { person_id: 'p-member', email: MEMBER, role: 'member', status: 'active' }
];
const peopleList = [
  { email: OWNER, role: 'owner', status: 'active', claimed: true, person_node_id: 'p-owner' },
  { email: ADMIN, role: 'tenant_admin', status: 'active', claimed: true, person_node_id: 'p-admin' },
  { email: MEMBER, role: 'member', status: 'active', claimed: true, person_node_id: 'p-member' },
  { email: NEWBIE, role: 'member', status: 'active', claimed: false, person_node_id: 'p-newbie' },
  { email: GONE, role: 'member', status: 'removed', claimed: true, person_node_id: 'p-gone' }
];

// Playwright is resolved from the core checkout at run time, so its types are not imported.
type Page = any;
type Locator = any;
type BrowserContext = any;
let browser: any;
let server: { url: string; stop: () => void };
const shots: { file: string; journey: string; caption: string }[] = [];
let shotNumber = 0;

beforeAll(async () => {
  rmSync(SCREENS, { recursive: true, force: true });
  mkdirSync(SCREENS, { recursive: true });
  const dist = join(WORK, 'dist');
  await buildHarness(dist);
  server = serve(dist);
  // Playwright comes from the core checkout's node_modules, like the rest of the toolchain.
  const playwright = await import(pathToFileURL(Bun.resolveSync('playwright', coreApp())).href);
  browser = await playwright.chromium.launch();
}, 180_000);

afterAll(async () => {
  await browser?.close();
  server?.stop();
  const lines = ['# Sync UI screenshots', '', ...shots.map((s) => `- ${s.file}  (${s.journey}) ${s.caption}`)];
  writeFileSync(join(SCREENS, 'index.md'), lines.join('\n') + '\n');
});

type Session = { page: Page; context: BrowserContext; problems: string[] };

/**
 * Opens the harness. `seen` stores the first-launch flag so that dialog does not cover the page.
 * `query` picks the page variant (`?shell`, `?shell&wizard`: see main.ts); `preset` is the mock's
 * state before the page loads (`reject`, `linkLater`: see tauri-mock.ts).
 */
async function open(
  opts: { seen?: boolean; viewport?: { width: number; height: number }; query?: string; preset?: Record<string, unknown> } = {}
): Promise<Session> {
  const context = await browser.newContext({ viewport: opts.viewport ?? { width: 1100, height: 900 } });
  const page = await context.newPage();
  const problems: string[] = [];
  page.on('pageerror', (e) => problems.push(`pageerror: ${e.message}`));
  page.on('console', (m) => {
    if (m.type() === 'error') problems.push(`console.error: ${m.text()}`);
  });
  if (opts.seen !== false) await page.addInitScript((key) => localStorage.setItem(key, '1'), FIRST_LAUNCH_SEEN_KEY);
  if (opts.preset) await page.addInitScript((preset) => ((window as any).__mockPreset = preset), opts.preset);
  await page.goto(server.url + (opts.query ?? ''));
  await page.waitForSelector('body[data-ready="true"]');
  return { page, context, problems };
}

const mock = <T = unknown>(page: Page, call: string, ...args: unknown[]) =>
  page.evaluate(([c, a]) => (window as any).__mock[c as string](...(a as unknown[])), [call, args] as const) as Promise<T>;
const status = (page: Page, s: Record<string, unknown>) => mock(page, 'setStatus', s);
const calls = async (page: Page, command?: string) =>
  (await mock<{ command: string; args: Record<string, unknown> | undefined }[]>(page, 'calls')).filter((c) => !command || c.command === command);

async function shot(page: Page, journey: string, caption: string) {
  shotNumber += 1;
  const file = `${String(shotNumber).padStart(2, '0')}-${journey}-${caption.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '')}.png`;
  await page.screenshot({ path: join(SCREENS, file) });
  shots.push({ file, journey, caption });
}

const T = 5000;
const visible = (l: Locator) => l.waitFor({ state: 'visible', timeout: T });
const gone = (l: Locator) => l.waitFor({ state: 'hidden', timeout: T });
async function text(l: Locator, expected: string | RegExp) {
  await visible(l);
  const actual = (await l.innerText()).replace(/\s+/g, ' ').trim();
  if (typeof expected === 'string') expect(actual).toContain(expected);
  else expect(actual).toMatch(expected);
}
const btn = (scope: Page | Locator, name: string | RegExp) => scope.getByRole('button', { name, exact: typeof name === 'string' });

/**
 * A consent dialog opens with neither choice pre-focused (issue 623): the focused element is the
 * dialog itself, and the secondary button does not look like the primary one.
 */
async function expectConsentFocus(page: Page, dialog: Locator, secondary: string, primary: string) {
  // Focus settles a tick after the dialog opens: wait until it reached the dialog itself (an element focused on the way,
  // such as a button of the wizard behind it, is not the settled state). A dialog that never gets focus fails below.
  await page.waitForFunction(() => document.activeElement?.getAttribute('data-slot') === 'dialog-content', null, { timeout: T }).catch(() => undefined);
  const focused = await page.evaluate(() => {
    const el = document.activeElement as HTMLElement | null;
    return { tag: el?.tagName ?? '', slot: el?.getAttribute('data-slot') ?? '', testid: el?.getAttribute('data-testid') ?? '' };
  });
  expect(focused.tag).not.toBe('BUTTON');
  expect(focused.slot).toBe('dialog-content');
  expect(await dialog.getAttribute('data-testid')).toBe(focused.testid);
  const fill = (l: Locator) => l.evaluate((b: HTMLElement) => getComputedStyle(b).backgroundColor);
  expect(await fill(btn(dialog, secondary))).not.toBe(await fill(btn(dialog, primary)));
  // Tab reaches the buttons in order, so the keyboard path is intact.
  await page.keyboard.press('Tab');
  let first = await page.evaluate(() => document.activeElement?.textContent?.trim());
  // The prompt's link to core's download comes before the buttons in the tab order.
  if (first === 'Download NodeSpace') {
    await page.keyboard.press('Tab');
    first = await page.evaluate(() => document.activeElement?.textContent?.trim());
  }
  expect([secondary, 'Close']).toContain(first);
}

async function finish(s: Session) {
  expect(s.problems).toEqual([]);
  await s.context.close();
}

/** A bound owner/admin/member session: seeds the roster and the workspace role, then reports CONNECTED. */
async function connectAs(s: Session, email: string, role: 'owner' | 'tenant_admin' | 'member') {
  const workspaces = await mock<any[]>(s.page, 'workspacesFixture');
  await mock(s.page, 'seed', {
    workspaces: workspaces.map((w) => ({ ...w, role: w.current ? role : w.role })),
    members: roster,
    people: peopleList
  });
  await status(s.page, { state_name: 'CONNECTED', user_email: email, detail: '' });
}

describe('first launch and sign-in', () => {
  test('the first-launch prompt explains sign-in, Not now keeps the local database, Sign in starts the browser flow', async () => {
    const s = await open({ seen: false });
    const prompt = s.page.getByTestId('first-launch-prompt');
    await text(prompt, 'Sign in to sync');
    await text(prompt, SIGN_IN_EXPLANATION);
    expect(await btn(prompt, 'Sign in').isEnabled()).toBe(true);
    // The explanation names no password: the browser page lists the providers.
    expect(await prompt.locator('input').count()).toBe(0);
    await shot(s.page, 'signed-out', 'First-launch prompt');
    await expectConsentFocus(s.page, prompt, 'Not now', 'Sign in');
    await btn(prompt, 'Not now').click();
    await gone(prompt);
    expect(await calls(s.page, 'sign_in')).toHaveLength(0);
    await finish(s);

    const again = await open({ seen: false });
    await btn(again.page.getByTestId('first-launch-prompt'), 'Sign in').click();
    await gone(again.page.getByTestId('first-launch-prompt'));
    expect(await calls(again.page, 'sign_in')).toHaveLength(1);
    await text(again.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    await finish(again);
  });

  test('the account card: signed out, signing in, cancel, then bound with the workspace name and role', async () => {
    const s = await open();
    const card = s.page.getByTestId('sync-account-card');
    await text(s.page.getByTestId('account-signed-out'), 'Not signed in. Your local database is in use.');
    await text(s.page.getByTestId('account-explanation'), SIGN_IN_EXPLANATION);
    expect(await s.page.locator('input[type=password]').count()).toBe(0);
    await shot(s.page, 'signed-out', 'Account card');

    await btn(card, 'Sign in').click();
    await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    expect(await calls(s.page, 'sign_in')).toHaveLength(1);
    expect(await btn(card, 'Cancel').isEnabled()).toBe(true);
    await shot(s.page, 'sign-in', 'Waiting for the browser');
    await btn(card, 'Cancel').click();
    await visible(s.page.getByTestId('account-signed-out'));
    // Cancel reaches the daemon, which is what closes its listener.
    expect(await calls(s.page, 'cancel_sign_in')).toHaveLength(1);

    // The sign-in finishes: the workspace line and the role come from list_workspaces.
    await btn(card, 'Sign in').click();
    await mock(s.page, 'seed', {
      workspaces: (await mock<any[]>(s.page, 'workspacesFixture')).map((w) => ({ ...w, role: w.current ? 'owner' : w.role })),
      members: roster,
      people: peopleList
    });
    await status(s.page, { state_name: 'CONNECTED', user_email: OWNER, detail: '' });
    await text(s.page.getByTestId('account-email'), OWNER);
    await text(s.page.getByTestId('account-workspace'), 'Acme Inc');
    await text(s.page.getByTestId('account-role'), 'Owner');
    await text(s.page.getByTestId('account-status'), 'Connected');
    // The workspace line names the bound workspace only; the other one is offered below it.
    expect(await s.page.getByTestId('account-workspace').innerText()).not.toContain('Other Co');
    await shot(s.page, 'bound', 'Signed in, workspace and role');
    await finish(s);
  });

  test('sign-in failures: a browser sign-in that failed, each bind refusal, and an expired sign-in', async () => {
    const s = await open();
    const card = s.page.getByTestId('sync-account-card');
    // The plugin cannot start the sign-in.
    await mock(s.page, 'reject', 'sign_in', 'The daemon is not running.');
    await btn(card, 'Sign in').click();
    await text(s.page.getByTestId('account-sign-in-failed'), 'The daemon is not running.');
    await shot(s.page, 'sign-in', 'Sign-in could not start');
    await mock(s.page, 'reject', 'sign_in', null);
    for (const [outcome, message] of Object.entries(BIND_FAILURES)) {
      await status(s.page, { state_name: 'ERROR', detail: message, reason_name: { uid_conflict: 'BIND_UID_CONFLICT', person_conflict: 'BIND_PERSON_CONFLICT', refused: 'BIND_REFUSED' }[outcome], user_email: '' });
      const failed = s.page.getByTestId('account-bind-failed');
      await text(failed, message);
      expect(await failed.getAttribute('data-outcome')).toBe(outcome);
      expect(await btn(card, 'Try again').isEnabled()).toBe(true);
    }
    await shot(s.page, 'sign-in', 'Bind refused');
    await status(s.page, { state_name: 'AUTH_REQUIRED', detail: 'refresh failed: invalid_grant', reason_name: 'SESSION_EXPIRED', user_email: '' });
    await text(s.page.getByTestId('account-sign-in-again'), 'Your sign-in has expired.');
    await btn(card, 'Sign in again').waitFor({ timeout: T });
    await shot(s.page, 'sign-in', 'Sign-in expired');
    await finish(s);
  });

  test('a sign-in the workspace refuses in the browser (removed, no workspace) ends the wait at once with its message and offers Sign in', async () => {
    const s = await open();
    const card = s.page.getByTestId('sync-account-card');
    for (const [refusal, reason_name, message] of [
      ['removed', 'SIGN_IN_REMOVED', `${GONE} was removed from the workspace. Ask your workspace owner or admin if you should be added again.`],
      ['no_workspace', 'SIGN_IN_NO_WORKSPACE', `No workspace has stranger@else.test on its list. Ask your workspace owner or admin to add this address, then sign in again.`]
    ] as const) {
      await btn(card, 'Sign in').click();
      await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
      // The daemon reports the refusal the browser page shows; the card stops waiting at once.
      await status(s.page, { state_name: 'ERROR', detail: message, reason_name, user_email: '' });
      const refused = s.page.getByTestId('account-sign-in-refused');
      await text(refused, message);
      expect(await refused.getAttribute('data-refusal')).toBe(refusal);
      expect(await s.page.getByTestId('account-signing-in').count()).toBe(0);
      expect(await btn(card, 'Cancel').count()).toBe(0);
      expect(await btn(card, 'Sign in').isEnabled()).toBe(true);
      await shot(s.page, 'sign-in', `Refused in the browser: ${refusal}`);
    }
    // Without a text the card falls back to its own wording for the reason.
    await status(s.page, { state_name: 'ERROR', detail: '', reason_name: 'SIGN_IN_REMOVED', user_email: '' });
    await text(s.page.getByTestId('account-sign-in-refused'), SIGN_IN_REFUSALS.removed);
    // Sign in again starts a new attempt from the refusal.
    await btn(card, 'Sign in').click();
    await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    expect(await calls(s.page, 'sign_in')).toHaveLength(3);
    await finish(s);
  });

  test('a second workspace: Sign in starts a browser sign-in, Switch activates its database, and unbind says it signs out the others', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const card = s.page.getByTestId('sync-account-card');
    const others = s.page.getByTestId('account-workspaces');
    // No database for the other workspace here yet: the card offers a browser sign-in.
    const row = others.getByTestId('account-workspace-row');
    expect(await row.count()).toBe(1);
    await text(row, 'Other Co');
    await shot(s.page, 'workspaces', 'Another workspace, not signed in yet');
    await btn(row, 'Sign in').click();
    expect(await calls(s.page, 'sign_in')).toHaveLength(1);
    // The daemon reports the browser sign-in as it does for any other: the card waits, with Cancel.
    await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    await shot(s.page, 'workspaces', 'Second workspace: waiting for the browser');
    // Cancel ends the second-workspace attempt in the daemon too, and the first workspace is back.
    await btn(card, 'Cancel').click();
    expect(await calls(s.page, 'cancel_sign_in')).toHaveLength(1);
    await text(s.page.getByTestId('account-workspace'), 'Acme Inc');
    await text(s.page.getByTestId('account-status'), 'Connected');

    // A second-workspace browser sign-in that fails (timeout, closed window) shows its error
    // beside the card of the session that is still live; it does not replace that card.
    await btn(row, 'Sign in').click();
    await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    await status(s.page, { state_name: 'ERROR', detail: 'PKCE failed: the browser sign-in timed out', reason_name: 'SIGN_IN_FAILED', user_email: OWNER });
    await text(s.page.getByTestId('account-problem'), 'the browser sign-in timed out');
    await text(s.page.getByTestId('account-workspace'), 'Acme Inc');
    expect(await s.page.getByTestId('account-sign-in-failed').count()).toBe(0);
    await btn(s.page.getByTestId('account-workspace-row'), 'Sign in').waitFor({ timeout: T });
    await status(s.page, { state_name: 'CONNECTED', user_email: OWNER, detail: '' });

    // Signed in to it here earlier: its database is on this device, so Switch activates it.
    const fixture = await mock<any[]>(s.page, 'workspacesFixture');
    await mock(s.page, 'seed', {
      workspaces: fixture.map((w) => (w.current ? { ...w, role: 'owner' } : { ...w, database_id: 'db-other' })),
      members: roster,
      people: peopleList
    });
    await status(s.page, { state_name: 'CONNECTED', user_email: OWNER, detail: '' });
    await btn(s.page.getByTestId('account-workspace-row'), 'Switch').click();
    await visible(s.page.getByTestId('account-workspace').filter({ hasText: 'Other Co' }));
    const switched = await calls(s.page, 'switch_workspace');
    expect(switched).toHaveLength(1);
    expect(switched[0].args).toEqual({ databaseId: 'db-other' });
    await text(s.page.getByTestId('account-workspaces'), 'Acme Inc');
    await shot(s.page, 'workspaces', 'Switched to the other workspace');

    // Unbinding is device-wide: the confirmation says the other workspaces are signed out too.
    await btn(card, 'Sign out and unbind').click();
    await text(s.page.getByTestId('unbind-confirm-text'), 'You are also signed out of your other workspaces here');
    await btn(card, 'Cancel').click();
    await finish(s);
  });

  test('Cancel ends the sign-in in the daemon, the card goes back to signed out, and a new sign-in starts a fresh attempt', async () => {
    const s = await open();
    const card = s.page.getByTestId('sync-account-card');
    await btn(card, 'Sign in').click();
    await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    // The card tells the person what Cancel does.
    await text(card, 'Cancel ends this sign-in if it has not finished yet.');
    expect(await calls(s.page, 'cancel_sign_in')).toHaveLength(0);

    await btn(card, 'Cancel').click();
    await visible(s.page.getByTestId('account-signed-out'));
    expect(await calls(s.page, 'cancel_sign_in')).toHaveLength(1);
    expect(await s.page.getByTestId('account-action-error').count()).toBe(0);
    await shot(s.page, 'sign-in', 'Sign-in cancelled');

    await btn(card, 'Sign in').click();
    await visible(s.page.getByTestId('account-signing-in'));
    expect(await calls(s.page, 'sign_in')).toHaveLength(2);
    await finish(s);
  });

  test('a Cancel the daemon cannot take is reported, and the card still stops waiting', async () => {
    const s = await open();
    const card = s.page.getByTestId('sync-account-card');
    await btn(card, 'Sign in').click();
    await visible(s.page.getByTestId('account-signing-in'));
    await mock(s.page, 'reject', 'cancel_sign_in', 'CancelSignIn failed: the daemon is not running.');
    await btn(card, 'Cancel').click();
    await text(s.page.getByTestId('account-action-error'), 'CancelSignIn failed: the daemon is not running.');
    await finish(s);
  });

  test('a sign-in the daemon never ends stops being awaited', async () => {
    const context = await browser.newContext({ viewport: { width: 1100, height: 900 } });
    const page = await context.newPage();
    await page.clock.install();
    await page.addInitScript((key) => localStorage.setItem(key, '1'), FIRST_LAUNCH_SEEN_KEY);
    await page.goto(server.url);
    await page.waitForSelector('body[data-ready="true"]');
    await btn(page.getByTestId('sync-account-card'), 'Sign in').click();
    await visible(page.getByTestId('account-signing-in'));
    await page.clock.fastForward(SIGN_IN_WAIT_MS + 1000);
    await text(page.getByTestId('account-sign-in-failed'), SIGN_IN_TIMED_OUT);
    await context.close();
  });
});

describe('first sync', () => {
  test('nothing is shared until the person confirms; the dialog names the workspace and the node count', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    await status(s.page, {
      state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION',
      user_email: OWNER,
      detail: '',
      first_sync: { workspace_name: 'Acme Inc', node_count: 2431 }
    });
    const dialog = s.page.getByTestId('first-sync-dialog');
    await text(dialog, FIRST_SYNC_TITLE);
    await text(s.page.getByTestId('first-sync-description'), '"Acme Inc"');
    await text(s.page.getByTestId('first-sync-description'), '2,431 nodes');
    await text(s.page.getByTestId('first-sync-description'), 'None of your content is shared until you confirm.');
    await text(s.page.getByTestId('first-sync-not-now-note'), FIRST_SYNC_NOT_NOW_NOTE);
    expect(await btn(dialog, 'Confirm and start syncing').isEnabled()).toBe(true);
    expect(await calls(s.page, 'confirm_first_sync')).toHaveLength(0);
    await shot(s.page, 'first-sync', 'Confirmation with node count');
    await expectConsentFocus(s.page, dialog, 'Not now', 'Confirm and start syncing');

    // Not now: nothing confirmed, the card keeps a way back.
    await btn(dialog, 'Not now').click();
    await gone(dialog);
    expect(await calls(s.page, 'confirm_first_sync')).toHaveLength(0);
    await text(s.page.getByTestId('account-status'), 'Waiting for you to confirm the first sync');
    await shot(s.page, 'first-sync', 'After Not now, card waits');
    await btn(s.page.getByTestId('sync-account-card'), 'Review and confirm').click();
    await visible(dialog);

    // Confirm: both buttons are disabled while it is sent, and it is sent once.
    await mock(s.page, 'hold', 'confirm_first_sync');
    await btn(dialog, 'Confirm and start syncing').click();
    const confirming = btn(dialog, 'Confirming…');
    await visible(confirming);
    expect(await confirming.isDisabled()).toBe(true);
    expect(await btn(dialog, 'Not now').isDisabled()).toBe(true);
    await shot(s.page, 'first-sync', 'Confirming');
    await mock(s.page, 'release', 'confirm_first_sync');
    await gone(dialog);
    expect(await calls(s.page, 'confirm_first_sync')).toHaveLength(1);
    await text(s.page.getByTestId('account-status'), 'Syncing');
    await finish(s);
  });

  test('while Confirm is being sent the dialog cannot be closed; a refusal is then shown in it', async () => {
    const s = await open();
    await status(s.page, { state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION', user_email: OWNER, first_sync: { workspace_name: 'Acme Inc', node_count: 1 } });
    const dialog = s.page.getByTestId('first-sync-dialog');
    await visible(dialog);
    await mock(s.page, 'hold', 'confirm_first_sync');
    await btn(dialog, 'Confirm and start syncing').click();
    await visible(btn(dialog, 'Confirming…'));
    // Escape, a click outside the dialog and the close button are all ignored while it is sent.
    expect(await dialog.getByRole('button', { name: 'Close' }).count()).toBe(0);
    await s.page.keyboard.press('Escape');
    await s.page.mouse.click(4, 4);
    await s.page.waitForTimeout(300);
    await visible(dialog);
    expect(await btn(dialog, 'Confirming…').isDisabled()).toBe(true);
    // The send fails: the reason is on screen, and the dialog can be closed again.
    await mock(s.page, 'reject', 'confirm_first_sync', 'The daemon refused: not bound.');
    await mock(s.page, 'release', 'confirm_first_sync');
    await text(s.page.getByTestId('first-sync-error'), 'The daemon refused: not bound.');
    await visible(dialog);
    expect(await dialog.getByRole('button', { name: 'Close' }).count()).toBe(1);
    await s.page.keyboard.press('Escape');
    await gone(dialog);
    await finish(s);
  });

  test('a refused confirmation keeps the dialog open with the reason', async () => {
    const s = await open();
    await status(s.page, { state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION', user_email: OWNER, first_sync: { workspace_name: 'Acme Inc', node_count: 1 } });
    const dialog = s.page.getByTestId('first-sync-dialog');
    await text(s.page.getByTestId('first-sync-description'), '1 node of your own content');
    await mock(s.page, 'reject', 'confirm_first_sync', 'The daemon refused: not bound.');
    await btn(dialog, 'Confirm and start syncing').click();
    await text(s.page.getByTestId('first-sync-error'), 'The daemon refused: not bound.');
    expect(await btn(dialog, 'Confirm and start syncing').isEnabled()).toBe(true);
    await shot(s.page, 'first-sync', 'Confirmation refused');
    await finish(s);
  });
});

describe('people', () => {
  test('the owner sees every control; add validates the address; remove and role change need their confirmation', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    await text(s.page.getByTestId('people-explanation'), ADD_EXPLANATION);
    const row = (email: string) => section.locator(`[data-testid=people-row][data-email="${email}"]`);
    expect(await section.locator('[data-testid=people-row]').count()).toBe(5);
    // The owner's own row offers nothing; the unclaimed person has no role control yet.
    expect(await row(OWNER).getByRole('button').count()).toBe(0);
    await text(row(OWNER), '(you)');
    // Layout (found by this simulation): "(you)" is set apart from the address, and the section
    // does not touch the card below it.
    const gap = await row(OWNER).evaluate((li: HTMLElement) => {
      const label = li.firstElementChild as HTMLElement;
      const you = label.querySelector('span') as HTMLElement;
      const range = document.createRange();
      range.setStart(label.firstChild!, 0);
      range.setEnd(label.firstChild!, label.firstChild!.textContent!.length);
      return you.getBoundingClientRect().left - range.getBoundingClientRect().right;
    });
    expect(gap).toBeGreaterThanOrEqual(3);
    const below = await section.evaluate((el: HTMLElement) => {
      const card = document.querySelector('[data-testid=sync-uninstall]') as HTMLElement;
      return card.getBoundingClientRect().top - el.getBoundingClientRect().bottom;
    });
    expect(below).toBeGreaterThanOrEqual(12);
    await text(row(NEWBIE), 'Added, not signed in yet');
    await text(row(NEWBIE), NOT_SIGNED_IN_NOTE);
    expect(await btn(row(NEWBIE), 'Make admin').count()).toBe(0);
    await text(row(GONE), 'Removed');
    await visible(btn(row(GONE), 'Add again'));
    await text(row(ADMIN), 'Admin');
    await visible(btn(row(ADMIN), 'Make member'));
    await visible(btn(row(MEMBER), 'Make admin'));
    // Layout (issue 622): the role and status columns start at the same x on every row, whether or
    // not the row has a second line of controls, and the controls end at the same right edge.
    const columns = await section.locator('[data-testid=people-row]').evaluateAll((rows: HTMLElement[]) =>
      rows.map((r) => {
        const left = (id: string) => Math.round((r.querySelector(`[data-testid=${id}]`) as HTMLElement).getBoundingClientRect().left);
        const actions = r.querySelector('[data-testid=people-row-actions]') as HTMLElement;
        return { role: left('people-row-role'), status: left('people-row-status'), actionsRight: Math.round(actions.getBoundingClientRect().right), hasControls: actions.children.length > 0 };
      })
    );
    expect(columns).toHaveLength(5);
    expect(new Set(columns.map((c) => c.role)).size).toBe(1);
    expect(new Set(columns.map((c) => c.status)).size).toBe(1);
    expect(new Set(columns.filter((c) => c.hasControls).map((c) => c.actionsRight)).size).toBe(1);
    await shot(s.page, 'people', 'Owner view');

    // Add: a bad address is refused here and never reaches the plugin.
    const email = s.page.locator('#people-email');
    await email.fill('not-an-address');
    await btn(section, 'Add person').click();
    await text(s.page.getByTestId('people-email-error'), INVALID_EMAIL);
    expect(await calls(s.page, 'add_person')).toHaveLength(0);
    await email.fill('  New.Hire@Acme.test ');
    await s.page.locator('#people-role').selectOption('tenant_admin');
    await btn(section, 'Add person').click();
    await text(s.page.getByTestId('people-notice'), 'new.hire@acme.test was added.');
    expect(await calls(s.page, 'add_person')).toEqual([{ command: 'add_person', args: { email: 'new.hire@acme.test', role: 'tenant_admin' } }]);
    await visible(row('new.hire@acme.test'));
    expect(await email.inputValue()).toBe('');
    await shot(s.page, 'people', 'Person added');

    // Remove: the confirmation comes first, Cancel does nothing, the plugin is called after Remove.
    await btn(row(MEMBER), 'Remove').click();
    await text(s.page.getByTestId('people-confirm-text'), removeConfirmation(MEMBER));
    expect(await calls(s.page, 'remove_person')).toHaveLength(0);
    await shot(s.page, 'people', 'Remove asks first');
    await btn(s.page.getByTestId('people-confirm'), 'Cancel').click();
    await gone(s.page.getByTestId('people-confirm'));
    expect(await calls(s.page, 'remove_person')).toHaveLength(0);
    await btn(row(MEMBER), 'Remove').click();
    await btn(s.page.getByTestId('people-confirm'), 'Remove').click();
    await text(s.page.getByTestId('people-notice'), `${MEMBER} was removed.`);
    expect(await calls(s.page, 'remove_person')).toEqual([{ command: 'remove_person', args: { email: MEMBER } }]);
    expect(await row(MEMBER).getAttribute('data-status')).toBe('removed');
    await shot(s.page, 'people', 'Person removed');

    // Role change: also confirmed first, keyed by the person id from the roster.
    await btn(row(ADMIN), 'Make member').click();
    await text(s.page.getByTestId('people-confirm-text'), roleConfirmation(ADMIN, 'member'));
    expect(await calls(s.page, 'set_person_role')).toHaveLength(0);
    await btn(s.page.getByTestId('people-confirm'), 'Change role').click();
    await text(s.page.getByTestId('people-notice'), `${ADMIN} is now a member.`);
    expect(await calls(s.page, 'set_person_role')).toEqual([{ command: 'set_person_role', args: { personId: 'p-admin', role: 'member' } }]);
    await finish(s);
  });

  test('Add again re-adds the removed person at once, in the role the row shows, and the role change is keyed by the id of that row', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    const row = (email: string) => section.locator(`[data-testid=people-row][data-email="${email}"]`);
    // The owner is a row of the list itself and offers nothing.
    expect(await section.locator('[data-testid=people-row]').first().getAttribute('data-role')).toBe('owner');
    await btn(row(GONE), 'Add again').click();
    await text(s.page.getByTestId('people-notice'), `${GONE} was added again.`);
    expect(await calls(s.page, 'add_person')).toEqual([{ command: 'add_person', args: { email: GONE, role: 'member' } }]);
    await text(row(GONE), 'Active, signed in');
    expect(await row(GONE).getAttribute('data-status')).toBe('active');
    // Signed in before, so the role control is offered at once, and it sends the id the list gave.
    await btn(row(GONE), 'Make admin').click();
    await btn(s.page.getByTestId('people-confirm'), 'Change role').click();
    await text(s.page.getByTestId('people-notice'), `${GONE} is now an admin.`);
    expect(await calls(s.page, 'set_person_role')).toEqual([{ command: 'set_person_role', args: { personId: 'p-gone', role: 'tenant_admin' } }]);
    await finish(s);
  });

  test('a person who signs in shows as active without reopening Settings, once the window gets focus', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    const row = (email: string) => section.locator(`[data-testid=people-row][data-email="${email}"]`);
    await text(row(NEWBIE), 'Added, not signed in yet');
    // The person signs in on their own device: the owner's list changes in the database only.
    await mock(s.page, 'seed', { people: peopleList.map((p) => (p.email === NEWBIE ? { ...p, claimed: true } : p)) });
    await s.page.evaluate(() => window.dispatchEvent(new Event('focus')));
    await text(row(NEWBIE), 'Active, signed in');
    await visible(btn(row(NEWBIE), 'Make admin'));
    await finish(s);
  });

  test('a role change the database refuses shows its own text and changes nothing', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    // The database turns it down (for instance the viewer's role changed since the list was read).
    await mock(s.page, 'reject', 'set_person_role', 'permission denied: only the owner can change roles');
    await btn(section.locator(`[data-email="${MEMBER}"]`), 'Make admin').click();
    await btn(s.page.getByTestId('people-confirm'), 'Change role').click();
    await text(s.page.getByTestId('people-error'), 'permission denied: only the owner can change roles');
    expect(await section.locator(`[data-email="${MEMBER}"]`).getAttribute('data-role')).toBe('member');
    await shot(s.page, 'people', 'Role change refused by the database');
    await finish(s);
  });

  test('an admin cannot change roles, add admins or touch other admins; a member sees no People section', async () => {
    const s = await open();
    await connectAs(s, ADMIN, 'tenant_admin');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    expect(await section.getAttribute('data-viewer')).toBe('tenant_admin');
    await visible(section.locator(`[data-email="${MEMBER}"]`));
    expect(await section.getByRole('button', { name: /Make (admin|member)/ }).count()).toBe(0);
    // Only the member role is offered when adding: there is no role select at all.
    expect(await s.page.getByTestId('people-role-select').count()).toBe(0);
    const row = (email: string) => section.locator(`[data-testid=people-row][data-email="${email}"]`);
    expect(await row(OWNER).getByRole('button').count()).toBe(0);
    expect(await row(ADMIN).getByRole('button').count()).toBe(0);
    await visible(btn(row(MEMBER), 'Remove'));
    expect(await calls(s.page, 'set_person_role')).toHaveLength(0);
    await shot(s.page, 'people', 'Admin view, no role controls');
    await finish(s);

    const m = await open();
    await connectAs(m, MEMBER, 'member');
    await text(m.page.getByTestId('account-status'), 'Connected');
    // The roster read has finished once the card names the role; only then is "absent" meaningful.
    await text(m.page.getByTestId('account-role'), 'Member');
    await m.page.waitForFunction(() => (window as any).__mock.calls().some((c: any) => c.command === 'list_tenant_members'));
    expect(await m.page.getByTestId('people-section').count()).toBe(0);
    // A plain member never asks for the list.
    expect(await calls(m.page, 'list_people')).toHaveLength(0);
    await shot(m.page, 'people', 'Member view, no People section');
    await finish(m);
  });

  test('while an action is in flight every People control is disabled', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    await mock(s.page, 'hold', 'add_person');
    await s.page.locator('#people-email').fill('slow@acme.test');
    await btn(section, 'Add person').click();
    await s.page.waitForFunction(() => (window as any).__mock.calls().some((c: any) => c.command === 'add_person'));
    expect(await btn(section, 'Add person').isDisabled()).toBe(true);
    expect(await s.page.locator('#people-email').isDisabled()).toBe(true);
    for (const b of await section.locator('[data-testid=people-row] button').all()) expect(await b.isDisabled()).toBe(true);
    await mock(s.page, 'release', 'add_person');
    await text(s.page.getByTestId('people-notice'), 'slow@acme.test was added.');
    await finish(s);
  });
});

describe('changes saved on this device', () => {
  const saved = (over: Record<string, unknown>) => ({
    intent_id: 'i1', kind: 'add_person', target_address: 'x@acme.test', target_person_id: '', role: 'member', state: 'pending', attempts: 0, retries: 0, last_error_kind: '',
    result_outcome: '', result_http_status: 0, result_code: '', result_hint: '', result_message: '', created_at_ms: 1, finished_at_ms: 0, next_attempt_at_ms: 0, result_shown: false, ...over
  });

  test('a saved removal says the person still has access; cancel, send anyway and dismiss work; unbind says what it discards', async () => {
    const s = await open();
    await mock(s.page, 'seed', {
      intents: [
        saved({ intent_id: 'rm', kind: 'remove_person', target_address: MEMBER, created_at_ms: 1 }),
        saved({ intent_id: 'held', target_address: 'late@acme.test', state: 'needs_confirmation', last_error_kind: 'too_old', created_at_ms: 2 }),
        saved({ intent_id: 'no', target_address: 'nope@acme.test', state: 'refused', result_hint: 'access_refused', result_message: 'permission denied', finished_at_ms: 3, created_at_ms: 3 })
      ]
    });
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    const changes = section.getByTestId('people-changes');
    await text(changes, 'Remove mia@acme.test');
    await text(changes, 'mia@acme.test still has access until this is sent.');
    await text(changes, 'waited more than 7 days');
    await text(changes, 'Not sent: you no longer have permission to do this.');
    const row = (email: string) => section.locator(`[data-testid=people-row][data-email="${email}"]`);
    await text(row(MEMBER), 'Removal not sent yet: this person still has access.');
    expect(await btn(row(MEMBER), 'Remove').isDisabled()).toBe(true);
    await shot(s.page, 'people-queue', 'Saved changes');

    const line = (id: string) => changes.locator('[data-testid=people-change]', { hasText: id });
    await btn(line('Remove mia@acme.test'), 'Cancel change').click();
    await text(line('Remove mia@acme.test'), 'Cancelled. Nothing was sent.');
    await gone(row(MEMBER).getByTestId('people-row-pending'));
    await btn(line('late@acme.test'), 'Send anyway').click();
    await text(line('late@acme.test'), 'Waiting to be sent.');
    await text(line('late@acme.test'), 'late@acme.test is not in the workspace yet.');
    await text(row('late@acme.test'), 'Not in the workspace yet');
    await btn(line('nope@acme.test'), 'Dismiss').click();
    await gone(line('nope@acme.test'));

    await btn(s.page.getByTestId('sync-account-card'), 'Sign out and unbind').click();
    await text(s.page.getByTestId('unbind-unsent'), '1 change to the workspace has not been sent. Unbinding discards it: it will never be sent.');
    await shot(s.page, 'people-queue', 'Unbind warning');
    await finish(s);
  });

  test('with the workspace unreachable the last good list is shown with its age, and the unbind warning is absent with nothing saved', async () => {
    const s = await open();
    await mock(s.page, 'seed', { cached: { people: { read_at_ms: 1_700_000_000_000, rows: peopleList }, roster: { read_at_ms: 1_700_000_060_000, rows: roster } } });
    await mock(s.page, 'reject', 'list_tenant_members', 'list_tenant_members: connection refused');
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('people-section');
    await visible(section);
    await text(section.getByTestId('people-offline'), 'The workspace could not be reached. This list is as of');
    await text(section.getByTestId('people-offline'), 'not in effect until then');
    await visible(section.locator(`[data-testid=people-row][data-email="${MEMBER}"]`));
    await visible(btn(section, 'Add person'));
    await shot(s.page, 'people-queue', 'Offline list');
    await btn(s.page.getByTestId('sync-account-card'), 'Sign out and unbind').click();
    await visible(s.page.getByTestId('unbind-confirm'));
    expect(await s.page.getByTestId('unbind-unsent').count()).toBe(0);
    await finish(s);
  });
});

describe('workspace states', () => {
  test('the removed and suspended notices follow the typed reason, whatever the daemon words its text', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    // Reworded text with the reason: the app still knows which stop it is.
    const notice = s.page.getByTestId('workspace-notice');
    await status(s.page, { state_name: 'EVICTED', detail: 'Reworded: you are out.', reason_name: 'REMOVED' });
    await text(notice, 'Reworded: you are out.');
    expect(await notice.getAttribute('data-kind')).toBe('removed');
    await status(s.page, { state_name: 'SUBSCRIPTION_EXPIRED', detail: 'Reworded: paused.', reason_name: 'SUSPENDED' });
    await text(notice, 'Reworded: paused.');
    expect(await notice.getAttribute('data-kind')).toBe('suspended');
    // The documented removed text with no reason is not a removal.
    await status(s.page, { state_name: 'EVICTED', detail: REMOVED_MESSAGE });
    await gone(notice);
    await finish(s);
  });

  test('a conflict becomes one merged toast that can be dismissed and hides itself', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const toast = s.page.getByTestId('conflict-toast');
    expect(await toast.count()).toBe(0);
    await mock(s.page, 'emitConflict', { node_id: 'n1', cause: 'OCC', detected_at: '2026-10-09T10:00:00Z' });
    await text(toast, CONFLICT_TEXT);
    await shot(s.page, 'conflict', 'One conflict');
    await mock(s.page, 'emitConflict', { node_id: 'n2', cause: 'OCC', detected_at: '2026-10-09T10:00:01Z' });
    await mock(s.page, 'emitConflict', { node_id: 'n3', cause: 'DELETE_WINS', detected_at: '2026-10-09T10:00:02Z' });
    await text(toast, CONFLICT_TEXT_MANY(2));
    await text(toast, DELETED_TEXT);
    expect(await s.page.getByTestId('conflict-toast').count()).toBe(1);
    await shot(s.page, 'conflict', 'Burst merged into one toast');
    await btn(toast, 'Dismiss').click();
    await gone(toast);
    await finish(s);
  });

  test('notes saved at removal show their own line with the count and the place', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const toast = s.page.getByTestId('conflict-toast');
    await mock(s.page, 'emitConflict', { node_id: 'u1', cause: 'UNSYNCED_AT_REMOVAL', detected_at: '2026-10-09T10:00:00Z' });
    await mock(s.page, 'emitConflict', { node_id: 'u2', cause: 'UNSYNCED_AT_REMOVAL', detected_at: '2026-10-09T10:00:01Z' });
    await text(toast, UNSYNCED_TEXT_MANY(2));
    await text(toast, 'They are saved on this device.');
    expect(await s.page.getByTestId('conflict-toast').count()).toBe(1);
    await shot(s.page, 'conflict', 'Notes saved at removal');
    await finish(s);
  });

  test('the conflict toast hides itself after its burst has been quiet', async () => {
    const context = await browser.newContext({ viewport: { width: 1100, height: 900 } });
    const page = await context.newPage();
    await page.clock.install();
    await page.addInitScript((key) => localStorage.setItem(key, '1'), FIRST_LAUNCH_SEEN_KEY);
    await page.goto(server.url);
    await page.waitForSelector('body[data-ready="true"]');
    await mock(page, 'emitConflict', { node_id: 'n1', cause: 'RLS', detected_at: 'x' });
    await visible(page.getByTestId('conflict-toast'));
    await page.clock.fastForward(9000);
    await gone(page.getByTestId('conflict-toast'));
    await context.close();
  });

  test('suspended: a dismissible notice, the card says Suspended, and it clears when the workspace is active', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    await visible(s.page.getByTestId('people-section'));
    await status(s.page, { state_name: 'SUBSCRIPTION_EXPIRED', detail: SUSPENDED_MESSAGE, reason_name: 'SUSPENDED' });
    const notice = s.page.getByTestId('workspace-notice');
    await text(s.page.getByTestId('workspace-notice-message'), SUSPENDED_MESSAGE);
    await text(s.page.getByTestId('workspace-notice-note'), SUSPENDED_NOTE);
    expect(await notice.getAttribute('data-kind')).toBe('suspended');
    await text(s.page.getByTestId('account-status'), 'Suspended');
    await gone(s.page.getByTestId('people-section'));
    await shot(s.page, 'suspended', 'Notice and card');
    await btn(notice, 'Dismiss').click();
    await gone(notice);
    await text(s.page.getByTestId('account-status'), 'Suspended');
    await status(s.page, { state_name: 'CONNECTED', detail: '' });
    await text(s.page.getByTestId('account-status'), 'Connected');
    expect(await notice.count()).toBe(0);
    await finish(s);
  });

  test('removed: the notice says so, the card offers the unbind only after a confirmation', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    await visible(s.page.getByTestId('people-section'));
    await status(s.page, { state_name: 'EVICTED', detail: REMOVED_MESSAGE, reason_name: 'REMOVED' });
    const notice = s.page.getByTestId('workspace-notice');
    await text(s.page.getByTestId('workspace-notice-message'), REMOVED_MESSAGE);
    await text(s.page.getByTestId('workspace-notice-note'), REMOVED_NOTE);
    expect(await notice.getAttribute('data-kind')).toBe('removed');
    await text(s.page.getByTestId('account-status'), 'Removed from the workspace');
    await gone(s.page.getByTestId('people-section'));
    await shot(s.page, 'removed', 'Notice and card');

    const card = s.page.getByTestId('sync-account-card');
    await btn(card, 'Sign out and unbind').click();
    await text(s.page.getByTestId('unbind-confirm-text'), 'This disconnects this database from the workspace.');
    expect(await calls(s.page, 'sign_out_and_unbind')).toHaveLength(0);
    await shot(s.page, 'removed', 'Unbind asks first');
    await btn(card, 'Cancel').click();
    expect(await calls(s.page, 'sign_out_and_unbind')).toHaveLength(0);
    await btn(card, 'Sign out and unbind').click();
    await btn(card.getByRole('group'), 'Sign out and unbind').click();
    await visible(s.page.getByTestId('account-signed-out'));
    expect(await calls(s.page, 'sign_out_and_unbind')).toHaveLength(1);
    expect(await notice.count()).toBe(0);
    await finish(s);
  });

  test('removed: the notice asks the same confirmation as the card before it unbinds (issue 623)', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    await status(s.page, { state_name: 'EVICTED', detail: REMOVED_MESSAGE, reason_name: 'REMOVED' });
    const notice = s.page.getByTestId('workspace-notice');
    await visible(notice);
    // One click does not call the plugin: it asks, in the card's words, and focus moves to the question.
    await btn(notice, 'Sign out and unbind').click();
    const confirm = notice.getByTestId('unbind-confirm');
    await text(confirm.getByTestId('unbind-confirm-text'), UNBIND_CONFIRM_TEXT);
    expect(await calls(s.page, 'sign_out_and_unbind')).toHaveLength(0);
    expect(await s.page.evaluate(() => document.activeElement?.getAttribute('data-testid'))).toBe('unbind-confirm');
    await shot(s.page, 'removed', 'Notice unbind asks first');
    await btn(confirm, 'Cancel').click();
    await gone(confirm);
    expect(await calls(s.page, 'sign_out_and_unbind')).toHaveLength(0);
    await visible(btn(notice, 'Sign out and unbind'));
    await btn(notice, 'Sign out and unbind').click();
    await btn(notice.getByRole('group'), 'Sign out and unbind').click();
    await visible(s.page.getByTestId('account-signed-out'));
    expect(await calls(s.page, 'sign_out_and_unbind')).toHaveLength(1);
    expect(await notice.count()).toBe(0);
    await finish(s);
  });

  test('removed or suspended: the card drops the role and does not repeat the notice message (issue 623)', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    await text(s.page.getByTestId('account-role'), 'Owner');
    for (const [state, message] of [['SUBSCRIPTION_EXPIRED', SUSPENDED_MESSAGE], ['EVICTED', REMOVED_MESSAGE]] as const) {
      await status(s.page, { state_name: state, detail: message, reason_name: state === 'EVICTED' ? 'REMOVED' : 'SUSPENDED' });
      await visible(s.page.getByTestId('workspace-notice'));
      await text(s.page.getByTestId('account-workspace'), 'Acme Inc');
      expect(await s.page.getByTestId('account-role').count()).toBe(0);
      expect(await s.page.getByTestId('account-stopped-message').count()).toBe(0);
      // The message is on the page once: in the notice.
      expect(await s.page.getByText(message, { exact: true }).count()).toBe(1);
      await status(s.page, { state_name: 'CONNECTED', detail: '' });
      await text(s.page.getByTestId('account-role'), 'Owner');
    }
    await finish(s);
  });

  test('a daemon that does not answer shows the card as unavailable and says the local database works', async () => {
    const context = await browser.newContext({ viewport: { width: 1100, height: 900 } });
    const page = await context.newPage();
    await page.addInitScript((key) => localStorage.setItem(key, '1'), FIRST_LAUNCH_SEEN_KEY);
    await page.addInitScript(() => {
      (window as any).__mockPreset = { reject: { current_status: 'connection refused' } };
    });
    await page.goto(server.url);
    await page.waitForSelector('body[data-ready="true"]');
    await text(page.getByTestId('account-unavailable'), SYNC_UNAVAILABLE_TEXT);
    await text(page.getByTestId('account-unavailable-detail'), 'connection refused');
    // Never a dead end: Sign in and Try again are there and enabled.
    const card = page.getByTestId('sync-account-card');
    expect(await btn(card, 'Sign in').isEnabled()).toBe(true);
    expect(await btn(card, 'Try again').isEnabled()).toBe(true);
    await shot(page, 'unavailable', 'Daemon not responding');
    await context.close();
  });

  test('the first launch: the UI is up before core connects the plugin to the daemon, and recovers by itself', async () => {
    // Core runs the plugin's connect only after its daemon start attempt (model copy, daemon start,
    // first skill install): the Sync UI mounts first and every command answers NO_LINK.
    const s = await open({ seen: false, preset: { linkLater: true } });
    const card = s.page.getByTestId('sync-account-card');
    await text(s.page.getByTestId('account-unavailable'), SYNC_UNAVAILABLE_TEXT);
    await text(s.page.getByTestId('account-unavailable-detail'), 'the Sync daemon is not connected yet');
    expect(await s.page.getByTestId('first-launch-prompt').count()).toBe(0);
    await shot(s.page, 'first-launch', 'Before the daemon is connected');
    // Sign in now says what is missing and starts nothing.
    await btn(card, 'Sign in').click();
    await text(s.page.getByTestId('account-service-note'), SIGN_IN_NEEDS_SERVICE);
    expect(await calls(s.page, 'sign_in')).toHaveLength(0);

    await mock(s.page, 'link');

    // The kept subscription starts: the prompt opens and the card offers Sign in, with no reload.
    const prompt = s.page.getByTestId('first-launch-prompt');
    await text(prompt, 'Sign in to sync');
    await btn(prompt, 'Not now').click();
    await gone(prompt);
    await text(s.page.getByTestId('account-signed-out'), 'Not signed in. Your local database is in use.');
    // The note about the service went with the unavailable view.
    expect(await s.page.getByTestId('account-service-note').count()).toBe(0);
    await btn(card, 'Sign in').click();
    expect(await calls(s.page, 'sign_in')).toHaveLength(1);
    await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    await shot(s.page, 'first-launch', 'After the daemon is connected');
    await finish(s);
  });

  test('Try again on the unavailable card reads the status again', async () => {
    const s = await open({ preset: { reject: { current_status: 'connection refused' } } });
    const card = s.page.getByTestId('sync-account-card');
    await text(s.page.getByTestId('account-unavailable'), SYNC_UNAVAILABLE_TEXT);
    const reads = (await calls(s.page, 'current_status')).length;
    await btn(card, 'Try again').click();
    await s.page.waitForFunction((n) => (window as any).__mock.calls().filter((c: any) => c.command === 'current_status').length > n, reads, { timeout: T });
    await text(s.page.getByTestId('account-unavailable-detail'), 'connection refused');
    // The daemon answers again; nothing changed in it, so no event comes: only the read shows it.
    await mock(s.page, 'reject', 'current_status', null);
    await btn(card, 'Try again').click();
    await text(s.page.getByTestId('account-signed-out'), 'Not signed in. Your local database is in use.');
    expect(await btn(card, 'Sign in').isEnabled()).toBe(true);
    await finish(s);
  });
});

describe('uninstall', () => {
  test('nothing is removed before the confirmation; Cancel changes nothing; Uninstall runs once and reports', async () => {
    const s = await open();
    const card = s.page.getByTestId('sync-uninstall');
    await text(card, 'Remove NodeSpace Sync');
    await btn(card, 'Uninstall NodeSpace Sync...').click();
    const confirm = s.page.getByTestId('uninstall-confirm');
    await text(confirm, 'Uninstall NodeSpace Sync?');
    await text(s.page.getByTestId('uninstall-removes'), 'Your saved sign-ins for every workspace');
    await text(s.page.getByTestId('uninstall-keeps'), '~/.nodespace');
    await text(s.page.getByTestId('uninstall-database-note'), 'cannot be opened by the free NodeSpace');
    await text(confirm, 'macOS asks for your administrator password.');
    expect(await calls(s.page, 'uninstall_sync')).toHaveLength(0);
    await shot(s.page, 'uninstall', 'Confirmation');
    await btn(confirm, 'Cancel').click();
    await gone(confirm);
    expect(await calls(s.page, 'uninstall_sync')).toHaveLength(0);

    await btn(card, 'Uninstall NodeSpace Sync...').click();
    await mock(s.page, 'hold', 'uninstall_sync');
    await btn(confirm, 'Uninstall').click();
    await s.page.waitForFunction(() => (window as any).__mock.calls().some((c: any) => c.command === 'uninstall_sync'));
    expect(await btn(confirm, 'Uninstall').isDisabled()).toBe(true);
    expect(await btn(confirm, 'Cancel').isDisabled()).toBe(true);
    await shot(s.page, 'uninstall', 'Running');
    await mock(s.page, 'release', 'uninstall_sync');
    await text(s.page.getByTestId('uninstall-done'), UNINSTALL_DONE_TEXT);
    expect(await calls(s.page, 'uninstall_sync')).toHaveLength(1);
    expect(await btn(card, 'Uninstall NodeSpace Sync...').count()).toBe(0);
    await shot(s.page, 'uninstall', 'Done');
    await finish(s);
  });

  test('a cancelled password prompt, nothing to remove and a failure each read plainly', async () => {
    const cases: [Record<string, unknown>, string, string][] = [
      [{ outcome: 'cancelled', signed_out: true, sign_out_error: null, detail: '' }, 'uninstall-cancelled', UNINSTALL_CANCELLED_TEXT],
      [{ outcome: 'nothing_to_remove', signed_out: false, sign_out_error: null, detail: '' }, 'uninstall-nothing', UNINSTALL_NOTHING_TEXT],
      [{ outcome: 'failed', signed_out: true, sign_out_error: null, detail: 'The removal script exited with status 1.' }, 'uninstall-failed', 'The removal script exited with status 1.']
    ];
    for (const [report, id, expected] of cases) {
      const s = await open();
      await mock(s.page, 'seed', { uninstall: report });
      await btn(s.page.getByTestId('sync-uninstall'), 'Uninstall NodeSpace Sync...').click();
      await btn(s.page.getByTestId('uninstall-confirm'), 'Uninstall').click();
      await text(s.page.getByTestId(id), expected);
      // Anything but a completed removal leaves the command available.
      await visible(btn(s.page.getByTestId('sync-uninstall'), 'Uninstall NodeSpace Sync...'));
      await shot(s.page, 'uninstall', String(report.outcome));
      await finish(s);
    }
  });
});

describe('Sync AI chats', () => {
  const setCalls = (page: Page) => calls(page, 'set_chat_sync');

  test('off by default; Turn on shows the count and needs the confirmation; Cancel sends nothing; confirming turns it on; Turn off turns it off again', async () => {
    const s = await open();
    // Signed out: the daemon refuses to read the setting, so the section is not shown; it appears when the sign-in finishes.
    expect(await s.page.getByTestId('chat-sync').count()).toBe(0);
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('chat-sync');
    await visible(section);
    expect(await section.getAttribute('data-value')).toBe('off');
    await text(s.page.getByTestId('chat-sync-text'), CHAT_SYNC_OFF_TEXT);
    await shot(s.page, 'chat-sync', 'Off by default');

    await btn(section, 'Turn on').click();
    const confirm = s.page.getByTestId('chat-sync-confirm');
    await text(s.page.getByTestId('chat-sync-upload'), '3 chats on this Mac will be uploaded to your private collection in Acme Inc');
    expect(await setCalls(s.page)).toHaveLength(0);
    await shot(s.page, 'chat-sync', 'Confirmation with the count');

    await btn(confirm, 'Cancel').click();
    await gone(confirm);
    expect(await setCalls(s.page)).toHaveLength(0);
    expect(await section.getAttribute('data-value')).toBe('off');

    await btn(section, 'Turn on').click();
    await btn(confirm, 'Upload and turn on').click();
    await s.page.waitForFunction(() => document.querySelector('[data-testid=chat-sync]')?.getAttribute('data-value') === 'on');
    // The number the person was shown is the number sent.
    expect(await setCalls(s.page)).toEqual([{ command: 'set_chat_sync', args: { enabled: true, confirmedUploadCount: 3 } }]);
    await text(s.page.getByTestId('chat-sync-text'), 'only you can read them');
    await text(section, CHAT_SYNC_OFF_NOTE);
    await shot(s.page, 'chat-sync', 'On');

    await btn(section, 'Turn off').click();
    await s.page.waitForFunction(() => document.querySelector('[data-testid=chat-sync]')?.getAttribute('data-value') === 'off');
    expect((await setCalls(s.page)).at(-1)).toEqual({ command: 'set_chat_sync', args: { enabled: false, confirmedUploadCount: 0 } });
    await text(s.page.getByTestId('chat-sync-text'), CHAT_SYNC_OFF_TEXT);
    await shot(s.page, 'chat-sync', 'Off again');
    await finish(s);
  });

  test('a removed or suspended member sees no Sync AI chats card (and no Turn on); it is back when they are admitted again', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    await visible(s.page.getByTestId('chat-sync'));
    for (const [state, reason] of [['EVICTED', 'REMOVED'], ['SUBSCRIPTION_EXPIRED', 'SUSPENDED']] as const) {
      await status(s.page, { state_name: state, detail: state === 'EVICTED' ? REMOVED_MESSAGE : SUSPENDED_MESSAGE, reason_name: reason });
      await gone(s.page.getByTestId('chat-sync'));
      expect(await s.page.getByRole('button', { name: 'Turn on' }).count()).toBe(0);
      await status(s.page, { state_name: 'CONNECTED', detail: '', reason_name: 'REASON_UNSPECIFIED' });
      await visible(s.page.getByTestId('chat-sync'));
    }
    await finish(s);
  });

  test('the daemon refuses a stale count: the dialog shows its message and the setting stays off', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const section = s.page.getByTestId('chat-sync');
    await visible(section);
    await btn(section, 'Turn on').click();
    await text(s.page.getByTestId('chat-sync-upload'), '3 chats');
    // A chat is made on this Mac after the person saw the number.
    await mock(s.page, 'seed', { chatSync: { upload_count: 4 } });
    await btn(s.page.getByTestId('chat-sync-confirm'), 'Upload and turn on').click();
    await text(s.page.getByTestId('chat-sync-failed'), 'confirm the upload of 4 chats before turning on Sync AI chats');
    expect(await section.getAttribute('data-value')).toBe('off');
    await shot(s.page, 'chat-sync', 'Refused stale count');
    await finish(s);
  });
});

describe("next to core's first-launch wizard", () => {
  // Core's real OnboardingWizard and ThemeProvider at the pin (wizard-shell.svelte), with the Sync
  // modal chrome in the shell's modal slot, as app-shell.svelte renders them. Clicks go to screen
  // coordinates (page.mouse), as a person's do, so a control covered or locked by another layer
  // is not clicked through Playwright's own targeting.
  const wizard = (page: Page) => page.locator('.onboarding-dialog');
  const heading = (page: Page) => wizard(page).locator('h2');
  const prompt = (page: Page) => page.getByTestId('first-launch-prompt');
  const seenFlag = (page: Page) => page.evaluate((key) => localStorage.getItem(key), FIRST_LAUNCH_SEEN_KEY);
  const bodyPointerEvents = (page: Page) => page.evaluate(() => getComputedStyle(document.body).pointerEvents);
  const pageClicks = (page: Page) => page.evaluate(() => (window as any).__shell.pageClicks() as number);
  const SETUP = 'Add NodeSpace to your terminal?';
  const DONE = "You're all set!";

  /** What a click at the centre of `target` would land on: the target itself (or inside it), or what covers it. */
  async function hitTest(target: Locator): Promise<{ hits: boolean; covering: string }> {
    return target.evaluate((el: HTMLElement) => {
      const box = el.getBoundingClientRect();
      const top = document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2);
      const covering = top ? `${top.tagName.toLowerCase()}[${top.getAttribute('data-slot') ?? top.getAttribute('data-testid') ?? top.className}]` : 'nothing';
      return { hits: !!top && (top === el || el.contains(top)), covering };
    });
  }

  /** A person's click at the centre of `target`. */
  async function clickAt(page: Page, target: Locator) {
    const box = await target.boundingBox();
    if (!box) throw new Error('the target has no box on the screen');
    await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2);
  }

  /** The wizard is usable: nothing locks or covers its Next, and clicking it advances the wizard. */
  async function wizardAdvances(page: Page) {
    await text(heading(page), SETUP);
    expect(await bodyPointerEvents(page)).not.toBe('none');
    const next = btn(wizard(page), 'Next');
    expect(await hitTest(next)).toMatchObject({ hits: true });
    await clickAt(page, next);
    await text(heading(page), DONE);
  }

  /** The signed-out report reaches the page and the prompt has had time to open, if it is going to. */
  const settle = (page: Page) => page.waitForTimeout(500);

  test('the sign-in prompt waits while the wizard is open; the wizard works; the prompt opens after it', async () => {
    const s = await open({ seen: false, query: '?shell&wizard' });
    await settle(s.page);
    expect(await prompt(s.page).count()).toBe(0);
    await shot(s.page, 'first-launch-wizard', 'Wizard alone, the prompt waits');
    await wizardAdvances(s.page);
    expect(await seenFlag(s.page)).toBeNull();

    await clickAt(s.page, btn(wizard(s.page), 'Open NodeSpace'));
    await gone(wizard(s.page));
    await text(prompt(s.page), 'Sign in to sync');
    await shot(s.page, 'first-launch-wizard', 'After the wizard, the prompt');
    await expectConsentFocus(s.page, prompt(s.page), 'Not now', 'Sign in');
    // Alone, it is modal: the page behind takes no click.
    expect(await bodyPointerEvents(s.page)).toBe('none');
    expect(await hitTest(s.page.getByTestId('shell-page-button'))).toMatchObject({ hits: false });
    expect(await pageClicks(s.page)).toBe(0);
    await clickAt(s.page, btn(prompt(s.page), 'Not now'));
    await gone(prompt(s.page));
    expect(await seenFlag(s.page)).toBe('1');
    expect(await calls(s.page, 'sign_in')).toHaveLength(0);
    await finish(s);
  }, 30_000);

  test("the wizard first, the daemon's signed-out report two seconds later: the wizard stays usable", async () => {
    const s = await open({ seen: false, query: '?shell&wizard', preset: { reject: { current_status: 'the Sync daemon is not connected yet' } } });
    await settle(s.page);
    await s.page.waitForTimeout(2000);
    await status(s.page, { state_name: 'AUTH_REQUIRED', user_email: '', detail: '' });
    await settle(s.page);
    expect(await prompt(s.page).count()).toBe(0);
    await wizardAdvances(s.page);
    // Escape reaches the wizard (its own close), not a prompt hidden behind it; then the prompt opens.
    await s.page.keyboard.press('Escape');
    await gone(wizard(s.page));
    await text(prompt(s.page), 'Sign in to sync');
    expect(await seenFlag(s.page)).toBeNull();
    await finish(s);
  }, 30_000);

  test('the wizard opening over the prompt: the prompt steps aside unanswered, focus moves to the wizard, the prompt comes back', async () => {
    // A control on the page has focus when the prompt opens: on closing, core's dialog would hand
    // focus back to it, behind the wizard, where the wizard's Escape and Tab no longer reach.
    const s = await open({ seen: false, query: '?shell', preset: { reject: { current_status: 'the Sync daemon is not connected yet' } } });
    await s.page.getByTestId('shell-page-button').focus();
    await status(s.page, { state_name: 'AUTH_REQUIRED', user_email: '', detail: '' });
    await text(prompt(s.page), 'Sign in to sync');
    expect(await bodyPointerEvents(s.page)).toBe('none');

    await s.page.evaluate(() => (window as any).__shell.openWizard());
    await gone(prompt(s.page));
    expect(await seenFlag(s.page)).toBeNull();
    // The prompt's page lock is released once its closing animation ends.
    await s.page.waitForFunction(() => getComputedStyle(document.body).pointerEvents !== 'none', null, { timeout: T });
    // After that animation core's dialog restores focus; it must stay in the wizard.
    await s.page.waitForTimeout(400);
    expect(await s.page.evaluate(() => !!document.activeElement?.closest('.onboarding-dialog'))).toBe(true);
    await shot(s.page, 'first-launch-wizard', 'Wizard opened over the prompt');
    await wizardAdvances(s.page);

    // Escape reaches the wizard: focus is still in it.
    await s.page.keyboard.press('Escape');
    await gone(wizard(s.page));
    await text(prompt(s.page), 'Sign in to sync');
    await expectConsentFocus(s.page, prompt(s.page), 'Not now', 'Sign in');
    await finish(s);
  }, 30_000);

  test('the first-sync confirmation waits for the wizard as well, and is a modal consent gate when alone', async () => {
    // A control on the page has focus before the wizard opens, so it has focus again when the wizard
    // closes and the confirmation opens: on stepping aside, core's dialog would hand focus back to it.
    const s = await open({ query: '?shell' });
    await s.page.getByTestId('shell-page-button').focus();
    await s.page.evaluate(() => (window as any).__shell.openWizard());
    await connectAs(s, OWNER, 'owner');
    await status(s.page, { state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION', user_email: OWNER, detail: '', first_sync: { workspace_name: 'Acme Inc', node_count: 12 } });
    const dialog = s.page.getByTestId('first-sync-dialog');
    await settle(s.page);
    expect(await dialog.count()).toBe(0);
    await wizardAdvances(s.page);
    await clickAt(s.page, btn(wizard(s.page), 'Open NodeSpace'));
    await gone(wizard(s.page));
    await text(dialog, FIRST_SYNC_TITLE);
    await expectConsentFocus(s.page, dialog, 'Not now', 'Confirm and start syncing');
    // Alone, it is modal: the page behind takes no click and nothing is confirmed by one.
    expect(await bodyPointerEvents(s.page)).toBe('none');
    expect(await hitTest(s.page.getByTestId('shell-page-button'))).toMatchObject({ hits: false });

    // The wizard (the identity nudge, say) opening over it: it steps aside, still unanswered, and returns.
    await s.page.evaluate(() => (window as any).__shell.openWizard());
    await gone(dialog);
    await text(s.page.getByTestId('account-status'), 'Waiting for you to confirm the first sync');
    await s.page.waitForFunction(() => getComputedStyle(document.body).pointerEvents !== 'none', null, { timeout: T });
    // After its closing animation core's dialog would hand focus back to the page; it stays in the wizard.
    await s.page.waitForTimeout(400);
    expect(await s.page.evaluate(() => !!document.activeElement?.closest('.onboarding-dialog'))).toBe(true);
    await s.page.keyboard.press('Escape');
    await gone(wizard(s.page));
    await text(dialog, FIRST_SYNC_TITLE);
    await clickAt(s.page, btn(dialog, 'Confirm and start syncing'));
    await gone(dialog);
    expect(await calls(s.page, 'confirm_first_sync')).toHaveLength(1);
    expect(await pageClicks(s.page)).toBe(0);
    await finish(s);
  }, 30_000);

  test('the two Sync dialogs: one at a time, and a sign-in prompt still waiting is dropped once signed in', async () => {
    // One at a time: the prompt is up when the first-sync confirmation is asked for; it waits its turn.
    const s = await open({ seen: false, query: '?shell' });
    await text(prompt(s.page), 'Sign in to sync');
    await status(s.page, { state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION', user_email: OWNER, detail: '', first_sync: { workspace_name: 'Acme Inc', node_count: 3 } });
    const dialog = s.page.getByTestId('first-sync-dialog');
    await settle(s.page);
    expect(await dialog.count()).toBe(0);
    await clickAt(s.page, btn(prompt(s.page), 'Not now'));
    await gone(prompt(s.page));
    await text(dialog, FIRST_SYNC_TITLE);
    await finish(s);

    // Waiting behind the wizard: the person is signed in before it ends, so only the confirmation shows.
    const w = await open({ seen: false, query: '?shell&wizard' });
    await settle(w.page);
    await status(w.page, { state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION', user_email: OWNER, detail: '', first_sync: { workspace_name: 'Acme Inc', node_count: 3 } });
    await settle(w.page);
    expect(await prompt(w.page).count()).toBe(0);
    expect(await w.page.getByTestId('first-sync-dialog').count()).toBe(0);
    await w.page.keyboard.press('Escape');
    await gone(wizard(w.page));
    await text(w.page.getByTestId('first-sync-dialog'), FIRST_SYNC_TITLE);
    await settle(w.page);
    expect(await prompt(w.page).count()).toBe(0);
    await finish(w);
  }, 30_000);
});

describe('collaboration: the lock, the roster and Open to everyone', () => {
  const TREE = '?tree=c-plans:Plans,c-notes:Notes,c-diary:Diary,c-open:Open%20notes,c-orphan:Orphan';
  const collections = [
    // Mia is its admin; Adam an Editor; Olivia a Viewer.
    { id: 'c-plans', creator: 'p-member', members: [{ person_id: 'p-member', permission: 'admin' }, { person_id: 'p-admin', permission: 'modify' }, { person_id: 'p-owner', permission: 'readOnly' }] },
    // Mia is only an Editor here.
    { id: 'c-notes', creator: 'p-admin', members: [{ person_id: 'p-admin', permission: 'admin' }, { person_id: 'p-member', permission: 'modify' }] },
    { id: 'c-diary', creator: 'p-member', isPrivate: true, members: [{ person_id: 'p-member', permission: 'admin' }] },
    // Open: nobody is a member; Adam created it.
    { id: 'c-open', creator: 'p-admin', members: [] },
    // Its only admin was removed from the workspace: no active admin, so the owner is the backstop.
    { id: 'c-orphan', creator: 'p-gone', members: [{ person_id: 'p-gone', permission: 'admin' }, { person_id: 'p-member', permission: 'modify' }] }
  ];
  const locks = (page: Page) => page.locator('[data-testid=collection-lock]');
  const lockOf = (page: Page, id: string) => page.locator(`[data-collection="${id}"] [data-testid=collection-lock]`);
  const held = async (page: Page, id: string) => (await mock<any[]>(page, 'collections')).find((c) => c.id === id).members as { person_id: string; permission: string }[];

  async function session(email: string, role: 'owner' | 'tenant_admin' | 'member', viewport = { width: 1100, height: 900 }) {
    const s = await open({ query: TREE, viewport });
    await mock(s.page, 'seed', { collections });
    await connectAs(s, email, role);
    // The rows ask the database once the session is up.
    await s.page.waitForTimeout(300);
    return s;
  }

  test('a member sees the lock only on the collection they administer: not as Editor, not on a private one, not on an open one', async () => {
    const s = await session(MEMBER, 'member');
    await visible(lockOf(s.page, 'c-plans'));
    expect(await locks(s.page).count()).toBe(1);
    // The label names the collection, so the locks of different rows are told apart.
    expect(await lockOf(s.page, 'c-plans').getAttribute('aria-label')).toBe('Who can use "Plans"');
    expect(await lockOf(s.page, 'c-notes').count()).toBe(0);
    expect(await lockOf(s.page, 'c-diary').count()).toBe(0);
    expect(await lockOf(s.page, 'c-open').count()).toBe(0);
    expect(await lockOf(s.page, 'c-orphan').count()).toBe(0);
    await s.page.locator('[data-collection=c-plans]').hover();
    await shot(s.page, 'collaboration', 'The lock on a collection the member administers');
    await finish(s);
  });

  test('the roster lists levels, changes one, shows the last-admin refusal, and removes a person', async () => {
    const s = await session(MEMBER, 'member');
    await lockOf(s.page, 'c-plans').click();
    const dialog = s.page.getByTestId('roster-dialog');
    await visible(dialog);
    await text(s.page.getByTestId('roster-title'), 'Who can use "');
    await text(s.page.getByTestId('roster-explanation'), 'Only the people on this list');
    const rows = dialog.locator('[data-testid=roster-row]');
    expect(await rows.count()).toBe(3);
    await text(rows.nth(0), MEMBER);
    expect(await rows.nth(0).locator('select').inputValue()).toBe('admin');
    expect(await rows.nth(1).locator('select').inputValue()).toBe('modify');
    expect(await rows.nth(2).locator('select').inputValue()).toBe('readOnly');
    // No invite, no email field, no removal from the workspace.
    expect(await dialog.locator('input').count()).toBe(0);
    await text(s.page.getByTestId('roster-people-elsewhere'), 'Settings');
    await shot(s.page, 'collaboration', 'The roster of a collection');

    // Adam: Editor to Viewer.
    await rows.nth(1).locator('select').selectOption('readOnly');
    await text(s.page.getByTestId('roster-notice'), `${ADMIN} is now Viewer.`);
    expect(await held(s.page, 'c-plans')).toContainEqual({ person_id: 'p-admin', permission: 'readOnly' });

    // Mia is the only admin: demoting herself is refused, in the docs' words, and nothing changes.
    await dialog.locator(`[data-testid=roster-row]:has-text("${MEMBER}") select`).selectOption('modify');
    await text(s.page.getByTestId('roster-error-message'), "You can't remove or demote the last admin of this collection.");
    await text(s.page.getByTestId('roster-error-guidance'), 'Make someone else an admin first');
    expect(await dialog.locator(`[data-testid=roster-row]:has-text("${MEMBER}") select`).inputValue()).toBe('admin');
    await shot(s.page, 'collaboration', 'The last-admin refusal');

    // Removing Olivia (Viewer) goes through.
    await btn(dialog, `Remove ${OWNER} from this collection`).click();
    await text(s.page.getByTestId('roster-notice'), `${OWNER} was removed from this collection.`);
    // The Remove button that was used is gone: focus goes to what the change said.
    await s.page.waitForFunction(() => document.activeElement?.getAttribute('data-testid') === 'roster-notice', null, { timeout: T });
    expect((await held(s.page, 'c-plans')).map((m) => m.person_id).sort()).toEqual(['p-admin', 'p-member']);
    // Removing the last admin is refused the same way.
    await btn(dialog, `Remove ${MEMBER} from this collection`).click();
    await text(s.page.getByTestId('roster-error-message'), "You can't remove or demote the last admin of this collection.");
    await finish(s);
  });

  test('when everyone in the workspace is on the list there is nobody left to add, and the form says so', async () => {
    const s = await session(MEMBER, 'member');
    await lockOf(s.page, 'c-plans').click();
    const dialog = s.page.getByTestId('roster-dialog');
    await visible(dialog);
    await text(s.page.getByTestId('roster-nobody-left'), 'Everyone in the workspace is on this list already.');
    await finish(s);
  });

  test('Open to everyone asks first: Cancel sends nothing and holds the focus; confirming opens the collection and the member loses the controls', async () => {
    const s = await session(MEMBER, 'member');
    await lockOf(s.page, 'c-plans').click();
    await visible(s.page.getByTestId('roster-dialog'));
    await btn(s.page, 'Open to everyone').click();
    const confirm = s.page.getByTestId('open-confirm');
    await visible(confirm);
    // The button that confirms is not labelled like the one that asked.
    expect((await s.page.getByTestId('open-confirm-yes').innerText()).trim()).toBe('Yes, open to everyone');
    await text(s.page.getByTestId('open-confirm-text'), 'everyone in the workspace can see and edit "Plans"');
    await text(s.page.getByTestId('open-confirm-text'), 'Nothing in it is deleted');
    await text(s.page.getByTestId('open-confirm-text'), "can't be undone automatically");
    // Focus is on Cancel, not on the destructive button.
    await s.page.waitForFunction(() => document.activeElement?.getAttribute('data-testid') === 'open-cancel', null, { timeout: T });
    await shot(s.page, 'collaboration', 'The Open to everyone confirmation');
    await s.page.keyboard.press('Escape');
    await gone(confirm);
    expect((await calls(s.page, 'open_collection_to_everyone')).length).toBe(0);
    expect((await held(s.page, 'c-plans')).length).toBe(3);
    // The roster is still open behind it.
    await visible(s.page.getByTestId('roster-dialog'));

    await btn(s.page, 'Open to everyone').click();
    await visible(confirm);
    await s.page.getByTestId('open-confirm-yes').click();
    await text(s.page.getByTestId('roster-notice'), 'This collection is now open to everyone in the workspace.');
    expect((await calls(s.page, 'open_collection_to_everyone')).length).toBe(1);
    expect(await held(s.page, 'c-plans')).toEqual([]);
    // Mia is an ordinary member of an open collection now: no list, no controls.
    expect(await s.page.getByTestId('roster-list').count()).toBe(0);
    expect(await s.page.getByTestId('open-to-everyone').count()).toBe(0);
    await shot(s.page, 'collaboration', 'After opening to everyone');
    await finish(s);
  });

  test('the owner: a lock on an open collection (first member, Admin offered) and, as the backstop, on a collection with no active admin; never where an admin exists', async () => {
    const s = await session(OWNER, 'owner');
    await visible(lockOf(s.page, 'c-open'));
    await visible(lockOf(s.page, 'c-orphan'));
    expect(await locks(s.page).count()).toBe(2);
    expect(await lockOf(s.page, 'c-plans').count()).toBe(0);
    expect(await lockOf(s.page, 'c-diary').count()).toBe(0);

    // The backstop: says why, and lets the owner assign an admin; it cannot be opened by a person who is not it.
    await lockOf(s.page, 'c-orphan').click();
    const dialog = s.page.getByTestId('roster-dialog');
    await text(s.page.getByTestId('roster-backstop'), 'no admin');
    await shot(s.page, 'collaboration', 'The owner as the backstop');
    await dialog.locator(`[data-testid=roster-row]:has-text("${MEMBER}") select`).selectOption('admin');
    await text(s.page.getByTestId('roster-notice'), `${MEMBER} is now Admin.`);
    // Once an admin exists the owner has nothing more to change here.
    await text(s.page.getByTestId('roster-not-allowed'), 'nothing more to change');
    await s.page.keyboard.press('Escape');
    await gone(dialog);
    // Mia is the admin now: the owner's backstop is gone, after the rows ask again.
    await mock(s.page, 'setStatus', { state_name: 'AUTH_REQUIRED', user_email: '' });
    await mock(s.page, 'setStatus', { state_name: 'CONNECTED', user_email: OWNER });
    await s.page.waitForTimeout(400);
    expect(await lockOf(s.page, 'c-orphan').count()).toBe(0);

    // The first member of an open collection: offered because the owner may restrict it; no Open to everyone on an open one.
    await lockOf(s.page, 'c-open').click();
    await text(s.page.getByTestId('roster-explanation'), 'you become its admin');
    expect(await s.page.getByTestId('open-to-everyone').count()).toBe(0);
    const levels = await s.page.getByTestId('roster-new-level').locator('option').allInnerTexts();
    expect(levels).toEqual(['Admin', 'Editor', 'Viewer']);
    await s.page.getByTestId('roster-person').selectOption({ label: MEMBER });
    await shot(s.page, 'collaboration', 'The first member of an open collection');
    await btn(s.page.getByTestId('roster-dialog'), 'Add').click();
    await text(s.page.getByTestId('roster-notice'), `${MEMBER} was added as Editor.`);
    // The collection is restricted now and the owner is its admin.
    expect(await held(s.page, 'c-open')).toContainEqual({ person_id: 'p-owner', permission: 'admin' });
    await finish(s);
  });

  test('keyboard: Tab reaches the lock, Enter opens the roster, Escape closes it', async () => {
    const s = await session(MEMBER, 'member');
    await s.page.locator('[data-collection=c-plans] .name').focus();
    await s.page.keyboard.press('Tab');
    expect(await s.page.evaluate(() => document.activeElement?.getAttribute('data-testid'))).toBe('collection-lock');
    await s.page.keyboard.press('Enter');
    await visible(s.page.getByTestId('roster-dialog'));
    // Focus settles a tick after the dialog opens: it ends up on the dialog itself, inside it.
    await s.page.waitForFunction(() => document.activeElement?.getAttribute('data-testid') === 'roster-dialog', null, { timeout: T });
    await s.page.keyboard.press('Escape');
    await gone(s.page.getByTestId('roster-dialog'));
    // Closing gives the focus back to the lock the dialog was opened from.
    await s.page.waitForFunction(() => document.activeElement?.getAttribute('data-testid') === 'collection-lock', null, { timeout: T });
    await finish(s);
  });

  test('dark mode and a narrow window: the roster and the confirmation stay readable', async () => {
    const s = await session(MEMBER, 'member', { width: 420, height: 800 });
    await s.page.evaluate(() => document.documentElement.classList.add('dark'));
    await lockOf(s.page, 'c-plans').click();
    await visible(s.page.getByTestId('roster-dialog'));
    await shot(s.page, 'collaboration', 'The roster in dark mode in a narrow window');
    await btn(s.page, 'Open to everyone').click();
    await visible(s.page.getByTestId('open-confirm'));
    await shot(s.page, 'collaboration', 'The confirmation in dark mode in a narrow window');
    await finish(s);
  });

  test('a daemon that cannot answer shows no lock at all', async () => {
    const s = await open({ query: TREE, preset: { reject: { collection_admin_state: 'This version of NodeSpace Sync does not support that yet. Update NodeSpace Sync and try again.' } } });
    await mock(s.page, 'seed', { collections });
    await connectAs(s, MEMBER, 'member');
    await s.page.waitForTimeout(300);
    expect(await locks(s.page).count()).toBe(0);
    await finish(s);
  });
});

describe('the mock bridge cannot drift from the plugin', () => {
  const surface = pluginSurface();

  test('the simulation has a default handler for every registered command and for nothing else', async () => {
    const s = await open();
    const handled = await mock<string[]>(s.page, 'registeredHandlers');
    expect([...handled].sort()).toEqual([...surface.commands].sort());
    await finish(s);
  });

  test('every command the journeys called is one the plugin registers, and the frontend names no other', async () => {
    const s = await open();
    await connectAs(s, OWNER, 'owner');
    const used = new Set((await calls(s.page)).map((c) => c.command));
    for (const name of used) expect(surface.commands).toContain(name);
    await finish(s);
    const sources = ['account', 'people', 'sync-api', 'uninstall', 'workspace-state', 'collection-admin'].map((f) =>
      readFileSync(join(import.meta.dir, `../../app/frontend/${f}.ts`), 'utf8')
    );
    for (const name of sources.flatMap(invokedCommands)) expect(surface.commands).toContain(name);
  });

  test('a command the plugin does not register fails the way Tauri fails', async () => {
    const s = await open();
    expect(await mock(s.page, 'invokeRaw', 'plugin:nodespace-sync|no_such_command')).toBe('Command no_such_command not found');
    expect(await mock(s.page, 'invokeRaw', 'plugin:nodespace-sync|current_status')).toMatchObject({ state_name: 'AUTH_REQUIRED' });
    // The call above is recorded; the journeys-wide check below would catch a stray name as well.
    await finish(s);
  });
});
