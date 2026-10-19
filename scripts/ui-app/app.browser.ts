// The Sync UI inside core's REAL app shell (run with `bun run test:ui-app`, see the README).
//
// Core's desktop frontend is built at the pinned core checkout with the Sync extension injected,
// exactly as the Sync app ships it, and run in headless Chromium. The Rust side is stood in by
// tauri-shim.ts: Tauri's own IPC mock, the Sync plugin's commands answered by the browser
// simulation's fake daemon (scripts/ui-browser/tauri-mock.ts), core's own commands by
// core-commands.ts as on a fresh install. Journeys click at screen coordinates where a covering or
// locked layer matters, take screenshots into a scratch directory, and fail on any page error or
// any core command the stand-in does not model.
//
// Not named *.test.ts on purpose: it needs a core checkout and a Chromium, so a plain `bun test`
// must not pick it up.
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdirSync, rmSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { pathToFileURL } from 'url';
import { coreApp } from '../ui-browser/harness';
import { buildCoreApp, buildShim, serveSite } from './app';
import type { CorePreset } from './core-commands';
import { LEGACY_DEFAULT_COLLECTION_ID } from '../../app/frontend/legacy-default-collection';
import { FIRST_LAUNCH_SEEN_KEY, SIGN_IN_EXPLANATION, SIGN_IN_NEEDS_SERVICE, SYNC_UNAVAILABLE_TEXT } from '../../app/frontend/account';
import { CONFLICT_TEXT, FIRST_SYNC_TITLE, REMOVED_MESSAGE, SUSPENDED_MESSAGE } from '../../app/frontend/workspace-state';

const WORK = process.env.UI_APP_DIR ?? join(tmpdir(), 'nodespace-sync-ui-app');
const SCREENS = process.env.UI_APP_SCREENS ?? join(WORK, 'screens');
// Chromium goes to a scratch cache, never to the user's real one (the same one as test:ui-browser).
process.env.PLAYWRIGHT_BROWSERS_PATH ??= join(tmpdir(), 'nodespace-sync-ui-browser', 'pw-browsers');

const OWNER = 'olivia@acme.test';

// Playwright is resolved from the core checkout at run time, so its types are not imported.
type Page = any;
type Locator = any;
let browser: any;
let site: { url: string; stop: () => void };
let shim = '';
const shots: { file: string; journey: string; caption: string }[] = [];
let shotNumber = 0;

beforeAll(async () => {
  rmSync(SCREENS, { recursive: true, force: true });
  mkdirSync(SCREENS, { recursive: true });
  const [dir, script] = await Promise.all([buildCoreApp(), buildShim()]);
  shim = script;
  site = serveSite(dir);
  const playwright = await import(pathToFileURL(Bun.resolveSync('playwright', coreApp())).href);
  browser = await playwright.chromium.launch();
}, 300_000);

afterAll(async () => {
  await browser?.close();
  site?.stop();
  const lines = ["# Sync UI in core's real app shell", '', ...shots.map((s) => `- ${s.file}  (${s.journey}) ${s.caption}`)];
  writeFileSync(join(SCREENS, 'index.md'), lines.join('\n') + '\n');
});

type Session = { page: Page; problems: string[]; close: () => Promise<void> };

/**
 * Opens core's app. `core` is what core's own commands report (default: a fresh install, onboarding
 * not done, so core shows its first-launch wizard); `mock` is the fake daemon's state before load
 * (`linkLater`, `reject`: see tauri-mock.ts); `seen` stores the Sync prompt's first-launch flag.
 */
async function open(opts: { core?: CorePreset; mock?: Record<string, unknown>; seen?: boolean } = {}): Promise<Session> {
  const context = await browser.newContext({ viewport: { width: 1200, height: 800 } });
  const page = await context.newPage();
  const problems: string[] = [];
  page.on('pageerror', (e: Error) => problems.push(`pageerror: ${e.message}`));
  page.on('console', (m: any) => {
    if (m.type() === 'error') problems.push(`console.error: ${m.text()}`);
  });
  await page.addInitScript(
    ([core, mock, seen, key]: [CorePreset, Record<string, unknown> | undefined, boolean, string]) => {
      (window as any).__uiAppPreset = core;
      if (mock) (window as any).__mockPreset = mock;
      if (seen) localStorage.setItem(key, '1');
    },
    [opts.core ?? {}, opts.mock, opts.seen ?? false, FIRST_LAUNCH_SEEN_KEY]
  );
  await page.addInitScript(shim);
  await page.goto(site.url);
  // The shell is up: core's navigation sidebar is on the page.
  await page.locator('.navigation-sidebar').first().waitFor({ state: 'visible', timeout: 20_000 });
  return { page, problems, close: () => context.close() };
}

/** No page error, no console error, and no core command the stand-in does not model. */
async function finish(s: Session) {
  expect(await s.page.evaluate(() => (window as any).__uiApp.unanswered())).toEqual([]);
  expect(s.problems).toEqual([]);
  await s.close();
}

async function shot(page: Page, journey: string, caption: string) {
  shotNumber += 1;
  const file = `${String(shotNumber).padStart(2, '0')}-${journey}-${caption.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '')}.png`;
  await page.screenshot({ path: join(SCREENS, file) });
  shots.push({ file, journey, caption });
}

const T = 8000;
const visible = (l: Locator) => l.waitFor({ state: 'visible', timeout: T });
const gone = (l: Locator) => l.waitFor({ state: 'hidden', timeout: T });
async function text(l: Locator, expected: string) {
  await visible(l);
  expect((await l.innerText()).replace(/\s+/g, ' ').trim()).toContain(expected);
}
const btn = (scope: Page | Locator, name: string) => scope.getByRole('button', { name, exact: true });
const mock = <R = unknown>(page: Page, call: string, ...args: unknown[]) =>
  page.evaluate(([c, a]: [string, unknown[]]) => (window as any).__mock[c](...a), [call, args]) as Promise<R>;
const status = (page: Page, s: Record<string, unknown>) => mock(page, 'setStatus', s);
const pluginCalls = async (page: Page, command: string) =>
  (await mock<{ command: string }[]>(page, 'calls')).filter((c) => c.command === command);

const wizard = (page: Page) => page.locator('.onboarding-dialog');
const heading = (page: Page) => wizard(page).locator('h2');
const prompt = (page: Page) => page.getByTestId('first-launch-prompt');
const seenFlag = (page: Page) => page.evaluate((key: string) => localStorage.getItem(key), FIRST_LAUNCH_SEEN_KEY);
const bodyPointerEvents = (page: Page) => page.evaluate(() => getComputedStyle(document.body).pointerEvents);

/** What a click at the centre of `target` lands on: the target (or inside it), or what covers it. */
async function hitTest(target: Locator): Promise<{ hits: boolean; covering: string }> {
  return target.evaluate((el: HTMLElement) => {
    const box = el.getBoundingClientRect();
    const top = document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2);
    const covering = top ? `${top.tagName.toLowerCase()}.${String(top.className).split(' ')[0]}[${top.getAttribute('data-slot') ?? ''}]` : 'nothing';
    return { hits: !!top && (top === el || el.contains(top)), covering };
  });
}

/** A person's click at the centre of `target`, wherever that lands. */
async function clickAt(page: Page, target: Locator) {
  const box = await target.boundingBox();
  if (!box) throw new Error('the target has no box on the screen');
  await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2);
}

/**
 * Escape on core's wizard. In core's real shell the journal editor takes keyboard focus after the
 * wizard opens (core's wizard does not hold focus), so a key goes to the editor behind it until the
 * person clicks into the wizard; that is core's behaviour, the same with or without Sync.
 */
async function escapeWizard(page: Page) {
  await clickAt(page, heading(page));
  await page.keyboard.press('Escape');
}

/** Opens Settings from core's sidebar, then one of its sections. */
async function settings(page: Page, section: 'Sync' | 'Labs') {
  // A dialog that just closed releases core's page lock after its closing animation.
  await page.waitForFunction(() => getComputedStyle(document.body).pointerEvents !== 'none', null, { timeout: T });
  await clickAt(page, page.locator('.navigation-sidebar').getByText('Settings', { exact: true }));
  const entry = btn(page, section);
  await entry.waitFor({ state: 'visible', timeout: T }).catch(async (e: Error) => {
    await page.screenshot({ path: join(SCREENS, `debug-settings-${section}-${Date.now()}.png`) });
    throw e;
  });
  await clickAt(page, entry);
  return page.getByTestId('sync-account-card');
}

/** The card offers a Sign in that is on screen, enabled and not covered. */
async function signInOffered(card: Locator) {
  const signIn = btn(card, 'Sign in');
  await visible(signIn);
  expect(await signIn.isEnabled()).toBe(true);
  const hit = await hitTest(signIn);
  if (!hit.hits) await card.page().screenshot({ path: join(SCREENS, `debug-signin-covered-${Date.now()}.png`) });
  expect(hit).toMatchObject({ hits: true });
}

describe('a fresh install: core\'s first-launch wizard and the Sync UI', () => {
  test('a fresh install: the wizard asks who you are, then the PATH; the daemon reports signed out meanwhile; the prompt opens after the wizard', async () => {
    const s = await open({ core: { identity: 'blank' } });
    await text(heading(s.page), 'Who are you?');
    await s.page.waitForTimeout(1000);
    expect(await prompt(s.page).count()).toBe(0);
    await shot(s.page, 'fresh-install', 'Wizard asks who you are, prompt waits');
    await clickAt(s.page, btn(wizard(s.page), 'Skip'));
    await text(heading(s.page), 'Add NodeSpace to your terminal?');
    await clickAt(s.page, btn(wizard(s.page), 'Next'));
    await text(heading(s.page), "You're all set!");
    expect(await prompt(s.page).count()).toBe(0);
    await clickAt(s.page, btn(wizard(s.page), 'Open NodeSpace'));
    await gone(wizard(s.page));
    await text(prompt(s.page), 'Sign in to sync');
    await finish(s);
  }, 60_000);

  test('as on the install test: the identity read fails, the daemon link arrives 3 s after the wizard; the wizard works, the prompt opens after it, Settings and Labs offer Sign in', async () => {
    const s = await open({ core: { identity: 'unavailable' }, mock: { linkLater: true } });
    await text(heading(s.page), 'Add NodeSpace to your terminal?');
    await text(wizard(s.page), 'Already configured');
    expect(await prompt(s.page).count()).toBe(0);
    await shot(s.page, 'fresh-install', 'Wizard, daemon not linked yet');

    await s.page.waitForTimeout(3000);
    await mock(s.page, 'link');
    await s.page.waitForTimeout(500);
    // The daemon reported signed out, but the wizard is open: the prompt waits, nothing locks the wizard.
    expect(await prompt(s.page).count()).toBe(0);
    expect(await bodyPointerEvents(s.page)).not.toBe('none');
    const next = btn(wizard(s.page), 'Next');
    expect(await hitTest(next)).toMatchObject({ hits: true });
    await shot(s.page, 'fresh-install', 'Daemon linked, wizard still usable');
    await clickAt(s.page, next);
    await text(heading(s.page), "You're all set!");
    await clickAt(s.page, btn(wizard(s.page), 'Open NodeSpace'));
    await gone(wizard(s.page));

    await text(prompt(s.page), 'Sign in to sync');
    await text(prompt(s.page), SIGN_IN_EXPLANATION);
    await shot(s.page, 'fresh-install', 'After the wizard, the sign-in prompt');
    expect(await seenFlag(s.page)).toBeNull();
    await clickAt(s.page, btn(prompt(s.page), 'Not now'));
    await gone(prompt(s.page));
    expect(await seenFlag(s.page)).toBe('1');

    await signInOffered(await settings(s.page, 'Sync'));
    await shot(s.page, 'fresh-install', 'Settings, Sync: Sign in');
    await signInOffered(await settings(s.page, 'Labs'));
    await shot(s.page, 'fresh-install', 'Settings, Labs: Sign in');
    await finish(s);
  }, 60_000);

  test('the wizard closed with its X, then Escape on the next launch: the prompt and Sign in are there each time', async () => {
    const s = await open({ core: { identity: 'filled' }, mock: { linkLater: true } });
    await text(heading(s.page), 'Add NodeSpace to your terminal?');
    await mock(s.page, 'link');
    await clickAt(s.page, wizard(s.page).getByRole('button', { name: 'Close dialog' }));
    await gone(wizard(s.page));
    await text(prompt(s.page), 'Sign in to sync');
    await shot(s.page, 'wizard-closed', 'X on the wizard, then the prompt');
    // Escape answers the prompt (Not now); Settings still offers Sign in.
    await s.page.keyboard.press('Escape');
    await gone(prompt(s.page));
    expect(await seenFlag(s.page)).toBe('1');
    await signInOffered(await settings(s.page, 'Sync'));

    // The next launch: onboarding is still not done, so core shows the wizard again.
    await s.page.reload();
    await text(heading(s.page), 'Add NodeSpace to your terminal?');
    await mock(s.page, 'link');
    await s.page.waitForTimeout(500);
    expect(await prompt(s.page).count()).toBe(0);
    await escapeWizard(s.page);
    await gone(wizard(s.page));
    await signInOffered(await settings(s.page, 'Sync'));
    await shot(s.page, 'wizard-closed', 'Next launch, after Escape: Settings, Sync');
    await finish(s);
  }, 60_000);

  test('while the wizard stays open the Sync UI adds no layer over it; once it is closed the prompt offers Sign in', async () => {
    const s = await open({ core: { identity: 'filled' } });
    await text(heading(s.page), 'Add NodeSpace to your terminal?');
    await s.page.waitForTimeout(1500);
    // The signed-out report came at once; the prompt waits behind no lock.
    expect(await prompt(s.page).count()).toBe(0);
    expect(await bodyPointerEvents(s.page)).not.toBe('none');
    expect(await hitTest(btn(wizard(s.page), 'Next'))).toMatchObject({ hits: true });
    expect(await hitTest(wizard(s.page).getByRole('button', { name: 'Close dialog' }))).toMatchObject({ hits: true });
    // Core's own wizard is modal: the sidebar behind it is covered by its backdrop, not by Sync.
    const behind = await hitTest(s.page.locator('.navigation-sidebar').getByText('Settings', { exact: true }));
    expect(behind.hits).toBe(false);
    expect(behind.covering).toContain('onboarding-backdrop');
    await shot(s.page, 'wizard-open', 'Wizard open, nothing from Sync over it');
    await escapeWizard(s.page);
    await gone(wizard(s.page));
    await text(prompt(s.page), 'Sign in to sync');
    await clickAt(s.page, btn(prompt(s.page), 'Sign in'));
    await gone(prompt(s.page));
    expect(await pluginCalls(s.page, 'sign_in')).toHaveLength(1);
    await finish(s);
  }, 60_000);

  // The other order: the Sync prompt is open first, then core's wizard arrives on top of it. Each of
  // the wizard's ways out works with the prompt present, and Sign in stays reachable after.
  for (const way of ['Next', 'X', 'Escape'] as const) {
    test(`the prompt first, the wizard arrives later, closed with ${way}: the wizard works and Sign in stays reachable`, async () => {
      const s = await open({ core: { identity: 'filled', holdOnboarding: true } });
      await text(prompt(s.page), 'Sign in to sync');
      expect(await wizard(s.page).count()).toBe(0);
      await s.page.evaluate(() => (globalThis as any).__releaseOnboarding());
      await text(heading(s.page), 'Add NodeSpace to your terminal?');
      await shot(s.page, 'prompt-first', `Prompt open, wizard arrives (${way})`);
      if (way === 'Next') {
        await clickAt(s.page, btn(wizard(s.page), 'Next'));
        await text(heading(s.page), "You're all set!");
        await clickAt(s.page, btn(wizard(s.page), 'Open NodeSpace'));
      } else if (way === 'X') {
        await clickAt(s.page, wizard(s.page).getByRole('button', { name: 'Close dialog' }));
      } else {
        await escapeWizard(s.page);
      }
      await gone(wizard(s.page));
      if (await prompt(s.page).count()) {
        await clickAt(s.page, btn(prompt(s.page), 'Not now'));
        await gone(prompt(s.page));
      }
      await signInOffered(await settings(s.page, 'Sync'));
      await signInOffered(await settings(s.page, 'Labs'));
      await finish(s);
    }, 60_000);
  }

  test('a daemon that never answers: the card says so and still offers Sign in and Try again', async () => {
    const s = await open({ core: { onboardingCompleted: true }, mock: { linkLater: true }, seen: true });
    const card = await settings(s.page, 'Sync');
    await text(s.page.getByTestId('account-unavailable'), SYNC_UNAVAILABLE_TEXT);
    await text(s.page.getByTestId('account-unavailable-detail'), 'the Sync daemon is not connected yet');
    await signInOffered(card);
    expect(await btn(card, 'Try again').isEnabled()).toBe(true);
    const before = (await pluginCalls(s.page, 'current_status')).length;
    await clickAt(s.page, btn(card, 'Try again'));
    await s.page.waitForTimeout(500);
    expect((await pluginCalls(s.page, 'current_status')).length).toBeGreaterThan(before);
    await clickAt(s.page, btn(card, 'Sign in'));
    await text(s.page.getByTestId('account-service-note'), SIGN_IN_NEEDS_SERVICE);
    expect(await pluginCalls(s.page, 'sign_in')).toHaveLength(0);
    await shot(s.page, 'unavailable', 'Daemon not answering: Sign in and Try again');
    // The link arrives: the card recovers by itself.
    await mock(s.page, 'link');
    await text(s.page.getByTestId('account-signed-out'), 'Not signed in. Your local database is in use.');
    await signInOffered(card);
    await finish(s);
  }, 60_000);
});

describe('signed in, in the real shell', () => {
  test('Sign in from Settings: the browser sign-in starts, then email, workspace and role; the first-sync confirmation; People', async () => {
    const s = await open({ core: { onboardingCompleted: true }, seen: true });
    const card = await settings(s.page, 'Sync');
    await clickAt(s.page, btn(card, 'Sign in'));
    expect(await pluginCalls(s.page, 'sign_in')).toHaveLength(1);
    await text(s.page.getByTestId('account-signing-in'), 'Waiting for you to sign in in your browser');
    await shot(s.page, 'signed-in', 'Waiting for the browser sign-in');

    // The daemon binds the workspace and asks for the first-sync confirmation.
    const workspaces = await mock<any[]>(s.page, 'workspacesFixture');
    await mock(s.page, 'seed', {
      workspaces: workspaces.map((w) => ({ ...w, role: w.current ? 'owner' : w.role })),
      members: [{ person_id: 'p-owner', email: OWNER, role: 'owner', status: 'active' }],
      people: [{ email: OWNER, role: 'owner', status: 'active', claimed: true, person_node_id: 'p-owner' }]
    });
    await status(s.page, { state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION', user_email: OWNER, detail: '', first_sync: { workspace_name: 'Acme Inc', node_count: 42 } });
    const dialog = s.page.getByTestId('first-sync-dialog');
    await text(dialog, FIRST_SYNC_TITLE);
    await text(s.page.getByTestId('first-sync-description'), '42 nodes');
    // Modal while alone: the page behind takes no click.
    expect(await bodyPointerEvents(s.page)).toBe('none');
    await shot(s.page, 'signed-in', 'First-sync confirmation over the real shell');
    await clickAt(s.page, btn(dialog, 'Confirm and start syncing'));
    await gone(dialog);
    expect(await pluginCalls(s.page, 'confirm_first_sync')).toHaveLength(1);
    await status(s.page, { state_name: 'CONNECTED', user_email: OWNER, detail: '' });

    await text(s.page.getByTestId('account-email'), OWNER);
    await visible(s.page.getByTestId('account-workspace'));
    await text(s.page.getByTestId('account-role'), 'Owner');
    await text(s.page.getByTestId('account-status'), 'Connected');
    await visible(s.page.getByTestId('people-section'));
    await shot(s.page, 'signed-in', 'Settings, Sync: connected, People');
    await finish(s);
  }, 60_000);

  test('a conflict toast, the suspended and the removed notices show over the real shell', async () => {
    const s = await open({ core: { onboardingCompleted: true }, seen: true });
    await status(s.page, { state_name: 'CONNECTED', user_email: OWNER, detail: '' });
    await mock(s.page, 'emitConflict', { node_id: 'n1', cause: 'OCC', detected_at: '2026-10-12T09:00:00Z' });
    await text(s.page.getByTestId('conflict-toast'), CONFLICT_TEXT);
    await shot(s.page, 'states', 'Conflict toast');

    await status(s.page, { state_name: 'SUBSCRIPTION_EXPIRED', user_email: OWNER, reason_name: 'SUSPENDED', detail: '' });
    await text(s.page.getByTestId('workspace-notice-message'), SUSPENDED_MESSAGE);
    await shot(s.page, 'states', 'Suspended notice');

    await status(s.page, { state_name: 'EVICTED', user_email: OWNER, reason_name: 'REMOVED', detail: '' });
    await text(s.page.getByTestId('workspace-notice-message'), REMOVED_MESSAGE);
    await shot(s.page, 'states', 'Removed notice');
    await finish(s);
  }, 60_000);
  // What a workspace looks like after `nodespace import dir --auto-collection-routing`: sync files every
  // collection under the workspace's default collection as well as under the import's own tree, so the
  // daemon reports the default collection as one more parent of each of them.
  test('the sidebar shows an imported tree at the top level, not one level down behind the default collection', async () => {
    const DOCS = 'docs-sync-smoke';
    const row = (id: string, name: string, memberCount: number, ...parents: string[]) => ({ id, name, memberCount, parentCollectionIds: parents });
    const s = await open({
      core: {
        onboardingCompleted: true,
        collections: [
          row(LEGACY_DEFAULT_COLLECTION_ID, 'Default Collection', 21),
          row(DOCS, 'Docs Sync Smoke', 1, LEGACY_DEFAULT_COLLECTION_ID),
          row('adr', 'ADR', 9, DOCS, LEGACY_DEFAULT_COLLECTION_ID),
          row('architecture', 'Architecture', 3, DOCS, LEGACY_DEFAULT_COLLECTION_ID),
          row('strategy', 'Strategy', 1, DOCS, LEGACY_DEFAULT_COLLECTION_ID),
          row('alternatives', 'Alternatives', 2, 'strategy', LEGACY_DEFAULT_COLLECTION_ID)
        ]
      },
      seen: true
    });
    const sidebar = s.page.locator('.navigation-sidebar').first();
    await clickAt(s.page, sidebar.getByText('Collections', { exact: true }));
    const topLevel = sidebar.locator('.collection-item:not(.level-2):not(.level-3) .collection-name-btn');
    await visible(topLevel.first());
    // (the row that makes a new collection is not a collection)
    expect((await topLevel.allInnerTexts()).map((t: string) => t.trim()).filter((t: string) => !t.startsWith('+'))).toEqual(['Docs Sync Smoke']);
    expect(await sidebar.innerText()).not.toContain('Default Collection');
    await shot(s.page, 'sidebar', 'Imported tree at the top level');
    await clickAt(s.page, sidebar.getByRole('button', { name: 'Expand', exact: true }).first());
    const level2 = sidebar.locator('.collection-item.level-2 .collection-name-btn');
    await visible(level2.first());
    expect((await level2.allInnerTexts()).map((t: string) => t.trim()).sort()).toEqual(['ADR', 'Architecture', 'Strategy']);
    await clickAt(s.page, sidebar.locator('.collection-item.level-2').filter({ hasText: 'Strategy' }).getByRole('button', { name: 'Expand', exact: true }));
    await text(sidebar.locator('.collection-item.level-3'), 'Alternatives');
    await shot(s.page, 'sidebar', 'The tree expanded: ADR, Architecture, Strategy and Alternatives under it');
    await finish(s);
  }, 60_000);
});
