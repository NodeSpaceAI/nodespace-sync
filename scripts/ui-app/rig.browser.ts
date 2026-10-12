// The Sync UI in core's real app shell against a REAL daemon and the local end-to-end rig
// (`bun run test:ui-app:rig`, see the README). Opt-in: it needs the rig up (scripts/e2e/run.sh up,
// with that rig's env.sh sourced) and a debug daemon (UI_APP_DAEMON, a `nodespaced` from
// `cargo build -p nodespaced-sync`).
//
// What is real here: core's built frontend with the Sync extension, the daemon itself, the cloud
// Worker's sign-in pages, PostgREST and Postgres with the cloud's schema. Stand-ins: the Sync
// plugin is the web harness bridge (scripts/web-harness/bridge.ts), a TypeScript re-implementation
// that makes the same gRPC calls but is linked to the daemon from the start, so the plugin's
// behaviour before core connects it is not covered here (test:ui-app and the plugin's Rust tests
// cover it); the identity provider and Realtime (the rig's fake Supabase); core's own Tauri commands
// (core-commands.ts). The person's browser is this test's Chromium: the sign-in link the daemon asks
// to open is opened in a second tab. The bridge serves the page with a strict CSP that blocks the
// inline script SvelteKit's build starts with, so the browser context bypasses CSP.
//
// The journeys run in order (the first signs O in and adds M; the second needs both) and a later
// journey stops at once when an earlier one did not finish.
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdirSync, rmSync, writeFileSync } from 'fs';
import { join } from 'path';
import { pathToFileURL } from 'url';
import { $ } from 'bun';
import { coreApp, pluginSurface } from '../ui-browser/harness';
import { startBridge, type Bridge } from '../web-harness/bridge';
import { connectDaemon } from '../web-harness/daemon';
import { buildCoreApp, buildShim } from './app';
import type { CorePreset } from './core-commands';
import { CONFLICT_TEXT, FIRST_SYNC_TITLE, REMOVED_NOTE, SUSPENDED_NOTE } from '../../app/frontend/workspace-state';

const need = (k: string) => {
  const v = process.env[k];
  if (!v) throw new Error(`${k} is not set: source the rig's scripts/e2e/env.sh and set UI_APP_DAEMON (see the README)`);
  return v;
};
const E2E = need('E2E');
const SUPA_URL = need('SUPA_URL');
const DAEMON_BIN = need('UI_APP_DAEMON');
const SCREENS = process.env.UI_APP_SCREENS ?? join(E2E, 'ui-app-screens');
process.env.PLAYWRIGHT_BROWSERS_PATH ??= join(process.env.TMPDIR ?? '/tmp', 'nodespace-sync-ui-browser', 'pw-browsers');

const SCHEMA = 'tenant_uiapp';
const WS_NAME = 'UI Workspace';
const O = { id: '00000000-0000-4000-8000-0000000000e1', email: 'owner.ui@example.test' };
const M = 'member.ui@example.test';

// lib.ts reads the rig's env when it is imported.
const lib = await import('../e2e/lib.ts');
type Page = any;
type Locator = any;
let daemon: InstanceType<typeof lib.Daemon>;
let bridge: Bridge;
let browser: any;
let shim = '';
let siteDir = '';
const shots: { file: string; caption: string }[] = [];

beforeAll(async () => {
  rmSync(SCREENS, { recursive: true, force: true });
  mkdirSync(SCREENS, { recursive: true });
  await $`RESET=1 ${join(import.meta.dir, '../e2e/provision.sh')} ${SCHEMA} ${O.id} ${WS_NAME}`.quiet();
  const [dir, script] = await Promise.all([buildCoreApp(), buildShim()]);
  shim = script;
  siteDir = dir;
  daemon = new lib.Daemon('ui', join(import.meta.dir, '../..'), DAEMON_BIN);
  await daemon.start();
  bridge = await startBridge({ daemon: connectDaemon(daemon.sock), surface: pluginSurface(), staticDir: dir, port: 0, openFile: daemon.urlFile });
  const playwright = await import(pathToFileURL(Bun.resolveSync('playwright', coreApp())).href);
  browser = await playwright.chromium.launch();
}, 600_000);

afterAll(async () => {
  await browser?.close();
  await bridge?.stop();
  await daemon?.stop();
  writeFileSync(join(SCREENS, 'index.md'), ['# Sync UI in the real shell against the rig', '', ...shots.map((s) => `- ${s.file}  ${s.caption}`)].join('\n') + '\n');
});

async function shot(page: Page, caption: string) {
  const file = `${String(shots.length + 1).padStart(2, '0')}-${caption.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '')}.png`;
  await page.screenshot({ path: join(SCREENS, file) });
  shots.push({ file, caption });
}

const T = 15_000;
const visible = (l: Locator, timeout = T) => l.waitFor({ state: 'visible', timeout });
const gone = (l: Locator) => l.waitFor({ state: 'hidden', timeout: T });
/** Waits until `l` is visible and its text contains `expected` (the real daemon answers in its own time). */
async function text(l: Locator, expected: string, timeout = T) {
  await visible(l, timeout);
  const t0 = Date.now();
  let seen = '';
  while (Date.now() - t0 < timeout) {
    seen = (await l.innerText()).replace(/\s+/g, ' ').trim();
    if (seen.includes(expected)) return;
    await new Promise((r) => setTimeout(r, 250));
  }
  expect(seen).toContain(expected);
}
const btn = (scope: Page | Locator, name: string) => scope.getByRole('button', { name, exact: true });
async function clickAt(page: Page, target: Locator) {
  const box = await target.boundingBox();
  if (!box) throw new Error('the target has no box on the screen');
  await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2);
}
async function settings(page: Page, section: 'Sync' | 'Labs') {
  await page.waitForFunction(() => getComputedStyle(document.body).pointerEvents !== 'none', null, { timeout: T });
  await clickAt(page, page.locator('.navigation-sidebar').getByText('Settings', { exact: true }));
  await visible(btn(page, section));
  await clickAt(page, btn(page, section));
  return page.getByTestId('sync-account-card');
}

/** Core's app on a bridge (O's by default): the plugin's commands go to that real daemon. */
async function openApp(core: CorePreset = {}, on: Bridge = bridge) {
  const bridge = on;
  const context = await browser.newContext({ viewport: { width: 1200, height: 800 }, bypassCSP: true });
  const page = await context.newPage();
  const problems: string[] = [];
  page.on('pageerror', (e: Error) => problems.push(`pageerror: ${e.message}`));
  // The bridge answers a command the daemon refuses with HTTP 422 (the refusal is the body); Chromium logs
  // that response as a console error. In the app a refusal is a rejected invoke, not an error, so those
  // are kept apart (`refused`) and every other console error fails the journey.
  const refused: string[] = [];
  page.on('response', (r: any) => {
    if (r.status() === 422 && new URL(r.url()).pathname.startsWith('/invoke/')) refused.push(new URL(r.url()).pathname.slice(8));
  });
  page.on('console', (m: any) => {
    if (m.type() !== 'error') return;
    if (/Failed to load resource: the server responded with a status of 422/.test(m.text())) return;
    problems.push(`console.error: ${m.text()}`);
  });
  await page.addInitScript((preset: CorePreset) => ((window as any).__uiAppPreset = preset), core);
  await page.addInitScript(shim);
  // The query selects the HTTP bridge; the fragment carries the bridge's token (never sent to a server).
  await page.goto(`${bridge.url.replace(/\/$/, '')}/?bridge=http#token=${bridge.token}`);
  await visible(page.locator('.navigation-sidebar').first(), 30_000);
  /** No page error, no console error, and no core command the stand-in does not model; then close. */
  const finish = async () => {
    if (refused.length) console.log(`  commands the daemon refused (shown in the UI as refusals): ${[...new Set(refused)].join(', ')}`);
    expect(await page.evaluate(() => (window as any).__uiApp.unanswered())).toEqual([]);
    expect(problems).toEqual([]);
    await context.close();
  };
  return { page, context, problems, finish };
}

/** Set by each journey when it finished; a journey that needs an earlier one stops at once without it. */
const finished = new Set<string>();
const needs = (journey: string) => {
  if (!finished.has(journey)) throw new Error(`the earlier journey "${journey}" did not finish; this one depends on it`);
};

describe('against the rig: a fresh install signs in for real', () => {
  test('wizard first, the prompt after it, Sign in through the Worker and the identity provider, the first-sync confirmation, then email, workspace, role and People', async () => {
    const { page, context, finish } = await openApp({ identity: 'filled' });
    const wizard = page.locator('.onboarding-dialog');
    await text(wizard.locator('h2'), 'Add NodeSpace to your terminal?');
    // The real daemon reports signed out at once; the prompt waits for the wizard.
    await page.waitForTimeout(1500);
    expect(await page.getByTestId('first-launch-prompt').count()).toBe(0);
    await shot(page, 'Wizard open, the real daemon already signed out');
    await clickAt(page, btn(wizard, 'Next'));
    await text(wizard.locator('h2'), "You're all set!");
    await clickAt(page, btn(wizard, 'Open NodeSpace'));
    await gone(wizard);
    const prompt = page.getByTestId('first-launch-prompt');
    await text(prompt, 'Sign in to sync');
    await shot(page, 'After the wizard, the prompt from the real daemon');

    // The identity provider will answer as O; the daemon opens the Worker's sign-in page.
    await fetch(`${SUPA_URL}/__e2e/user`, { method: 'POST', body: JSON.stringify(O) });
    await clickAt(page, btn(prompt, 'Sign in'));
    const link = page.locator('#web-harness-signin-link');
    await visible(link);
    const url = await link.getAttribute('href');
    expect(url).toContain(new URL(need('WORKER_ORIGIN')).host);

    // The person's browser: the Worker's pages, the provider, back to the daemon's loopback listener.
    const tab = await context.newPage();
    await tab.goto(url);
    await shot(tab, 'Worker sign-in page');
    await tab.getByRole('button', { name: 'Continue with Google', exact: true }).click();
    await tab.waitForURL(/127\.0\.0\.1:\d+\/cb/, { timeout: 30_000 });
    await shot(tab, 'Back at the app: the loopback page');
    await tab.close();

    const dialog = page.getByTestId('first-sync-dialog');
    await text(dialog, FIRST_SYNC_TITLE, 60_000);
    await text(page.getByTestId('first-sync-description'), WS_NAME);
    await shot(page, 'First-sync confirmation from the real daemon');
    await clickAt(page, btn(dialog, 'Confirm and start syncing'));
    await gone(dialog);

    await settings(page, 'Sync');
    await text(page.getByTestId('account-email'), O.email, 30_000);
    await text(page.getByTestId('account-workspace'), WS_NAME, 30_000);
    await text(page.getByTestId('account-role'), 'Owner', 30_000);
    await page.waitForFunction(() => /Connected|Syncing/.test(document.querySelector('[data-testid="account-status"]')?.textContent ?? ''), null, { timeout: 60_000 });
    const people = page.getByTestId('people-section');
    await visible(people, 30_000);
    await text(page.getByTestId('people-list'), O.email, 30_000);
    await shot(page, 'Settings, Sync: signed in, owner, People');

    // People: add a member by email; the database answers and the list shows the new row.
    await page.getByTestId('people-add-form').getByRole('textbox').fill(M);
    await clickAt(page, btn(page.getByTestId('people-add-form'), 'Add person'));
    await text(page.getByTestId('people-list'), M, 30_000);
    const rows = await lib.q(`select email, role, status from ${SCHEMA}.allowed_emails where email = $1`, [M]);
    expect(rows[0]).toMatchObject({ email: M, role: 'member' });
    await shot(page, 'People: a member added through the database');

    // Labs: the same card in core's collaboration slot.
    await settings(page, 'Labs');
    await text(page.getByTestId('account-email'), O.email);
    await finish();
    finished.add('signed in');
  }, 240_000);

  test('two people: M signs in on a second device, a conflict reaches O as a toast, O removes M and M sees the removed notice', async () => {
    needs('signed in');
    const MEMBER = { id: '00000000-0000-4000-8000-0000000000e2', email: M };
    const dM = new lib.Daemon('uim', join(import.meta.dir, '../..'), DAEMON_BIN);
    await dM.start();
    const bM = await startBridge({ daemon: connectDaemon(dM.sock), surface: pluginSurface(), staticDir: siteDir, port: 0, openFile: dM.urlFile });
    try {
      // M signs in through the app on the second device (M was added by O in the first journey).
      // A device whose onboarding is done: the sign-in prompt opens at once.
      const m = await openApp({ onboardingCompleted: true, identity: 'filled' }, bM);
      await fetch(`${SUPA_URL}/__e2e/user`, { method: 'POST', body: JSON.stringify(MEMBER) });
      const mPrompt = m.page.getByTestId('first-launch-prompt');
      await text(mPrompt, 'Sign in to sync', 30_000);
      await clickAt(m.page, btn(mPrompt, 'Sign in'));
      const link = m.page.locator('#web-harness-signin-link');
      await visible(link);
      const tab = await m.context.newPage();
      await tab.goto(await link.getAttribute('href'));
      await tab.getByRole('button', { name: 'Continue with Google', exact: true }).click();
      await tab.waitForURL(/127\.0\.0\.1:\d+\/cb/, { timeout: 30_000 });
      await tab.close();
      const mDialog = m.page.getByTestId('first-sync-dialog');
      await text(mDialog, FIRST_SYNC_TITLE, 60_000);
      await clickAt(m.page, btn(mDialog, 'Confirm and start syncing'));
      await gone(mDialog);
      await settings(m.page, 'Sync');
      await text(m.page.getByTestId('account-role'), 'Member', 60_000);
      await shot(m.page, 'M signed in on a second device: member');

      // A conflict O loses: O's push is held, M's newer edit lands first (version OCC).
      const o = await openApp({ onboardingCompleted: true, identity: 'filled' });
      await settings(o.page, 'Sync');
      await text(o.page.getByTestId('account-email'), O.email, 30_000);
      const created = await daemon.client.call('node', 'CreateNode', { nodeType: 'text', content: 'shared note (ui-app)' });
      const id = created.nodeId as string;
      const onM = async () => (await dM.client.call('node', 'GetNode', { nodeId: id }).catch(() => null))?.nodeData?.content;
      await lib.until("O's note on M's device", async () => (await onM()) === 'shared note (ui-app)', 60_000, 1000);
      await fetch(`${SUPA_URL}/__e2e/delay`, { method: 'POST', body: JSON.stringify({ dev: 'ui', ms: 6000 }) });
      try {
        await lib.sleep(1500);
        await daemon.client.call('node', 'UpdateNode', { nodeId: id, content: "O's older edit" });
        await lib.sleep(1500);
        await dM.client.call('node', 'UpdateNode', { nodeId: id, content: "M's newer edit" });
        await text(o.page.getByTestId('conflict-toast'), CONFLICT_TEXT, 120_000);
        await shot(o.page, "Conflict toast on O's screen");
      } finally {
        await fetch(`${SUPA_URL}/__e2e/delay`, { method: 'POST', body: JSON.stringify({ dev: 'ui', ms: 0 }) });
      }

      // O removes M in People; M's daemon learns it on its next write and M's screen says so.
      await clickAt(o.page, o.page.getByTestId('people-row').filter({ hasText: M }).getByRole('button', { name: 'Remove', exact: true }));
      await clickAt(o.page, btn(o.page.getByTestId('people-confirm'), 'Remove'));
      await text(o.page.getByTestId('people-list'), 'Removed', 30_000);
      await shot(o.page, 'O removed M in People');
      await dM.client.call('node', 'CreateNode', { nodeType: 'text', content: 'M writes after the removal (ui-app)' }).catch(() => undefined);
      await visible(m.page.locator('[data-testid="workspace-notice"][data-kind="removed"]'), 5 * 60_000);
      await text(m.page.getByTestId('workspace-notice-note'), REMOVED_NOTE);
      await text(m.page.getByTestId('account-status'), 'Removed from the workspace');
      await shot(m.page, "Removed notice on M's screen");
      await o.finish();
      await m.finish();
    } finally {
      await bM.stop();
      await dM.stop();
    }
  }, 10 * 60_000);

  test('the operator suspends the workspace: the suspended notice and the card follow the real daemon', async () => {
    needs('signed in');
    const { page, finish } = await openApp({ onboardingCompleted: true, identity: 'filled' });
    await settings(page, 'Sync');
    await text(page.getByTestId('account-email'), O.email, 30_000);
    await lib.asRole('nodespace_operator', `select ${SCHEMA}.suspend_tenant()`);
    try {
      // A local write the database refuses is how the daemon learns of it quickly.
      await daemon.client.call('node', 'CreateNode', { nodeType: 'text', content: 'written while suspended (ui-app)' });
      const notice = page.locator('[data-testid="workspace-notice"][data-kind="suspended"]');
      await visible(notice, 7 * 60_000);
      // The message is the daemon's own text; the note is the app's, the same whatever the daemon says.
      await text(page.getByTestId('workspace-notice-note'), SUSPENDED_NOTE);
      await text(page.getByTestId('account-status'), 'Suspended');
      await shot(page, 'Suspended workspace: notice and card');
    } finally {
      await lib.asRole('nodespace_operator', `select ${SCHEMA}.reactivate_tenant()`);
    }
    await finish();
  }, 8 * 60_000);
});
