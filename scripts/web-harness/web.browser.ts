// Web mode end to end (run with `bun run test:web-harness`, see README.md): the REAL Sync UI components in
// headless Chromium, over the HTTP bridge, over a REAL debug daemon started by start-daemon.sh, against the
// e2e rig (scratch Postgres, fake Supabase with its fake Google, the real Worker). A second Chromium page plays
// the person's own browser for the sign-in, ending on the daemon's FIXED loopback port.
//
// Needs the rig up (`scripts/e2e/run.sh up` with CLOUD_REPO set), a debug daemon (WEB_HARNESS_DAEMON, default
// target/debug/nodespaced) and the e2e env (`. scripts/e2e/env.sh`). Not named *.test.ts: a plain `bun test`
// must not pick it up.
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, rmSync } from 'fs';
import { createServer } from 'net';
import { tmpdir } from 'os';
import { join } from 'path';
import { pathToFileURL } from 'url';
import { sign } from '../e2e/gen-anon';
import { buildHarness, coreApp, pluginSurface } from '../ui-browser/harness';
import { FIRST_SYNC_TITLE } from '../../app/frontend/workspace-state';
import { startBridge, type Bridge } from './bridge';
import { connectDaemon } from './daemon';
import { SQL } from 'bun';

const ROOT = join(import.meta.dir, '..', '..');
const need = (k: string) => {
  const v = process.env[k];
  if (!v) throw new Error(`${k} is not set: source scripts/e2e/env.sh first`);
  return v;
};
const WORK = process.env.UI_BROWSER_DIR ?? join(tmpdir(), 'nodespace-sync-web-harness');
process.env.PLAYWRIGHT_BROWSERS_PATH ??= join(WORK, 'pw-browsers');
const DIR = process.env.WEB_HARNESS_DIR ?? `/private/tmp/nswh-test-${process.getuid!()}`;
const DAEMON = process.env.WEB_HARNESS_DAEMON ?? join(ROOT, 'target/debug/nodespaced');
const SCHEMA = 'tenant_wsweb';
const WS_NAME = 'Web Workspace';
const OWNER = { id: '00000000-0000-4000-8000-0000000000c1', email: 'owner@web.test' };
const NEWBIE = 'newbie@web.test';
const T = 20_000;

let browser: any;
let bridge: Bridge;
let daemon: ReturnType<typeof Bun.spawn> | undefined;
let signinPort = 0;
const pg = new SQL({ url: `postgres://postgres@127.0.0.1:${process.env.PGPORT ?? 55300}/postgres`, max: 1 });

const freePort = () => new Promise<number>((resolve) => {
  const s = createServer().listen(0, '127.0.0.1', () => { const p = (s.address() as any).port; s.close(() => resolve(p)); });
});
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

beforeAll(async () => {
  const supa = need('SUPA_URL');
  const worker = need('WORKER_ORIGIN');
  if (!existsSync(DAEMON)) throw new Error(`no daemon at ${DAEMON}: cargo build -p nodespaced-sync (through the machine slot wrapper)`);
  rmSync(DIR, { recursive: true, force: true });
  mkdirSync(WORK, { recursive: true });
  // the workspace and its owner, as the operator would provision them
  const p = Bun.spawnSync(['bash', join(ROOT, 'scripts/e2e/provision.sh'), SCHEMA, OWNER.id, WS_NAME], { env: { ...process.env, RESET: '1' } });
  if (p.exitCode !== 0) throw new Error('provision failed: ' + p.stderr.toString());
  await fetch(`${supa}/__e2e/user`, { method: 'POST', body: JSON.stringify(OWNER) });

  signinPort = await freePort();
  const anon = sign({ role: 'anon', iss: 'e2e', dev: 'web', exp: Math.floor(Date.now() / 1000) + 86400 }, need('JWT_SECRET'));
  daemon = Bun.spawn(['bash', join(import.meta.dir, 'start-daemon.sh'), DAEMON], {
    stdout: Bun.file(join(WORK, 'daemon.log')), stderr: Bun.file(join(WORK, 'daemon.log')),
    env: { PATH: process.env.PATH!, WEB_HARNESS_DIR: DIR, WEB_HARNESS_SIGNIN_PORT: String(signinPort), NODESPACED_SYNC_HOST: worker, NODESPACED_SYNC_SUPABASE_URL: supa, NODESPACED_SYNC_ANON_KEY: anon }
  });
  for (let i = 0; i < 120 && !existsSync(join(DIR, 'd.sock')); i++) await sleep(500);
  if (!existsSync(join(DIR, 'd.sock'))) throw new Error('the daemon did not create its socket; see ' + join(WORK, 'daemon.log'));

  await buildHarness(join(WORK, 'dist'), { bridge: 'switch' });
  bridge = await startBridge({ daemon: connectDaemon(join(DIR, 'd.sock')), surface: pluginSurface(), staticDir: join(WORK, 'dist'), openFile: join(DIR, 'open.url') });
  const playwright = await import(pathToFileURL(Bun.resolveSync('playwright', coreApp())).href);
  browser = await playwright.chromium.launch();
}, 300_000);

afterAll(async () => {
  await browser?.close();
  await bridge?.stop();
  daemon?.kill();
  await daemon?.exited;
  await pg.close();
  rmSync(DIR, { recursive: true, force: true });
});

describe('web mode against the rig', () => {
  test('sign in through the bridge and the fixed loopback port, confirm the first sync, add a person', async () => {
    const context = await browser.newContext({ viewport: { width: 1100, height: 900 } });
    const problems: string[] = [];
    const app = await context.newPage();
    app.on('pageerror', (e: Error) => problems.push(`pageerror: ${e.message}`));
    // The browser logs every non-2xx response; a command the daemon refuses (not signed in yet, a duplicate address)
    // answers 422 by design, so those lines are expected. Anything else is a problem.
    app.on('console', (m: any) => {
      if (m.type() === 'error' && !/status of 422 \(Unprocessable Entity\)/.test(m.text())) problems.push(`console.error: ${m.text()}`);
    });
    await app.goto(`${bridge.url}/#token=${bridge.token}`);
    await app.waitForSelector('body[data-ready="true"]');
    // the token left the address bar
    expect(app.url()).toBe(`${bridge.url}/`);

    // a fresh install: the first-launch prompt offers the sign-in (the account card alone says "not responding"
    // for a daemon that has not had a sign-in attempt yet: see the README's known findings)
    const prompt = app.getByTestId('first-launch-prompt');
    await prompt.waitFor({ timeout: T }).catch(async (e: Error) => {
      await app.screenshot({ path: join(WORK, 'web-failure.png') });
      throw new Error(`${e.message}; page says: ${(await app.innerText('body')).slice(0, 400)}; problems: ${problems.join(' | ')}`);
    });
    await prompt.getByRole('button', { name: 'Sign in', exact: true }).click();
    await app.getByTestId('account-signing-in').waitFor({ timeout: T });

    // the daemon's `open` shim handed the URL to the bridge, which shows it in the page
    const link = app.locator('#web-harness-signin-link');
    await link.waitFor({ timeout: T });
    const authorize = new URL((await link.getAttribute('href'))!);
    expect(authorize.origin).toBe(new URL(need('WORKER_ORIGIN')).origin);
    const redirect = new URL(authorize.searchParams.get('redirect_uri')!);
    expect(redirect.origin).toBe(`http://127.0.0.1:${signinPort}`);
    expect(redirect.pathname).toBe('/cb');

    // the person's own browser: the Worker's page, the fake Google, then the redirect to the daemon's fixed port
    const user = await context.newPage();
    await user.goto(authorize.toString());
    await user.getByRole('button', { name: /Continue with Google/ }).click();
    const picker = user.getByRole('button', { name: /Continue|Select|Open/ });
    await user.waitForURL((u: URL) => u.port === String(signinPort) || /\/select/.test(u.pathname), { timeout: T });
    if (/\/select/.test(new URL(user.url()).pathname)) await picker.first().click();
    await user.waitForURL((u: URL) => u.port === String(signinPort), { timeout: T });
    await user.close();

    // the app page follows the daemon's status: bound, then the first-sync confirmation names the workspace
    const dialog = app.getByTestId('first-sync-dialog');
    await dialog.waitFor({ timeout: 60_000 });
    expect((await dialog.innerText()).replace(/\s+/g, ' ')).toContain(FIRST_SYNC_TITLE);
    expect((await app.getByTestId('first-sync-description').innerText())).toContain(WS_NAME);
    await app.screenshot({ path: join(WORK, 'web-first-sync.png') });
    await dialog.getByRole('button', { name: 'Confirm and start syncing' }).click();
    await dialog.waitFor({ state: 'hidden', timeout: T });
    await app.getByTestId('account-status').filter({ hasText: /Syncing|Connected/ }).waitFor({ timeout: 60_000 });
    // the sign-in link is gone once the attempt is over
    expect(await app.locator('#web-harness-signin').count()).toBe(0);

    // add a person: the owner sees the people section; the database records the allow-list entry
    const section = app.getByTestId('people-section');
    await section.waitFor({ timeout: 60_000 });
    await app.locator('#people-email').fill(NEWBIE);
    await section.getByRole('button', { name: 'Add person', exact: true }).click();
    await app.getByTestId('people-notice').filter({ hasText: `${NEWBIE} was added.` }).waitFor({ timeout: T });
    const rows = await pg.unsafe(`select email, role, status from ${SCHEMA}.allowed_emails where email = $1`, [NEWBIE]);
    expect(rows).toEqual([{ email: NEWBIE, role: 'member', status: 'active' }]);
    await app.screenshot({ path: join(WORK, 'web-people.png') });

    // a refusal travels as the daemon's own message: adding the same address again
    await app.locator('#people-email').fill(NEWBIE);
    await section.getByRole('button', { name: 'Add person', exact: true }).click();
    await app.getByText(/already/i).first().waitFor({ timeout: T });

    expect(problems).toEqual([]);
    await context.close();
  }, 240_000);

  test('a taken sign-in port is refused with a clear message and the app shows it', async () => {
    // sign out first so a new attempt is possible, then hold the port ourselves
    const headers = { authorization: `Bearer ${bridge.token}`, 'content-type': 'application/json' };
    const out = await fetch(`${bridge.url}/invoke/sign_out`, { method: 'POST', headers, body: '{}' });
    expect(out.status).toBe(200);
    const holder = Bun.listen({ hostname: '127.0.0.1', port: signinPort, socket: { data() {} } });
    try {
      const r = await fetch(`${bridge.url}/invoke/sign_in`, { method: 'POST', headers, body: '{}' });
      // the attempt starts; the failure is reported on the status stream with the port in the detail
      expect(r.status).toBe(200);
      let detail = '';
      for (let i = 0; i < 40 && !detail.includes('already in use'); i++) {
        await sleep(250);
        const s = await (await fetch(`${bridge.url}/invoke/current_status`, { method: 'POST', headers, body: '{}' })).json();
        detail = s?.detail ?? '';
      }
      expect(detail).toContain('already in use');
      expect(detail).toContain(String(signinPort));
    } finally {
      holder.stop(true);
    }
  }, 60_000);
});
