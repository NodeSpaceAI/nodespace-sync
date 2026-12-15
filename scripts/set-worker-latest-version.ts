#!/usr/bin/env bun
/**
 * Sets the version the update banner and the download page offer: the Worker variables
 * SYNC_LATEST_VERSION and SYNC_LATEST_SHA256 (the Worker answers GET /sync/latest-version and
 * renders the page from them). The release workflow runs it for the production Worker and the
 * dev Worker after the installer is published; an operator can run it by hand the same way.
 *
 *   bun scripts/set-worker-latest-version.ts verify-release --repo <owner/name> --version <x.y.z> --sha256 <hex>
 *       The release v<version> of the public releases repository is published (not a draft, not a
 *       prerelease, not a test build), it is the repository's latest release (the one the download
 *       link serves), its NodeSpace-Sync.pkg.sha256 names <hex>, and the NodeSpace-Sync.pkg anyone
 *       downloads hashes to <hex>. Read-only, no token.
 *
 *   bun scripts/set-worker-latest-version.ts check --account-id <id> --script <name>
 *       The token can read the Worker, it is the Sync Worker, and one version serves all its
 *       traffic and is its latest version. Read-only; the release workflow runs it before the build
 *       so a bad token fails early.
 *
 *   bun scripts/set-worker-latest-version.ts set --account-id <id> --script <name> --origin <https://host>
 *                                                --version <x.y.z> --sha256 <hex> [--execute]
 *       Dry run by default: prints what the Worker answers now and what would change. With
 *       --execute it changes only those two variables, adding them when the Worker has none yet
 *       (the code is not uploaded; every other binding is inherited). The settings change replaces
 *       the whole binding list and inherits from the latest uploaded version, so it is refused
 *       unless one version serves 100% of the traffic and that version is the latest; afterwards
 *       the bindings are read again and must be the same names and types as before, the Worker
 *       must serve the new version alone, /healthz must answer, and <origin>/sync/latest-version
 *       must answer the version with the checksum on the page. Any failure after the change prints
 *       the version that served before and the command that rolls back to it.
 *       Idempotent: a Worker already on the version with that checksum is left alone. Never
 *       backwards: a Worker on a newer version is left alone.
 *
 * The Cloudflare API token comes from CLOUDFLARE_API_TOKEN (Workers Scripts: Edit on the account
 * that holds the Worker). It is sent only in the Authorization header and never printed.
 */
// What the release workflow writes into a test build's notes.
import { TEST_BUILD_MARKERS } from './lib/previous-release';

export const VERSION_RE = /^[0-9]+(\.[0-9]+){1,3}$/;
export const SHA256_RE = /^[0-9a-f]{64}$/;
export const ACCOUNT_RE = /^[0-9a-f]{32}$/;
export const SCRIPT_RE = /^[a-z0-9][a-z0-9_-]{0,62}$/;
export const RELEASES_REPO_RE = /^[A-Za-z0-9-]{1,39}\/[A-Za-z0-9._-]{1,100}$/;
export const VERSION_VAR = 'SYNC_LATEST_VERSION';
export const SHA256_VAR = 'SYNC_LATEST_SHA256';

const API = 'https://api.cloudflare.com/client/v4';

// ── Pure decisions (scripts/set-worker-latest-version.test.ts) ──────────────────────────────

/** Compares two dotted numeric versions; a missing part counts as 0. */
export function compareVersions(a: string, b: string): number {
  const x = a.split('.').map(Number);
  const y = b.split('.').map(Number);
  for (let i = 0; i < Math.max(x.length, y.length); i++) {
    const d = (x[i] ?? 0) - (y[i] ?? 0);
    if (d !== 0) return d < 0 ? -1 : 1;
  }
  return 0;
}

/**
 * What the Worker answers now: the version (a leading `v` dropped, as the app reads it) for a 200,
 * null for the 503 a blank variable gives. Anything else is an error, never "no version": a
 * Worker that cannot be read must not be taken as blank and overwritten.
 */
export function parseLatestAnswer(status: number, body: string): string | null {
  if (status === 503) {
    let code: unknown;
    try {
      code = JSON.parse(body).error;
    } catch {
      /* falls through */
    }
    if (code === 'sync_version_unconfigured') return null;
  }
  if (status !== 200) throw new Error(`GET /sync/latest-version answered ${status}`);
  let v: unknown;
  try {
    v = JSON.parse(body).version;
  } catch {
    throw new Error('GET /sync/latest-version answered something that is not JSON');
  }
  if (typeof v !== 'string') throw new Error('GET /sync/latest-version has no version field');
  const version = v.trim().replace(/^v/, '');
  if (!VERSION_RE.test(version)) throw new Error(`GET /sync/latest-version answered a version that is not x.y.z: ${JSON.stringify(v)}`);
  return version;
}

export type Decision =
  | { action: 'set'; reason: string }
  | { action: 'leave'; reason: string };

/** `pageShowsSha` is whether the download page shows the release's checksum now. */
export function decide(current: string | null, pageShowsSha: boolean, next: string): Decision {
  if (current === null) return { action: 'set', reason: `the Worker offers no version yet; set ${next}` };
  const c = compareVersions(current, next);
  if (c > 0) return { action: 'leave', reason: `the Worker already offers ${current}, newer than ${next}; a version never moves backwards` };
  if (c === 0 && pageShowsSha) return { action: 'leave', reason: `the Worker already offers ${next} with its checksum` };
  if (c === 0) return { action: 'set', reason: `the Worker offers ${next} without this checksum; set the checksum` };
  return { action: 'set', reason: `the Worker offers ${current}; set ${next}` };
}

export interface Binding {
  name: string;
  type: string;
  [k: string]: unknown;
}

/**
 * What makes a Worker the Sync Worker, whatever else it holds: its Supabase project and public
 * origin variables and its sign-in code store (the cloud repository's wrangler.toml and the dev
 * template both declare them).
 */
export const SYNC_WORKER_SIGNATURE: [string, string][] = [
  ['SUPABASE_URL', 'plain_text'],
  ['PUBLIC_ORIGIN', 'plain_text'],
  ['PENDING_CODES', 'kv_namespace'],
];

/** A binding's identity for the before/after comparison: its name and type, never its value. */
export function bindingShape(bindings: Binding[]): string[] {
  return bindings.map((b) => `${b.name}:${b.type}`).sort();
}

/**
 * The binding list for the settings change, which replaces the whole list: the two variables as
 * plain text, every other binding inherited unchanged (secrets cannot be read back, and nothing
 * else is meant to change). The two variables are added when the Worker has neither (its
 * wrangler.toml does not declare them and a deploy keeps what this script set). Refuses a Worker
 * without the Sync Worker's signature, and one where either variable is not plain text: guessing
 * would be wrong.
 */
export function planBindings(current: Binding[], version: string, sha256: string): Binding[] {
  if (!VERSION_RE.test(version)) throw new Error(`the version is not x.y.z: ${version}`);
  if (!SHA256_RE.test(sha256)) throw new Error('the checksum is not 64 lowercase hex digits');
  const names = new Set<string>();
  for (const b of current) {
    if (typeof b.name !== 'string' || !b.name) throw new Error('the Worker has a binding without a name');
    if (names.has(b.name)) throw new Error(`the Worker has two bindings named ${b.name}`);
    names.add(b.name);
  }
  const missing = SYNC_WORKER_SIGNATURE.filter(([n, t]) => !current.some((b) => b.name === n && b.type === t));
  if (missing.length) {
    throw new Error(`the Worker has no ${missing.map(([n, t]) => `${t} ${n}`).join(', ')}; is this the Sync Worker?`);
  }
  for (const name of [VERSION_VAR, SHA256_VAR]) {
    const b = current.find((x) => x.name === name);
    if (b && b.type !== 'plain_text') throw new Error(`the Worker's ${name} is a ${b.type}, not a plain-text variable`);
  }
  const out: Binding[] = current.map((b) => {
    if (b.name === VERSION_VAR) return { type: 'plain_text', name: VERSION_VAR, text: version };
    if (b.name === SHA256_VAR) return { type: 'plain_text', name: SHA256_VAR, text: sha256 };
    return { type: 'inherit', name: b.name };
  });
  if (!names.has(VERSION_VAR)) out.push({ type: 'plain_text', name: VERSION_VAR, text: version });
  if (!names.has(SHA256_VAR)) out.push({ type: 'plain_text', name: SHA256_VAR, text: sha256 });
  return out;
}

/** The names and types the Worker must have after the change: those before, plus the two variables. */
export function expectedShapeAfter(before: Binding[]): string[] {
  const add = [VERSION_VAR, SHA256_VAR].filter((n) => !before.some((b) => b.name === n)).map((name) => ({ name, type: 'plain_text' }));
  return bindingShape([...before, ...add]);
}

/** The deployment serving traffic (the first in Cloudflare's list) and the latest uploaded version. */
export interface Serving {
  deploymentId: string;
  versions: { version_id: string; percentage: number }[];
  latestVersionId: string;
}

/**
 * The settings change inherits from the latest uploaded version, so it is made only when that is
 * exactly what serves: one version at 100% (no gradual deployment) that is the latest (no rollback
 * in effect, no uploaded version waiting to be deployed). Returns the serving version id.
 */
export function servingVersion(s: Serving, script: string): string {
  if (s.versions.length !== 1 || s.versions[0].percentage !== 100) {
    throw new Error(`the Worker ${script} is split across versions (${s.versions.map((v) => `${v.version_id} at ${v.percentage}%`).join(', ')}); finish or undo that deployment first`);
  }
  const live = s.versions[0].version_id;
  if (live !== s.latestVersionId) {
    throw new Error(`the Worker ${script} serves version ${live} but its latest uploaded version is ${s.latestVersionId} (a rollback, or an upload not deployed); a settings change would build on ${s.latestVersionId}, so deploy the version you want first`);
  }
  return live;
}

/** How to put back the version that served before the change. */
export function rollbackHelp(account: string, script: string, previousVersionId: string): string {
  return (
    `Roll back to the version that served before: npx wrangler rollback ${previousVersionId} --name ${script} ` +
    `(or POST ${API}/accounts/${account}/workers/scripts/${script}/deployments with ` +
    `{"strategy":"percentage","versions":[{"version_id":"${previousVersionId}","percentage":100}]})`
  );
}

/** What `GET repos/<repo>/releases/tags/v<version>` answered, reduced to what is checked. */
export interface ReleaseInfo {
  tag_name: string;
  draft: boolean;
  prerelease: boolean;
  body: string | null;
  assets: { name: string }[];
}

/** The release is the real, published one: a test build or a draft never reaches the banner. */
export function checkRelease(r: ReleaseInfo, version: string): string[] {
  const bad: string[] = [];
  if (r.tag_name !== `v${version}`) bad.push(`the release is tagged ${r.tag_name}, not v${version}`);
  if (r.draft) bad.push('the release is a draft');
  if (r.prerelease) bad.push('the release is a prerelease');
  const body = r.body ?? '';
  for (const m of TEST_BUILD_MARKERS) if (body.includes(m)) bad.push(`the release notes say "${m}" (a test build)`);
  const names = new Set(r.assets.map((a) => a.name));
  for (const n of ['NodeSpace-Sync.pkg', 'NodeSpace-Sync.pkg.sha256']) if (!names.has(n)) bad.push(`the release has no ${n}`);
  return bad;
}

/** The checksum file is `shasum -a 256` output: `<hex>  NodeSpace-Sync.pkg`. */
export function parseShaFile(text: string): string {
  const m = text.trim().match(/^([0-9a-f]{64})\s+\*?NodeSpace-Sync\.pkg$/);
  if (!m) throw new Error('NodeSpace-Sync.pkg.sha256 is not "<64 hex>  NodeSpace-Sync.pkg"');
  return m[1];
}

/** `--name value` pairs; an unknown flag or a flag without a value is an error. */
export function parseArgs(argv: string[], known: string[]): { values: Map<string, string>; execute: boolean } {
  const values = new Map<string, string>();
  let execute = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--execute') {
      execute = true;
      continue;
    }
    const name = a.startsWith('--') ? a.slice(2) : '';
    if (!known.includes(name)) throw new Error(`unknown argument ${a}`);
    const v = argv[i + 1];
    if (v === undefined || v.startsWith('--')) throw new Error(`${a} needs a value`);
    values.set(name, v);
    i++;
  }
  return { values, execute };
}

// ── Network (through `Io`, so the tests drive every command with a fake fetch) ────────────────

export interface Io {
  fetch: (url: string, init?: RequestInit) => Promise<Response>;
  sleep: (ms: number) => Promise<void>;
  now: () => number;
  log: (line: string) => void;
  /** The Cloudflare API token (set and check only). Sent in the Authorization header, never logged. */
  token?: string;
  /** A GitHub token for the release read (verify-release only); optional, the repository is public. */
  githubToken?: string;
}

function token(io: Io): string {
  const t = io.token?.trim();
  if (!t) throw new Error('CLOUDFLARE_API_TOKEN is empty or unset');
  return t;
}

/** Cloudflare's error list, codes and messages only (they never echo the token). */
async function cfErrors(res: Response): Promise<string> {
  try {
    const j: any = await res.json();
    const errs = (j?.errors ?? []).map((e: any) => `${e.code}: ${e.message}`).join('; ');
    return errs || `HTTP ${res.status}`;
  } catch {
    return `HTTP ${res.status}`;
  }
}

export function settingsUrl(account: string, script: string): string {
  return `${API}/accounts/${account}/workers/scripts/${script}/settings`;
}

async function readBindings(io: Io, account: string, script: string): Promise<Binding[]> {
  const res = await io.fetch(settingsUrl(account, script), { headers: { Authorization: `Bearer ${token(io)}` }, signal: AbortSignal.timeout(30_000) });
  if (!res.ok) throw new Error(`could not read the settings of the Worker ${script}: ${await cfErrors(res)}`);
  const j: any = await res.json();
  const bindings = j?.result?.bindings;
  if (!Array.isArray(bindings)) throw new Error(`the settings of the Worker ${script} have no binding list`);
  return bindings;
}

async function cfGet(io: Io, url: string, what: string): Promise<any> {
  const res = await io.fetch(url, { headers: { Authorization: `Bearer ${token(io)}` }, signal: AbortSignal.timeout(30_000) });
  if (!res.ok) throw new Error(`could not read ${what}: ${await cfErrors(res)}`);
  return ((await res.json()) as any)?.result;
}

/** The active deployment (Cloudflare lists it first) and the latest uploaded version (listed first). */
async function readServing(io: Io, account: string, script: string): Promise<Serving> {
  const base = `${API}/accounts/${account}/workers/scripts/${script}`;
  const deployments = (await cfGet(io, `${base}/deployments`, `the deployments of the Worker ${script}`))?.deployments;
  const active = Array.isArray(deployments) ? deployments[0] : undefined;
  if (!active || typeof active.id !== 'string' || !Array.isArray(active.versions) || active.versions.length === 0) {
    throw new Error(`the Worker ${script} has no active deployment`);
  }
  const items = (await cfGet(io, `${base}/versions?page=1&per_page=1`, `the versions of the Worker ${script}`))?.items;
  const latest = Array.isArray(items) ? items[0]?.id : undefined;
  if (typeof latest !== 'string') throw new Error(`the Worker ${script} lists no version`);
  return { deploymentId: active.id, versions: active.versions, latestVersionId: latest };
}

async function writeBindings(io: Io, account: string, script: string, bindings: Binding[]): Promise<void> {
  const form = new FormData();
  form.append('settings', new Blob([JSON.stringify({ bindings })], { type: 'application/json' }));
  const res = await io.fetch(settingsUrl(account, script), { method: 'PATCH', headers: { Authorization: `Bearer ${token(io)}` }, body: form, signal: AbortSignal.timeout(60_000) });
  if (!res.ok) throw new Error(`the Worker ${script} refused the change: ${await cfErrors(res)}`);
}

async function currentAnswer(io: Io, origin: string): Promise<{ version: string | null; pageShowsSha: (sha: string) => boolean }> {
  const bust = `nocache=${io.now()}`;
  const v = await io.fetch(`${origin}/sync/latest-version?${bust}`, { headers: { 'Cache-Control': 'no-cache' }, signal: AbortSignal.timeout(30_000) });
  const version = parseLatestAnswer(v.status, await v.text());
  let page = '';
  if (version !== null) {
    const p = await io.fetch(`${origin}/?${bust}`, { headers: { 'Cache-Control': 'no-cache' }, signal: AbortSignal.timeout(30_000) });
    if (!p.ok) throw new Error(`GET ${origin}/ answered ${p.status}`);
    page = await p.text();
  }
  return { version, pageShowsSha: (sha) => page.includes(sha) };
}

async function sha256Of(io: Io, url: string): Promise<string> {
  const res = await io.fetch(url, { redirect: 'follow', signal: AbortSignal.timeout(600_000) });
  if (!res.ok || !res.body) throw new Error(`GET ${url} answered ${res.status}`);
  const h = new Bun.CryptoHasher('sha256');
  for await (const chunk of res.body) h.update(chunk);
  return h.digest('hex');
}

// ── Commands ────────────────────────────────────────────────────────────────────────────────

/** How long `set --execute` waits for the Worker to answer the new version. */
export const SETTLE_MS = 180_000;
const POLL_MS = 10_000;

export async function verifyPublished(io: Io, repo: string, version: string, sha: string): Promise<void> {
  const headers: Record<string, string> = { Accept: 'application/vnd.github+json' };
  if (io.githubToken) headers.Authorization = `Bearer ${io.githubToken}`;
  const res = await io.fetch(`https://api.github.com/repos/${repo}/releases/tags/v${version}`, { headers, signal: AbortSignal.timeout(30_000) });
  if (!res.ok) throw new Error(`release v${version} of ${repo} could not be read (HTTP ${res.status})`);
  const bad = checkRelease((await res.json()) as ReleaseInfo, version);
  if (bad.length) throw new Error(`release v${version} of ${repo} is not a published real release: ${bad.join('; ')}`);
  // The download link serves the repository's latest release; the banner must name the same one.
  const latest = await io.fetch(`https://api.github.com/repos/${repo}/releases/latest`, { headers, signal: AbortSignal.timeout(30_000) });
  if (!latest.ok) throw new Error(`the latest release of ${repo} could not be read (HTTP ${latest.status})`);
  const latestTag = ((await latest.json()) as { tag_name?: unknown }).tag_name;
  if (latestTag !== `v${version}`) throw new Error(`the latest release of ${repo} is ${String(latestTag)}, not v${version}: the download link would serve another version than the banner names`);
  const base = `https://github.com/${repo}/releases/download/v${version}`;
  const shaRes = await io.fetch(`${base}/NodeSpace-Sync.pkg.sha256`, { redirect: 'follow', signal: AbortSignal.timeout(60_000) });
  if (!shaRes.ok) throw new Error(`NodeSpace-Sync.pkg.sha256 of v${version} answered ${shaRes.status}`);
  const published = parseShaFile(await shaRes.text());
  if (published !== sha) throw new Error(`the published NodeSpace-Sync.pkg.sha256 (${published}) is not the checksum of the build (${sha})`);
  const downloaded = await sha256Of(io, `${base}/NodeSpace-Sync.pkg`);
  if (downloaded !== sha) throw new Error(`the published NodeSpace-Sync.pkg hashes to ${downloaded}, not ${sha}`);
  io.log(`Release v${version} of ${repo} is published; its package and checksum file agree on ${sha}.`);
}

export async function checkWorker(io: Io, account: string, script: string): Promise<void> {
  // planBindings with placeholder values runs the same shape checks the real change runs.
  planBindings(await readBindings(io, account, script), '0.0.0', '0'.repeat(64));
  const live = servingVersion(await readServing(io, account, script), script);
  io.log(`The token can read the Worker ${script}: it is the Sync Worker and version ${live} serves all its traffic and is its latest.`);
}

export interface SetOptions {
  account: string;
  script: string;
  origin: string;
  version: string;
  sha: string;
  execute: boolean;
}

/** What `set` did: left the Worker alone, would change it (dry run), or changed it. */
export type SetOutcome = 'left' | 'dry-run' | 'changed';

export async function setLatest(io: Io, o: SetOptions): Promise<SetOutcome> {
  const now = await currentAnswer(io, o.origin);
  const d = decide(now.version, now.pageShowsSha(o.sha), o.version);
  io.log(`${o.script} (${o.origin}): ${d.reason}.`);
  if (d.action === 'leave') return 'left';

  const before = await readBindings(io, o.account, o.script);
  const bindings = planBindings(before, o.version, o.sha);
  const previous = servingVersion(await readServing(io, o.account, o.script), o.script);
  const inherited = bindings.filter((b) => b.type === 'inherit').map((b) => b.name).join(', ') || 'nothing else';
  const added = [VERSION_VAR, SHA256_VAR].filter((n) => !before.some((b) => b.name === n));
  if (!o.execute) {
    io.log(`Dry run: version ${previous} serves; would set ${VERSION_VAR}=${o.version} and ${SHA256_VAR}=${o.sha}${added.length ? ` (adding ${added.join(', ')})` : ''}; inherit ${inherited}. Add --execute to change it.`);
    return 'dry-run';
  }
  io.log(`Version ${previous} serves ${o.script}. ${rollbackHelp(o.account, o.script, previous)}`);
  await writeBindings(io, o.account, o.script, bindings);
  io.log(`Changed ${VERSION_VAR} and ${SHA256_VAR} on ${o.script}${added.length ? ` (added ${added.join(', ')})` : ''} (inherited: ${inherited}); checking the result.`);
  try {
    await checkAfter(io, o, before, previous);
  } catch (e) {
    throw new Error(`${(e as Error).message}. ${rollbackHelp(o.account, o.script, previous)}`);
  }
  io.log(`${o.origin}/sync/latest-version answers ${o.version} and the page shows ${o.sha}.`);
  return 'changed';
}

/**
 * After the change: the bindings are the same names and types as before (plus the two variables),
 * one new version serves all the traffic, /healthz answers, and the Worker offers the version with
 * its checksum. The two public routes use no secret and no store, so the binding comparison is what
 * catches a binding the change lost.
 */
async function checkAfter(io: Io, o: SetOptions, before: Binding[], previous: string): Promise<void> {
  const want = expectedShapeAfter(before);
  const got = bindingShape(await readBindings(io, o.account, o.script));
  const lost = want.filter((x) => !got.includes(x));
  const extra = got.filter((x) => !want.includes(x));
  if (lost.length || extra.length) {
    throw new Error(`the Worker ${o.script}'s bindings changed: ${[...lost.map((x) => `missing ${x}`), ...extra.map((x) => `unexpected ${x}`)].join(', ')}`);
  }
  const serving = await readServing(io, o.account, o.script);
  if (serving.versions.length !== 1 || serving.versions[0].percentage !== 100 || serving.versions[0].version_id === previous) {
    throw new Error(`the change did not deploy one new version to all traffic (serving: ${serving.versions.map((v) => `${v.version_id} at ${v.percentage}%`).join(', ')})`);
  }
  const health = await io.fetch(`${o.origin}/healthz?nocache=${io.now()}`, { signal: AbortSignal.timeout(30_000) });
  if (!health.ok) throw new Error(`${o.origin}/healthz answered ${health.status} after the change`);
  io.log(`The bindings are unchanged but for the two variables; version ${serving.versions[0].version_id} serves all traffic; waiting for ${o.origin} to answer ${o.version}.`);
  const deadline = io.now() + SETTLE_MS;
  for (;;) {
    const after = await currentAnswer(io, o.origin);
    if (after.version === o.version && after.pageShowsSha(o.sha)) break;
    if (io.now() > deadline) {
      throw new Error(`${o.origin} still answers ${after.version ?? 'no version'}${after.version === o.version ? ' without the checksum on the page' : ''} three minutes after the change`);
    }
    await io.sleep(POLL_MS);
  }
}

// ── Command line ────────────────────────────────────────────────────────────────────────────

function need(values: Map<string, string>, name: string, re: RegExp, what: string): string {
  const v = values.get(name)?.trim() ?? '';
  if (!re.test(v)) throw new Error(`--${name} must be ${what}`);
  return v;
}

export function parseOrigin(value: string | undefined): string {
  let u: URL;
  try {
    u = new URL(value?.trim() ?? '');
  } catch {
    throw new Error('--origin must be an https address');
  }
  if (u.protocol !== 'https:' || u.pathname !== '/' || u.search || u.hash || u.username || u.password) throw new Error('--origin must be an https address with no path');
  return u.origin;
}

const ACCOUNT_WHAT = 'a 32-character lowercase hex Cloudflare account id';

export async function main(argv: string[], io: Io): Promise<void> {
  const [cmd, ...rest] = argv;
  if (cmd === 'verify-release') {
    const { values } = parseArgs(rest, ['repo', 'version', 'sha256']);
    await verifyPublished(io, need(values, 'repo', RELEASES_REPO_RE, 'a GitHub owner/name'), need(values, 'version', VERSION_RE, 'x.y.z'), need(values, 'sha256', SHA256_RE, '64 lowercase hex digits'));
  } else if (cmd === 'check') {
    const { values } = parseArgs(rest, ['account-id', 'script']);
    await checkWorker(io, need(values, 'account-id', ACCOUNT_RE, ACCOUNT_WHAT), need(values, 'script', SCRIPT_RE, 'a Worker script name'));
  } else if (cmd === 'set') {
    const { values, execute } = parseArgs(rest, ['account-id', 'script', 'origin', 'version', 'sha256']);
    await setLatest(io, {
      account: need(values, 'account-id', ACCOUNT_RE, ACCOUNT_WHAT),
      script: need(values, 'script', SCRIPT_RE, 'a Worker script name'),
      origin: parseOrigin(values.get('origin')),
      version: need(values, 'version', VERSION_RE, 'x.y.z'),
      sha: need(values, 'sha256', SHA256_RE, '64 lowercase hex digits'),
      execute,
    });
  } else {
    throw new Error('usage: set-worker-latest-version.ts verify-release|check|set [options] (see the header)');
  }
}

if (import.meta.main) {
  try {
    await main(process.argv.slice(2), {
      fetch: (url, init) => fetch(url, init),
      sleep: (ms) => Bun.sleep(ms),
      now: () => Date.now(),
      log: (line) => console.log(line),
      token: process.env.CLOUDFLARE_API_TOKEN,
      githubToken: process.env.GH_TOKEN,
    });
  } catch (e) {
    console.error(`error: ${(e as Error).message}`);
    process.exit(1);
  }
}
