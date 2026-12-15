// scripts/set-worker-latest-version.ts: the decisions are pure functions; the commands run against
// a fake fetch that plays the Cloudflare API, the Worker's two public routes and the releases
// repository. Nothing here touches the network.
import { describe, expect, test } from 'bun:test';
import {
  SETTLE_MS, checkRelease, compareVersions, decide, main, parseArgs, parseLatestAnswer, parseOrigin, parseShaFile, planBindings, settingsUrl, setLatest,
  type Binding, type Io, type ReleaseInfo,
} from './set-worker-latest-version';

const SHA = 'a'.repeat(64);
const OTHER_SHA = 'b'.repeat(64);
const ACCOUNT = '0123456789abcdef0123456789abcdef';
const TOKEN = 'cf-token-that-must-never-be-printed';
const ORIGIN = 'https://worker.example';

const WORKER_BINDINGS: Binding[] = [
  { name: 'SUPABASE_URL', type: 'plain_text', text: 'https://x.supabase.co' },
  { name: 'SYNC_LATEST_VERSION', type: 'plain_text', text: '0.1.19' },
  { name: 'SYNC_LATEST_SHA256', type: 'plain_text', text: OTHER_SHA },
  { name: 'SESSION_ENCRYPTION_KEY', type: 'secret_text' },
  { name: 'PENDING_CODES', type: 'kv_namespace', namespace_id: 'k' },
  { name: 'ADDRESS_RL', type: 'ratelimit' },
];

describe('versions', () => {
  test('compare numerically, part by part', () => {
    expect(compareVersions('0.1.10', '0.1.9')).toBe(1);
    expect(compareVersions('0.1.9', '0.1.10')).toBe(-1);
    expect(compareVersions('0.2.0', '0.2.0')).toBe(0);
    expect(compareVersions('1.0', '1.0.0')).toBe(0);
    expect(compareVersions('1.0.1', '1.0')).toBe(1);
  });
  test('the Worker answer: a version, blank (the 503 code), or an error', () => {
    expect(parseLatestAnswer(200, '{"version":"0.1.19"}')).toBe('0.1.19');
    expect(parseLatestAnswer(200, '{"version":"v0.1.19"}')).toBe('0.1.19');
    expect(parseLatestAnswer(503, '{"error":"sync_version_unconfigured"}')).toBeNull();
    // any other failure is never read as "no version yet" (that would be overwritten)
    expect(() => parseLatestAnswer(503, '{"error":"other"}')).toThrow();
    expect(() => parseLatestAnswer(429, '')).toThrow();
    expect(() => parseLatestAnswer(500, 'oops')).toThrow();
    expect(() => parseLatestAnswer(200, 'not json')).toThrow();
    expect(() => parseLatestAnswer(200, '{"version":"latest"}')).toThrow();
    expect(() => parseLatestAnswer(200, '{}')).toThrow();
  });
});

describe('decide', () => {
  test('blank or older: set', () => {
    expect(decide(null, false, '0.1.20').action).toBe('set');
    expect(decide('0.1.19', false, '0.1.20').action).toBe('set');
    expect(decide('0.1.19', true, '0.1.20').action).toBe('set');
  });
  test('the same version with its checksum: leave (a re-run changes nothing)', () => {
    expect(decide('0.1.20', true, '0.1.20').action).toBe('leave');
  });
  test('the same version without the checksum on the page: set (the checksum is repaired)', () => {
    expect(decide('0.1.20', false, '0.1.20').action).toBe('set');
  });
  test('newer: leave, never backwards', () => {
    const d = decide('0.1.21', true, '0.1.20');
    expect(d.action).toBe('leave');
    expect(d.reason).toContain('never moves backwards');
    expect(decide('0.2.0', false, '0.1.20').action).toBe('leave');
  });
});

describe('planBindings', () => {
  test('sets the two variables and inherits every other binding by name only', () => {
    const out = planBindings(WORKER_BINDINGS, '0.1.20', SHA);
    expect(out).toEqual([
      { type: 'inherit', name: 'SUPABASE_URL' },
      { type: 'plain_text', name: 'SYNC_LATEST_VERSION', text: '0.1.20' },
      { type: 'plain_text', name: 'SYNC_LATEST_SHA256', text: SHA },
      { type: 'inherit', name: 'SESSION_ENCRYPTION_KEY' },
      { type: 'inherit', name: 'PENDING_CODES' },
      { type: 'inherit', name: 'ADDRESS_RL' },
    ]);
  });
  test('refuses a Worker without both plain-text variables, or with a confusing binding list', () => {
    expect(() => planBindings(WORKER_BINDINGS.filter((b) => b.name !== 'SYNC_LATEST_SHA256'), '0.1.20', SHA)).toThrow('SYNC_LATEST_SHA256');
    expect(() => planBindings(WORKER_BINDINGS.map((b) => (b.name === 'SYNC_LATEST_VERSION' ? { name: b.name, type: 'secret_text' } : b)), '0.1.20', SHA)).toThrow('SYNC_LATEST_VERSION');
    expect(() => planBindings([...WORKER_BINDINGS, { name: 'ADDRESS_RL', type: 'ratelimit' }], '0.1.20', SHA)).toThrow('two bindings');
    expect(() => planBindings([...WORKER_BINDINGS, { name: '', type: 'inherit' }], '0.1.20', SHA)).toThrow('without a name');
  });
  test('refuses a malformed version or checksum', () => {
    expect(() => planBindings(WORKER_BINDINGS, 'v0.1.20', SHA)).toThrow();
    expect(() => planBindings(WORKER_BINDINGS, '0.1.20', SHA.toUpperCase())).toThrow();
    expect(() => planBindings(WORKER_BINDINGS, '0.1.20', SHA.slice(1))).toThrow();
  });
});

describe('the published release', () => {
  const good: ReleaseInfo = {
    tag_name: 'v0.1.20',
    draft: false,
    prerelease: false,
    body: 'NodeSpace Sync 0.1.20 for Apple Silicon Macs. Signed and notarized by Apple. SHA-256: ' + SHA,
    assets: [{ name: 'NodeSpace-Sync.pkg' }, { name: 'NodeSpace-Sync.pkg.sha256' }],
  };
  test('a published, notarized release passes', () => {
    expect(checkRelease(good, '0.1.20')).toEqual([]);
  });
  test('a draft, a prerelease, a test build, another tag or a missing asset fails', () => {
    expect(checkRelease({ ...good, draft: true }, '0.1.20')).toHaveLength(1);
    expect(checkRelease({ ...good, prerelease: true }, '0.1.20')).toHaveLength(1);
    expect(checkRelease({ ...good, tag_name: 'v0.1.19' }, '0.1.20')).toHaveLength(1);
    expect(checkRelease({ ...good, body: 'Signed, NOT notarized (Apple notarization was unavailable for this build).\n\nTest build, not a real release.' }, '0.1.20')).toHaveLength(2);
    expect(checkRelease({ ...good, assets: [{ name: 'NodeSpace-Sync.pkg' }] }, '0.1.20')).toHaveLength(1);
  });
  test('the checksum file is shasum output', () => {
    expect(parseShaFile(`${SHA}  NodeSpace-Sync.pkg\n`)).toBe(SHA);
    expect(() => parseShaFile(`${SHA}  other.pkg\n`)).toThrow();
    expect(() => parseShaFile('nope')).toThrow();
  });
});

describe('arguments', () => {
  test('flags take values; --execute takes none; anything unknown is refused', () => {
    const a = parseArgs(['--script', 'cloud-worker', '--execute'], ['script']);
    expect(a.values.get('script')).toBe('cloud-worker');
    expect(a.execute).toBe(true);
    expect(parseArgs(['--script', 'x'], ['script']).execute).toBe(false);
    expect(() => parseArgs(['--nope', 'x'], ['script'])).toThrow('unknown');
    expect(() => parseArgs(['--script'], ['script'])).toThrow('needs a value');
    expect(() => parseArgs(['--script', '--execute'], ['script'])).toThrow('needs a value');
  });
  test('the origin is an https address with no path', () => {
    expect(parseOrigin('https://sync.nodespace.ai')).toBe('https://sync.nodespace.ai');
    expect(parseOrigin('https://sync.nodespace.ai/')).toBe('https://sync.nodespace.ai');
    for (const bad of ['http://sync.nodespace.ai', 'https://sync.nodespace.ai/x', 'sync.nodespace.ai', '', 'https://u:p@h.example']) expect(() => parseOrigin(bad)).toThrow();
  });
});

// ── The commands against a fake world ─────────────────────────────────────────────────────────

interface World {
  version: string | null;
  sha: string;
  bindings: Binding[];
  /** PATCH bodies the fake Cloudflare API received (the parsed `settings` part). */
  patches: any[];
  /** Calls the fake answers 4xx for. */
  refusePatch?: boolean;
  /** The Worker keeps answering the old values after a PATCH (a deploy that did not take). */
  stuck?: boolean;
  authHeaders: string[];
}

function world(version: string | null, sha = OTHER_SHA): World {
  return { version, sha, bindings: structuredClone(WORKER_BINDINGS), patches: [], authHeaders: [] };
}

function io(w: World, logs: string[], clock = { t: 0 }): Io {
  return {
    token: TOKEN,
    log: (l) => logs.push(l),
    now: () => clock.t,
    sleep: async (ms) => {
      clock.t += ms;
    },
    fetch: async (url, init) => {
      const u = new URL(url);
      const auth = new Headers(init?.headers).get('Authorization');
      if (auth) w.authHeaders.push(auth);
      if (url.startsWith(settingsUrl(ACCOUNT, 'cloud-worker'))) {
        if (auth !== `Bearer ${TOKEN}`) return Response.json({ success: false, errors: [{ code: 10000, message: 'Authentication error' }] }, { status: 403 });
        if (init?.method === 'PATCH') {
          if (w.refusePatch) return Response.json({ success: false, errors: [{ code: 10021, message: 'binding refused' }] }, { status: 400 });
          const settings = JSON.parse(await ((init.body as FormData).get('settings') as Blob).text());
          w.patches.push(settings);
          if (!w.stuck) {
            w.version = settings.bindings.find((b: Binding) => b.name === 'SYNC_LATEST_VERSION').text;
            w.sha = settings.bindings.find((b: Binding) => b.name === 'SYNC_LATEST_SHA256').text;
          }
          return Response.json({ success: true, result: {} });
        }
        return Response.json({ success: true, result: { bindings: w.bindings } });
      }
      if (u.origin === ORIGIN && u.pathname === '/sync/latest-version') {
        return w.version === null ? Response.json({ error: 'sync_version_unconfigured' }, { status: 503 }) : Response.json({ version: w.version });
      }
      if (u.origin === ORIGIN && u.pathname === '/') return new Response(`<p>Version ${w.version}</p><code>${w.sha}</code>`);
      return new Response('not found', { status: 404 });
    },
  };
}

const opts = (version: string, execute = true) => ({ account: ACCOUNT, script: 'cloud-worker', origin: ORIGIN, version, sha: SHA, execute });

describe('set', () => {
  test('an older Worker is moved to the release, only the two variables change, and the answer is waited for', async () => {
    const w = world('0.1.19');
    const logs: string[] = [];
    expect(await setLatest(io(w, logs), opts('0.1.20'))).toBe('changed');
    expect(w.patches).toEqual([{ bindings: planBindings(WORKER_BINDINGS, '0.1.20', SHA) }]);
    expect(w.version).toBe('0.1.20');
    expect(logs.at(-1)).toContain('answers 0.1.20');
  });
  test('a blank Worker (no release yet) is set', async () => {
    const w = world(null);
    expect(await setLatest(io(w, []), opts('0.1.20'))).toBe('changed');
    expect(w.version).toBe('0.1.20');
  });
  test('a re-run on a Worker already on the release changes nothing', async () => {
    const w = world('0.1.20', SHA);
    expect(await setLatest(io(w, []), opts('0.1.20'))).toBe('left');
    expect(w.patches).toEqual([]);
  });
  test('a Worker on a newer release is never moved back', async () => {
    const w = world('0.1.21', OTHER_SHA);
    const logs: string[] = [];
    expect(await setLatest(io(w, logs), opts('0.1.20'))).toBe('left');
    expect(w.patches).toEqual([]);
    expect(w.version).toBe('0.1.21');
    expect(logs.join('\n')).toContain('never moves backwards');
  });
  test('a dry run reads but writes nothing', async () => {
    const w = world('0.1.19');
    const logs: string[] = [];
    expect(await setLatest(io(w, logs), opts('0.1.20', false))).toBe('dry-run');
    expect(w.patches).toEqual([]);
    expect(logs.join('\n')).toContain('Dry run');
  });
  test('a refused change fails with the API\'s reason', async () => {
    const w = world('0.1.19');
    w.refusePatch = true;
    await expect(setLatest(io(w, []), opts('0.1.20'))).rejects.toThrow('binding refused');
  });
  test('a change the Worker never answers fails after the wait', async () => {
    const w = world('0.1.19');
    w.stuck = true;
    const clock = { t: 0 };
    await expect(setLatest(io(w, [], clock), opts('0.1.20'))).rejects.toThrow('still answers 0.1.19');
    expect(clock.t).toBeGreaterThan(SETTLE_MS);
  });
  test('a wrong token fails, and the token appears in no log line and no error', async () => {
    const w = world('0.1.19');
    const logs: string[] = [];
    const bad = { ...io(w, logs), token: 'wrong' };
    let message = '';
    try {
      await setLatest(bad, opts('0.1.20'));
    } catch (e) {
      message = (e as Error).message;
    }
    expect(message).toContain('Authentication error');
    expect(w.patches).toEqual([]);
    const ok: string[] = [];
    await setLatest(io(world('0.1.19'), ok), opts('0.1.20'));
    for (const line of [...logs, ...ok, message]) {
      expect(line).not.toContain(TOKEN);
      expect(line).not.toContain('wrong');
    }
  });
  test('a missing token is refused before any change', async () => {
    const w = world('0.1.19');
    await expect(setLatest({ ...io(w, []), token: '' }, opts('0.1.20'))).rejects.toThrow('CLOUDFLARE_API_TOKEN');
    expect(w.patches).toEqual([]);
  });
});

describe('the command line', () => {
  test('check: the token reads the Worker and both variables are there', async () => {
    const logs: string[] = [];
    await main(['check', '--account-id', ACCOUNT, '--script', 'cloud-worker'], io(world('0.1.19'), logs));
    expect(logs.join('\n')).toContain('can read the Worker cloud-worker');
  });
  test('set refuses malformed input before any request', async () => {
    const w = world('0.1.19');
    const run = (args: string[]) => main(['set', ...args], io(w, []));
    const base = ['--account-id', ACCOUNT, '--script', 'cloud-worker', '--origin', ORIGIN, '--version', '0.1.20', '--sha256', SHA];
    await expect(run(base.map((a) => (a === ACCOUNT ? 'nothex' : a)))).rejects.toThrow('--account-id');
    await expect(run(base.map((a) => (a === '0.1.20' ? 'v0.1.20' : a)))).rejects.toThrow('--version');
    await expect(run(base.map((a) => (a === SHA ? 'abc' : a)))).rejects.toThrow('--sha256');
    await expect(run(base.map((a) => (a === ORIGIN ? 'http://worker.example' : a)))).rejects.toThrow('--origin');
    await expect(main(['deploy'], io(w, []))).rejects.toThrow('usage');
    expect(w.patches).toEqual([]);
    expect(w.authHeaders).toEqual([]);
  });
});

describe('verify-release', () => {
  const pkg = new TextEncoder().encode('the installer bytes');
  const pkgSha = new Bun.CryptoHasher('sha256').update(pkg).digest('hex');
  const release = (over: Partial<ReleaseInfo> = {}): ReleaseInfo => ({
    tag_name: 'v0.1.20', draft: false, prerelease: false, body: 'Signed and notarized by Apple.',
    assets: [{ name: 'NodeSpace-Sync.pkg' }, { name: 'NodeSpace-Sync.pkg.sha256' }], ...over,
  });
  const fake = (r: ReleaseInfo, shaFile: string, bytes: Uint8Array, logs: string[] = []): Io => ({
    log: (l) => logs.push(l), now: () => 0, sleep: async () => {},
    fetch: async (url) => {
      if (url === 'https://api.github.com/repos/o/r/releases/tags/v0.1.20') return Response.json(r);
      if (url === 'https://github.com/o/r/releases/download/v0.1.20/NodeSpace-Sync.pkg.sha256') return new Response(shaFile);
      if (url === 'https://github.com/o/r/releases/download/v0.1.20/NodeSpace-Sync.pkg') return new Response(bytes);
      return new Response('', { status: 404 });
    },
  });
  const args = ['verify-release', '--repo', 'o/r', '--version', '0.1.20', '--sha256', pkgSha];
  test('a published release whose package hashes to the build\'s checksum passes', async () => {
    const logs: string[] = [];
    await main(args, fake(release(), `${pkgSha}  NodeSpace-Sync.pkg\n`, pkg, logs));
    expect(logs.join('\n')).toContain('agree on');
  });
  test('a test build, another checksum file or other bytes fail', async () => {
    await expect(main(args, fake(release({ body: 'Test build, not a real release.' }), `${pkgSha}  NodeSpace-Sync.pkg\n`, pkg))).rejects.toThrow('test build');
    await expect(main(args, fake(release(), `${SHA}  NodeSpace-Sync.pkg\n`, pkg))).rejects.toThrow('is not the checksum of the build');
    await expect(main(args, fake(release(), `${pkgSha}  NodeSpace-Sync.pkg\n`, new TextEncoder().encode('other bytes')))).rejects.toThrow('hashes to');
    await expect(main(['verify-release', '--repo', 'o/r', '--version', '0.1.21', '--sha256', pkgSha], fake(release(), '', pkg))).rejects.toThrow('could not be read');
  });
});
