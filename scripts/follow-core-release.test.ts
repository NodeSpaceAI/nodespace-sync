import { describe, expect, test } from 'bun:test';
import {
  BRANCH_PREFIX, TRACKING_TITLE, bumpPatch, commitFromLsRemote, followCoreRelease, packageVersion, parseArgs, parseShape,
  postTracking, publishBranch, setLockVersions, setPackageVersion, shapeChange, tail, trackingComment, validateCoreRef,
  type Deps, type Result, type ShResult,
} from './follow-core-release';

const OLD = 'a'.repeat(40);
const NEW = 'b'.repeat(40);
const pin = (rev: string) => `nodespace-core = { git = "https://github.com/NodeSpaceAI/nodespace-core.git", rev = "${rev}" }`;
const appToml = `[package]\nname = "x"\n# note [1]\nversion = "0.1.21"\n\n[dependencies]\n${pin(OLD)}\nversion = "9.9.9"\n`;
const lock = `[[package]]\nname = "nodespace-sync-app"\nversion = "0.1.21"\n\n[[package]]\nname = "nodespaced-sync"\nversion = "0.1.21"\n\n[[package]]\nname = "other"\nversion = "0.1.21"\n`;
const level = (level: number, floor = 1) => JSON.stringify({ level, floor, hash: 'h' });

type Handler = (cmd: string[], cwd?: string) => ShResult | undefined;

/** A fake machine: files in memory, every command recorded and answered by the first handler that wants it. */
function fake(opts: { failing?: string; oldShape?: string; newShape?: string; pinned?: string; env?: Record<string, string> } = {}) {
  const files = new Map<string, string>([
    ['/r/app/Cargo.toml', appToml.replace(pin(OLD), pin(opts.pinned ?? OLD))],
    ['/r/nodespaced-sync/Cargo.toml', appToml.replace(pin(OLD), pin(opts.pinned ?? OLD))],
    ['/r/Cargo.toml', pin(opts.pinned ?? OLD)],
    ['/r/Cargo.lock', lock],
  ]);
  const calls: { cmd: string[]; cwd?: string; env?: Record<string, string> }[] = [];
  const handlers: Handler[] = [
    (c) => (c[0] === 'git' && c[1] === 'status' ? { code: 0, out: '' } : undefined),
    (c) => (c[0] === 'git' && c[1] === 'ls-remote' && c[2] === 'origin' ? { code: 0, out: `${NEW}\trefs/heads/x\n` } : undefined),
    (c) => (c[0] === 'git' && c[1] === 'ls-remote' ? { code: 0, out: `${'c'.repeat(40)}\trefs/tags/v0.3.22\n${NEW}\trefs/tags/v0.3.22^{}\n` } : undefined),
    (c, cwd) => (c[0] === 'git' && c[1] === 'show' && cwd === '/r/.core'
      ? { code: 0, out: c[2].startsWith(NEW) ? (opts.newShape ?? level(2)) : (opts.oldShape ?? level(2)) } : undefined),
    (c) => (c[0] === 'git' && c[1] === 'rev-parse' ? { code: 0, out: NEW + '\n' } : undefined),
    () => ({ code: 0, out: 'ok' }),
  ];
  const label = (c: string[]) => (c[0] === 'bun' && c[1] === 'run' ? c[2] : c[0] === 'cargo' ? 'shape-check' : c.join(' '));
  const deps: Deps = {
    async sh(cmd, o = {}) {
      calls.push({ cmd, cwd: o.cwd, env: o.env });
      if (opts.failing && label(cmd) === opts.failing) return { code: 1, out: 'boom\nsecond line\nAUTHORIZATION: basic SECRET' };
      for (const h of handlers) {
        const r = h(cmd, o.cwd);
        if (r) return r;
      }
      return { code: 0, out: '' };
    },
    read: (p) => files.get(p) ?? '',
    write: (p, t) => void files.set(p, t),
    exists: () => true,
    env: { GITHUB_TOKEN: 'tok', GITHUB_REPOSITORY: 'o/r', GITHUB_RUN_ID: '7', ...opts.env },
    log: () => {},
  };
  return { deps, files, calls };
}

const run = (f: ReturnType<typeof fake>, ref = 'v0.3.22') => followCoreRelease('/r', { coreRef: ref, execute: false }, f.deps);
const ran = (f: ReturnType<typeof fake>, name: string) => f.calls.some((c) => c.cmd.join(' ').includes(name));

describe('parsing', () => {
  test('a tag or a full commit is a core release; a branch, a flag or a short sha is not', () => {
    expect(validateCoreRef('v0.3.22')).toEqual({ kind: 'tag', ref: 'v0.3.22' });
    expect(validateCoreRef(NEW).kind).toBe('rev');
    for (const bad of ['main', '--help', 'v0.3', 'abc123', 'v1.2.3; rm -rf /', '']) expect(() => validateCoreRef(bad)).toThrow();
  });
  test('arguments', () => {
    expect(parseArgs(['--core-ref', 'v0.3.22'])).toEqual({ coreRef: 'v0.3.22', execute: false });
    expect(parseArgs(['--execute', '--core-ref', 'v0.3.22']).execute).toBe(true);
    expect(() => parseArgs([])).toThrow();
    expect(() => parseArgs(['--core-ref', 'v1.2.3', '--bogus'])).toThrow();
  });
  test('an annotated tag is peeled to its commit', () => {
    const out = `${'c'.repeat(40)}\trefs/tags/v1.2.3\n${NEW}\trefs/tags/v1.2.3^{}\n`;
    expect(commitFromLsRemote(out, 'v1.2.3')).toBe(NEW);
    expect(commitFromLsRemote(`${OLD}\trefs/tags/v1.2.3\n`, 'v1.2.3')).toBe(OLD);
    expect(commitFromLsRemote(`${OLD}\trefs/tags/v1.2.30\n`, 'v1.2.3')).toBeNull();
  });
});

describe('the version', () => {
  test('patch is raised, nothing else', () => {
    expect(bumpPatch('0.1.21')).toBe('0.1.22');
    expect(bumpPatch('0.1.9')).toBe('0.1.10');
    expect(() => bumpPatch('0.1')).toThrow();
  });
  test('only the [package] version moves, not a dependency that happens to say version', () => {
    const out = setPackageVersion(appToml, '0.1.21', '0.1.22');
    expect(packageVersion(out)).toBe('0.1.22');
    expect(out).toContain('version = "9.9.9"');
    expect(() => setPackageVersion(appToml, '0.1.20', '0.1.22')).toThrow();
  });
  test('the two Sync entries in the lock move and the others do not', () => {
    const out = setLockVersions(lock, ['nodespace-sync-app', 'nodespaced-sync'], '0.1.21', '0.1.22');
    expect(out.match(/0\.1\.22/g)?.length).toBe(2);
    expect(out).toContain('name = "other"\nversion = "0.1.21"');
    expect(() => setLockVersions(lock, ['missing'], '0.1.21', '0.1.22')).toThrow();
  });
});

describe('the shape', () => {
  test('same level and floor passes whatever the hash; a new level, a new floor or no record stops', () => {
    const s = parseShape(level(2));
    expect(shapeChange(s, parseShape(JSON.stringify({ level: 2, floor: 1, hash: 'other' })))).toBeNull();
    expect(shapeChange(s, parseShape(level(3)))).toContain('2 to 3');
    expect(shapeChange(s, parseShape(level(2, 2)))).toContain('floor');
    expect(shapeChange(s, null)).toContain('no readable shape record');
    expect(shapeChange(null, s)).toContain('no readable shape record');
    expect(parseShape('not json')).toBeNull();
  });
});

describe('a passing run', () => {
  test('moves the pin, raises the version in every place, runs every check in order and publishes nothing', async () => {
    const f = fake();
    const r = await run(f);
    expect(r.outcome).toBe('pass');
    expect(r.version).toBe('0.1.22');
    expect(r.coreRev).toBe(NEW);
    expect(r.branch).toBe(`${BRANCH_PREFIX}v0.3.22`);
    expect(r.checks.map((c) => c.name)).toEqual([
      'resolve core release', 'core checkout', 'move the pin and raise the version', 'core lock alignment', 'core shape record',
      'core shape changed', 'previous-release gate', 'test suite',
    ]);
    expect(packageVersion(f.files.get('/r/app/Cargo.toml')!)).toBe('0.1.22');
    expect(packageVersion(f.files.get('/r/nodespaced-sync/Cargo.toml')!)).toBe('0.1.22');
    expect(f.files.get('/r/Cargo.lock')!.match(/0\.1\.22/g)?.length).toBe(2);
    const order = ['bump:core-rev', 'check:core-lock', 'shape_record', 'check:previous-release', 'test-gate.ts'];
    const at = order.map((n) => f.calls.findIndex((c) => c.cmd.join(' ').includes(n)));
    expect(at.every((i) => i >= 0)).toBe(true);
    expect([...at].sort((a, b) => a - b)).toEqual(at);
    // The bump is given the resolved commit, never the tag.
    expect(f.calls.find((c) => c.cmd.join(' ').includes('bump:core-rev'))!.cmd.at(-1)).toBe(NEW);
    // Nothing is committed, pushed, tagged or released by the run itself.
    for (const word of ['push', 'commit', 'tag', 'release', 'issue']) expect(f.calls.some((c) => c.cmd[1] === word && c.cmd[0] !== 'bun')).toBe(false);
  });
  test('the test suite runs on CPU, without the machine slot', async () => {
    const f = fake();
    await run(f);
    const env = f.calls.find((c) => c.cmd.join(' ').includes('test-gate.ts'))!.env!;
    expect(env.NODESPACE_FORCE_CPU).toBe('1');
    expect(env.NODESPACE_GATE_NO_LOCK).toBe('1');
  });
  test('a new core hash at the same shape level passes', async () => {
    const f = fake({ newShape: JSON.stringify({ level: 2, floor: 1, hash: 'new' }) });
    expect((await run(f)).outcome).toBe('pass');
  });
  test('the core token reaches git and cargo only as the environment of the commands, never in an argument', async () => {
    const f = fake({ env: { CORE_REPO_PAT: 'sekret' } });
    await run(f);
    expect(f.calls.some((c) => c.cmd.join(' ').includes('sekret'))).toBe(false);
    expect(f.calls.some((c) => c.env?.GIT_CONFIG_COUNT === '1')).toBe(true);
  });
});

describe('a run that stops', () => {
  for (const [check, label] of [
    ['check:core-lock', 'core lock alignment'],
    ['shape-check', 'core shape record'],
    ['check:previous-release', 'previous-release gate'],
    ['test-gate.ts', 'test suite'],
  ] as const) {
    test(`a failing ${label} stops there, names it, runs nothing after it and prepares no branch`, async () => {
      const f = fake({ failing: check === 'test-gate.ts' ? 'scripts/test-gate.ts' : check });
      const r = await run(f);
      expect(r.outcome).toBe('fail');
      expect(r.failedCheck).toBe(label);
      expect(r.branch).toBe('');
      expect(r.detail).toContain('boom');
      expect(r.detail).not.toContain('SECRET');
      const names = r.checks.map((c) => c.name);
      expect(names.at(-1)).toBe(label);
      const after = ['core lock alignment', 'core shape record', 'core shape changed', 'previous-release gate', 'test suite'];
      for (const later of after.slice(after.indexOf(label) + 1)) expect(names).not.toContain(later);
    });
  }
  test('a core release that changes the shape level stops as a shape change', async () => {
    const r = await run(fake({ newShape: level(3) }));
    expect(r.outcome).toBe('fail');
    expect(r.failedCheck).toBe('core shape changed');
    expect(r.detail).toContain('2 to 3');
    expect(r.checks.map((c) => c.name)).not.toContain('previous-release gate');
  });
  test('a failed pin bump is a stop, not a crash', async () => {
    const r = await run(fake({ failing: 'bump:core-rev' }));
    expect(r.outcome).toBe('fail');
    expect(r.failedCheck).toBe('move the pin and raise the version');
  });
  test('a tag core does not have stops at the first step', async () => {
    const f = fake();
    const sh = f.deps.sh;
    f.deps.sh = async (c, o) => (c[1] === 'ls-remote' ? { code: 0, out: '' } : sh(c, o));
    const r = await run(f);
    expect(r.failedCheck).toBe('resolve core release');
  });
  test('a pin already at the release is neutral: no version raised, no checks, no branch', async () => {
    const f = fake({ pinned: NEW });
    const r = await run(f);
    expect(r.outcome).toBe('unchanged');
    expect(packageVersion(f.files.get('/r/app/Cargo.toml')!)).toBe('0.1.21');
    expect(ran(f, 'check:core-lock')).toBe(false);
  });
  test('a tree with uncommitted changes is refused', async () => {
    const f = fake();
    const sh = f.deps.sh;
    f.deps.sh = async (c, o) => (c[1] === 'status' ? { code: 0, out: ' M app/Cargo.toml\n' } : sh(c, o));
    await expect(run(f)).rejects.toThrow('uncommitted');
  });
});

describe('the tracking issue and the branch', () => {
  const failed: Result = { outcome: 'fail', core: 'v0.3.22 (bbbbbbbbbbbb)', coreRev: NEW, previousCoreRev: OLD, version: '0.1.22', branch: '', failedCheck: 'test suite', detail: 'boom', checks: [] };
  test('the comment names the core release and the check', () => {
    const c = trackingComment(failed, 'https://x/run/7');
    expect(c).toContain('v0.3.22');
    expect(c).toContain('Stopped at: test suite');
    expect(c).toContain('Nothing was prepared for publishing');
  });
  test('with no open tracking issue one is created; with one, it is commented on and none is created', async () => {
    const none = fake();
    const sh1 = none.deps.sh;
    none.deps.sh = async (c, o) => (c[1] === 'issue' && c[2] === 'list' ? { code: 0, out: '[]' } : sh1(c, o));
    await postTracking(failed, none.deps);
    const create = none.calls.find((c) => c.cmd[2] === 'create')!;
    expect(create.cmd).toContain(TRACKING_TITLE);
    expect(create.cmd.join(' ')).toContain('v0.3.22');

    const one = fake();
    const sh2 = one.deps.sh;
    one.deps.sh = async (c, o) => (c[1] === 'issue' && c[2] === 'list' ? { code: 0, out: JSON.stringify([{ number: 41, title: 'unrelated' }, { number: 42, title: TRACKING_TITLE }]) } : sh2(c, o));
    await postTracking(failed, one.deps);
    expect(one.calls.some((c) => c.cmd[2] === 'create')).toBe(false);
    const comment = one.calls.find((c) => c.cmd[2] === 'comment')!;
    expect(comment.cmd[3]).toBe('42');
    expect(comment.cmd.join(' ')).toContain('test suite');
    expect(comment.env?.GH_TOKEN).toBe('tok');
  });
  test('the branch is committed with a plain message and pushed with the token only in the environment, then checked', async () => {
    const f = fake();
    const pass: Result = { ...failed, outcome: 'pass', failedCheck: '', detail: '', branch: `${BRANCH_PREFIX}v0.3.22` };
    await publishBranch('/r', pass, f.deps);
    const commit = f.calls.find((c) => c.cmd.includes('commit'))!;
    expect(commit.cmd.join(' ')).toContain('Sync 0.1.22 builds on the core');
    expect(commit.cmd.join(' ').toLowerCase()).not.toMatch(/co-authored|generated with|claude/);
    const push = f.calls.find((c) => c.cmd.includes('push'))!;
    expect(push.cmd.join(' ')).toContain(`HEAD:refs/heads/${BRANCH_PREFIX}v0.3.22`);
    expect(push.cmd.join(' ')).not.toContain('tok');
    expect(push.env?.GIT_CONFIG_COUNT).toBe('1');
    // Only its own earlier branch may be replaced, and only when it still is what we saw.
    expect(push.cmd).not.toContain('--force');
    expect(push.cmd.some((x) => x.startsWith('--force-with-lease=refs/heads/core-follow/'))).toBe(true);
  });
  test('a push whose remote head differs from the local head is an error', async () => {
    const f = fake();
    const sh = f.deps.sh;
    f.deps.sh = async (c, o) => (c[1] === 'rev-parse' ? { code: 0, out: 'd'.repeat(40) } : sh(c, o));
    const pass: Result = { ...failed, outcome: 'pass', failedCheck: '', branch: `${BRANCH_PREFIX}v0.3.22` };
    await expect(publishBranch('/r', pass, f.deps)).rejects.toThrow('not');
  });
});

describe('output', () => {
  test('credential lines are dropped and only the last lines are kept', () => {
    const out = tail(['a', 'AUTHORIZATION: basic x', 'ghp_abc', ...Array.from({ length: 50 }, (_, i) => `l${i}`)].join('\n'), 5);
    expect(out.split('\n')).toEqual(['l45', 'l46', 'l47', 'l48', 'l49']);
    expect(tail('x\nAUTHORIZATION: y\nz')).toBe('x\nz');
  });
});
