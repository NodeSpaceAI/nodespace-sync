import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import {
  checkMirrors,
  APP_CHECKS,
  APP_PREPARE,
  CHECKS,
  appTestsCheck,
  cargoCheck,
  MANIFEST_FILES,
  currentPin,
  extractPins,
  formatReport,
  groupCargoErrors,
  mirrorsResult,
  mirroredText,
  parseArgs,
  parseLsRemote,
  parseManifest,
  renderCargoErrors,
  scrubCredentials,
  summarizeCargoTest,
  panicMessages,
  summarizeSvelteCheck,
  runCanary,
  runtime,
  sha256,
  type Check,
  type Ctx,
  type Deps,
  type MirrorEntry,
  type Options,
} from './canary';

const A = 'a'.repeat(40);
const B = 'b'.repeat(40);
const pinLine = (rev: string) =>
  `nodespace-core = { git = "https://github.com/NodeSpaceAI/nodespace-core.git", rev = "${rev}" }`;

// A throwaway sync tree: three manifests carrying eight pins at `rev`.
function fakeRepo(rev: string): string {
  const root = mkdtempSync(join(tmpdir(), 'canary-test-'));
  mkdirSync(join(root, 'nodespaced-sync'));
  mkdirSync(join(root, 'app'));
  writeFileSync(join(root, 'app/Cargo.toml'), ['a', 'b'].map(() => pinLine(rev)).join('\n') + '\n');
  writeFileSync(join(root, 'Cargo.toml'), `[dependencies]\n${pinLine(rev)}\nserde = "1"\n`);
  writeFileSync(
    join(root, 'nodespaced-sync/Cargo.toml'),
    ['a', 'b', 'c', 'd', 'e'].map(() => pinLine(rev)).join('\n') + '\n',
  );
  return root;
}
const rewritePins = (root: string, rev: string) => {
  for (const f of ['Cargo.toml', 'nodespaced-sync/Cargo.toml', 'app/Cargo.toml']) {
    const p = join(root, f);
    writeFileSync(p, readFileSync(p, 'utf8').replace(/rev = "[0-9a-f]{40}"/g, `rev = "${rev}"`));
  }
};

describe('parseArgs', () => {
  test('defaults', () => {
    expect(parseArgs([])).toEqual({ coreRef: 'main', maxErrors: 20, restore: false });
  });
  test('all flags', () => {
    expect(parseArgs(['--core-ref', 'v0.3.5', '--max-errors', '5', '--restore', '--core-dir', '/x'])).toEqual({
      coreRef: 'v0.3.5',
      maxErrors: 5,
      restore: true,
      coreDir: '/x',
    });
  });
  test('help', () => {
    expect(parseArgs(['--help'])).toBe('help');
  });
  test('rejects bad input', () => {
    expect(() => parseArgs(['--core-ref'])).toThrow('needs a value');
    expect(() => parseArgs(['--core-ref', '--restore'])).toThrow('needs a value');
    expect(() => parseArgs(['--max-errors', '0'])).toThrow('positive integer');
    expect(() => parseArgs(['--bogus'])).toThrow("unknown argument '--bogus'");
    expect(() => parseArgs(['--lines', '1-2'])).toThrow('--hash');
    expect(() => parseArgs(['--hash', 'f', '--lines', '9-3'])).toThrow('range');
  });
  test('hash with lines', () => {
    expect(parseArgs(['--hash', 'a/b.rs', '--lines', '3-9'])).toMatchObject({ hash: 'a/b.rs', lines: [3, 9] });
  });
});

describe('pins', () => {
  test('extracts eight pins with file and line, the app manifest included', () => {
    const root = fakeRepo(A);
    const pins = extractPins(MANIFEST_FILES.map((p) => ({ path: p, text: readFileSync(join(root, p), 'utf8') })));
    expect(pins).toHaveLength(8);
    expect(pins.filter((p) => p.file === 'app/Cargo.toml')).toHaveLength(2);
    expect(pins[0]).toEqual({ file: 'Cargo.toml', line: 2, rev: A });
    expect(currentPin(pins)).toBe(A);
  });
  test('ignores other git dependencies', () => {
    const t = 'x = { git = "https://github.com/other/repo.git", rev = "' + A + '" }';
    expect(extractPins([{ path: 'f', text: t }])).toEqual([]);
  });
  test('wrong count and disagreeing pins are errors', () => {
    const one = [{ file: 'f', line: 1, rev: A }];
    expect(() => currentPin(one)).toThrow('expected 8 core pins, found 1');
    const mixed = Array.from({ length: 8 }, (_, i) => ({ file: 'f', line: i, rev: i === 3 ? B : A }));
    expect(() => currentPin(mixed)).toThrow('disagree');
  });
  test('parseLsRemote prefers the peeled tag and matches exact names', () => {
    const out = `${A}\trefs/tags/v1\n${B}\trefs/tags/v1^{}\n${'c'.repeat(40)}\trefs/heads/v1-other\n`;
    expect(parseLsRemote(out, 'v1')).toBe(B);
    expect(parseLsRemote(`${A}\trefs/heads/main\n`, 'main')).toBe(A);
    expect(parseLsRemote(`${A}\trefs/heads/mainline\n`, 'main')).toBeNull();
    expect(parseLsRemote('', 'main')).toBeNull();
  });
});

// A captured-shape sample of `cargo check --message-format=json` output.
const diag = (file: string | null, line: number, code: string | null, message: string, level = 'error') =>
  JSON.stringify({
    reason: 'compiler-message',
    message: {
      level,
      message,
      code: code ? { code } : null,
      spans: file ? [{ file_name: file, line_start: line, is_primary: true }] : [],
    },
  });
const SAMPLE = [
  JSON.stringify({ reason: 'compiler-artifact', package_id: 'x' }),
  diag('nodespaced-sync/src/a.rs', 10, 'E0432', 'unresolved import `nodespace_core::Foo`'),
  diag('nodespaced-sync/src/a.rs', 22, 'E0599', 'no method named `bar`'),
  diag('src/b.rs', 5, 'E0308', 'mismatched types'),
  diag('src/b.rs', 6, null, 'a warning', 'warning'),
  diag(null, 0, null, 'linking failed'),
  diag(null, 0, null, 'aborting due to 4 previous errors'),
  'not json at all',
  JSON.stringify({ reason: 'build-finished', success: false }),
].join('\n');

describe('cargo error grouping', () => {
  test('groups by file, counts errors only, drops the abort summary and warnings', () => {
    const s = groupCargoErrors(SAMPLE);
    expect(s.errorCount).toBe(4);
    expect(s.groups.map((g) => [g.file, g.errors.length])).toEqual([
      ['nodespaced-sync/src/a.rs', 2],
      ['(no source location)', 1],
      ['src/b.rs', 1],
    ]);
    expect(s.groups[0].errors[0]).toEqual({ code: 'E0432', message: 'unresolved import `nodespace_core::Foo`', line: 10 });
  });
  test('render caps the listed errors and says how many more', () => {
    const lines = renderCargoErrors(groupCargoErrors(SAMPLE), 2);
    expect(lines[0]).toBe('4 compiler errors');
    expect(lines).toContain('nodespaced-sync/src/a.rs (2)');
    expect(lines.join('\n')).not.toContain('src/b.rs (1)');
    expect(lines.at(-1)).toBe('... and 2 more (raise --max-errors)');
  });
  test('falls back to the first span when none is primary', () => {
    const line = JSON.stringify({
      reason: 'compiler-message',
      message: { level: 'error', message: 'm', code: null, spans: [{ file_name: 'x.rs', line_start: 3, is_primary: false }] },
    });
    expect(groupCargoErrors(line).groups[0].file).toBe('x.rs');
  });
  test('no diagnostics gives zero', () => {
    expect(groupCargoErrors('Updating crates.io index\n').errorCount).toBe(0);
  });
});

describe('mirrored workarounds', () => {
  const CORE = 'line1\nline2\nline3\n';
  const entry = (over: Partial<MirrorEntry> = {}): MirrorEntry => ({
    workaround: 'app/x.rs:fn copy',
    mirrors: 'src/win.rs',
    sha256: sha256(CORE),
    note: 'copied test',
    ...over,
  });
  const deps = (core: Record<string, string>, local: Record<string, string> = { 'app/x.rs': 'fn copy() {}' }) => ({
    readCore: (p: string) => core[p] ?? null,
    readLocal: (p: string) => local[p] ?? null,
  });

  test('empty manifest is fine and says so', () => {
    const f = checkMirrors([], deps({}));
    expect(f).toEqual([]);
    expect(mirrorsResult(f)).toMatchObject({ ok: true, lines: ['0 mirrored workarounds checked, none stale (the manifest is empty: no workaround is being checked yet)'] });
  });
  test('matching hash passes', () => {
    expect(checkMirrors([entry()], deps({ 'src/win.rs': CORE }))[0].status).toBe('ok');
  });
  test('changed hash is stale and names the entry', () => {
    const f = checkMirrors([entry()], deps({ 'src/win.rs': CORE + 'new\n' }));
    expect(f[0].status).toBe('stale');
    const r = mirrorsResult(f);
    expect(r.ok).toBe(false);
    expect(r.lines[0]).toContain('STALE: app/x.rs:fn copy');
    expect(r.lines[0]).toContain('src/win.rs');
    expect(r.lines[0]).toContain('copied test');
  });
  test('missing core file fails', () => {
    const f = checkMirrors([entry()], deps({}));
    expect(f[0].status).toBe('missing');
    expect(mirrorsResult(f).ok).toBe(false);
  });
  test('region hash ignores changes outside the region', () => {
    const e = entry({ lines: [2, 2], sha256: sha256('line2') });
    expect(checkMirrors([e], deps({ 'src/win.rs': 'X\nline2\nY\n' }))[0].status).toBe('ok');
    expect(checkMirrors([e], deps({ 'src/win.rs': 'X\nline2 changed\nY\n' }))[0].status).toBe('stale');
    expect(mirroredText('a\nb\nc', [2, 3])).toBe('b\nc');
  });
  test('workaround that vanished is orphaned', () => {
    expect(checkMirrors([entry()], deps({ 'src/win.rs': CORE }, {}))[0].status).toBe('orphaned');
    expect(checkMirrors([entry()], deps({ 'src/win.rs': CORE }, { 'app/x.rs': 'nothing here' }))[0].status).toBe('orphaned');
    expect(checkMirrors([entry({ workaround: 'app/x.rs:99' })], deps({ 'src/win.rs': CORE }))[0].status).toBe('orphaned');
  });
  test('workaround without an anchor only needs the file', () => {
    expect(checkMirrors([entry({ workaround: 'app/x.rs' })], deps({ 'src/win.rs': CORE }))[0].status).toBe('ok');
  });
  test('malformed entries are invalid, not crashes', () => {
    const f = checkMirrors([{ workaround: 'a' } as MirrorEntry, entry({ sha256: 'zz' }), null as any], deps({}));
    expect(f.map((x) => x.status)).toEqual(['invalid', 'invalid', 'invalid']);
  });
  test('manifest parsing', () => {
    expect(parseManifest('[]')).toEqual([]);
    expect(() => parseManifest('{}')).toThrow('must be a JSON array');
    expect(() => parseManifest('nope')).toThrow('not valid JSON');
  });
});

describe('report', () => {
  const base = { coreRef: 'main', oldRev: A, newRev: B, commits: null as string[] | null };
  test('success is one short OK line', () => {
    const t = formatReport({ ...base, results: [{ name: 'cargo', ok: true, lines: ['compiles'] }] }, 'text');
    expect(t.trim().split('\n')).toHaveLength(1);
    expect(t).toContain('canary OK');
    expect(t).toContain(`${A.slice(0, 12)} -> ${B.slice(0, 12)}`);
  });
  test('failure shows what moved and what broke', () => {
    const t = formatReport(
      {
        ...base,
        commits: ['abc123 Change the thing', 'def456 Another'],
        commitTotal: 5,
        results: [
          { name: 'cargo', ok: false, lines: ['2 compiler errors', 'src/a.rs (2)'] },
          { name: 'mirrors', ok: true, lines: [] },
        ],
      },
      'text',
    );
    expect(t).toContain('canary FAILED');
    expect(t).toContain('What moved');
    expect(t).toContain(`${A.slice(0, 12)} -> ${B.slice(0, 12)}`);
    expect(t).toContain('abc123 Change the thing');
    expect(t).toContain('... 3 more commits');
    expect(t).toContain('What broke');
    expect(t).toContain('src/a.rs (2)');
    expect(t).toContain('passed: mirrors');
  });
  test('markdown form fences the details', () => {
    const t = formatReport({ ...base, results: [{ name: 'cargo', ok: false, lines: ['boom'] }] }, 'markdown');
    expect(t).toContain('## Canary FAILED');
    expect(t).toContain('```\nboom\n```');
  });
});

describe('runCanary (orchestration with fakes)', () => {
  const opts: Options = { coreRef: 'main', maxErrors: 20, restore: false };
  const core = { readFile: () => null, log: () => ({ commits: ['abc one'], total: 1 }) };
  const mk = (over: Partial<Deps> = {}, checks: Check[] = []): Deps => ({
    resolveRef: async () => B,
    bump: async (root, rev) => rewritePins(root, rev),
    openCore: async () => core,
    ensureCore: async (root) => join(root, '.core'),
    checks,
    restore: async () => {},
    ...over,
  });
  const quiet = () => {};

  test('a broken pin fails for the right reason: the check error is reported with old and new pin', async () => {
    const root = fakeRepo(A);
    const broken: Check = {
      name: 'cargo',
      run: async () => ({ name: 'cargo', ok: false, lines: renderCargoErrors(groupCargoErrors(SAMPLE), 20) }),
    };
    const { exitCode, report } = await runCanary(root, opts, mk({}, [broken]), quiet);
    expect(exitCode).toBe(1);
    const text = formatReport(report, 'text');
    expect(text).toContain(`${A.slice(0, 12)} -> ${B.slice(0, 12)}`);
    expect(text).toContain('nodespaced-sync/src/a.rs (2)');
    expect(report.commits).toEqual(['abc one']);
    // the pins really moved, all eight (the app manifest too)
    expect(extractPins([{ path: 'x', text: readFileSync(join(root, 'Cargo.toml'), 'utf8') }])[0].rev).toBe(B);
    expect(extractPins([{ path: 'x', text: readFileSync(join(root, 'app/Cargo.toml'), 'utf8') }]).map((p) => p.rev)).toEqual([B, B]);
  });
  test('passing checks exit zero', async () => {
    const root = fakeRepo(A);
    const ok: Check = { name: 'c', run: async () => ({ name: 'c', ok: true, lines: [] }) };
    expect((await runCanary(root, opts, mk({}, [ok]), quiet)).exitCode).toBe(0);
  });
  test('an unresolvable ref is an error naming the ref', async () => {
    const root = fakeRepo(A);
    await expect(runCanary(root, { ...opts, coreRef: 'nope' }, mk({ resolveRef: async () => null }), quiet)).rejects.toThrow("could not resolve core ref 'nope'");
  });
  test('a bump that leaves a pin behind is a failure', async () => {
    const root = fakeRepo(A);
    const half = mk({
      bump: async (r) => {
        const p = join(r, 'Cargo.toml');
        writeFileSync(p, readFileSync(p, 'utf8').replace(A, B));
      },
    });
    const { exitCode, report } = await runCanary(root, opts, half, quiet);
    expect(exitCode).toBe(1);
    expect(report.results[0].lines[0]).toContain('disagree');
  });
  test('a bump that moves nothing is a failure', async () => {
    const root = fakeRepo(A);
    const { exitCode, report } = await runCanary(root, opts, mk({ bump: async () => {} }), quiet);
    expect(exitCode).toBe(1);
    expect(report.results[0].lines[0]).toContain(`expected ${B}`);
  });
  test('a check that throws is reported as failed, others still run', async () => {
    const root = fakeRepo(A);
    const boom: Check = { name: 'boom', run: async () => { throw new Error('kaput'); } };
    const ok: Check = { name: 'ok', run: async () => ({ name: 'ok', ok: true, lines: [] }) };
    const { exitCode, report } = await runCanary(root, opts, mk({}, [boom, ok]), quiet);
    expect(exitCode).toBe(1);
    expect(report.results.map((r) => [r.name, r.ok])).toEqual([['boom', false], ['ok', true]]);
  });
  test('restore runs even when the checks fail', async () => {
    const root = fakeRepo(A);
    let restored = false;
    const bad: Check = { name: 'c', run: async () => ({ name: 'c', ok: false, lines: ['x'] }) };
    await runCanary(root, { ...opts, restore: true }, mk({ restore: async () => { restored = true; } }, [bad]), quiet);
    expect(restored).toBe(true);
  });
  test('an unchanged pin skips the bump', async () => {
    const root = fakeRepo(A);
    let bumped = false;
    await runCanary(root, opts, mk({ resolveRef: async () => A, bump: async () => { bumped = true; } }), quiet);
    expect(bumped).toBe(false);
  });
});

describe('mirror check against a real throwaway git repo standing in for core', () => {
  test('hash at a revision, then a quiet change goes stale', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'canary-core-'));
    const git = (...a: string[]) => {
      const p = Bun.spawnSync(['git', '-C', dir, '-c', 'user.name=t', '-c', 'user.email=t@t', ...a], { stdout: 'pipe', stderr: 'pipe' });
      if (p.exitCode !== 0) throw new Error(p.stderr.toString());
      return p.stdout.toString().trim();
    };
    git('init', '-q');
    writeFileSync(join(dir, 'win.rs'), 'fn capability() {}\n');
    git('add', '.');
    git('commit', '-qm', 'one');
    const r1 = git('rev-parse', 'HEAD');
    writeFileSync(join(dir, 'win.rs'), 'fn capability() { /* quiet change */ }\n');
    git('commit', '-qam', 'two');
    const r2 = git('rev-parse', 'HEAD');
    const show = (rev: string) => (p: string) => {
      const r = Bun.spawnSync(['git', '-C', dir, 'show', `${rev}:${p}`], { stdout: 'pipe', stderr: 'pipe' });
      return r.exitCode === 0 ? r.stdout.toString() : null;
    };
    const e: MirrorEntry = { workaround: 'app/t.rs', mirrors: 'win.rs', sha256: sha256(show(r1)('win.rs')!) };
    const local = { readLocal: () => 'x' };
    expect(checkMirrors([e], { ...local, readCore: show(r1) })[0].status).toBe('ok');
    expect(checkMirrors([e], { ...local, readCore: show(r2) })[0].status).toBe('stale');
    expect(checkMirrors([{ ...e, mirrors: 'gone.rs' }], { ...local, readCore: show(r2) })[0].status).toBe('missing');
  });
});

describe('the check list', () => {
  test('lock alignment runs before the compile, the app checks after it, mirrors last', () => {
    const names = CHECKS.map((c) => c.name);
    expect(names[0]).toBe('core lock alignment');
    expect(names.indexOf('cargo check --workspace --all-targets')).toBe(APP_PREPARE.length);
    expect(names.slice(-1)).toEqual(['mirrored workarounds']);
  });
  test('the app checks cover config, app tests, frontend build, svelte-check, sync tests and the import boundary', () => {
    expect(APP_CHECKS.map((c) => c.name)).toEqual([
      'tauri config',
      'app crate tests',
      'frontend build',
      'svelte-check',
      'sync frontend tests',
      'frontend import boundary',
    ]);
  });
  test('the core checkout is made once and shared by every check', async () => {
    const root = fakeRepo(A);
    let made = 0;
    const seen: string[] = [];
    const needsCore = (name: string): Check => ({
      name,
      run: async (ctx) => {
        seen.push(await ctx.coreCheckout());
        return { name, ok: true, lines: [] };
      },
    });
    const deps: Deps = {
      resolveRef: async () => B,
      bump: async (r, rev) => rewritePins(r, rev),
      openCore: async () => ({ readFile: () => null, log: () => null }),
      ensureCore: async (r) => {
        made++;
        return join(r, '.core');
      },
      checks: [needsCore('one'), needsCore('two'), needsCore('three')],
      restore: async () => {},
    };
    await runCanary(root, { coreRef: 'main', maxErrors: 20, restore: false }, deps, () => {});
    expect(made).toBe(1);
    expect(seen).toEqual([join(root, '.core'), join(root, '.core'), join(root, '.core')]);
  });
  test('a core checkout that cannot be made fails the checks that need it, not the others', async () => {
    const root = fakeRepo(A);
    const needs: Check = { name: 'needs', run: async (ctx) => { await ctx.coreCheckout(); return { name: 'needs', ok: true, lines: [] }; } };
    const free: Check = { name: 'free', run: async () => ({ name: 'free', ok: true, lines: [] }) };
    const deps: Deps = {
      resolveRef: async () => B,
      bump: async (r, rev) => rewritePins(r, rev),
      openCore: async () => ({ readFile: () => null, log: () => null }),
      ensureCore: async () => { throw new Error('clone refused'); },
      checks: [needs, free],
      restore: async () => {},
    };
    const { report } = await runCanary(root, { coreRef: 'main', maxErrors: 20, restore: false }, deps, () => {});
    expect(report.results.map((r) => [r.name, r.ok])).toEqual([['needs', false], ['free', true]]);
    expect(report.results[0].lines[0]).toContain('clone refused');
  });
});

describe('app check summaries', () => {
  const CARGO_TEST = [
    'running 3 tests',
    'test a::ok ... ok',
    'test window_capability_tests::the_app_crate_depends_directly ... FAILED',
    'test b::also_bad ... FAILED',
    'error: test failed, to rerun pass `-p nodespace-sync-app --bin nodespace-sync-app`',
  ].join('\n');
  test('failed tests are listed by name, the rerun hint is not an error', () => {
    const s = summarizeCargoTest(CARGO_TEST, 10);
    expect(s[0]).toBe('2 failed tests');
    expect(s).toContain('  window_capability_tests::the_app_crate_depends_directly');
    expect(s.join('\n')).not.toContain('to rerun');
  });
  const WITH_PANICS = [
    'running 2 tests',
    'test t::one ... FAILED',
    'test t::two ... FAILED',
    '',
    'failures:',
    '',
    '---- t::one stdout ----',
    "thread 't::one' panicked at src/x.rs:10:9:",
    'assertion failed: reached.contains("a")',
    'got: could not locate',
    'note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace',
    '',
    '---- t::two stdout ----',
    "thread 't::two' panicked at 'old style message', src/y.rs:3:5",
    '',
    'failures:',
    '    t::one',
    '    t::two',
    '',
    'test result: FAILED. 0 passed; 2 failed',
  ].join('\n');
  test('the first panic message of each failed test follows its name, both panic formats', () => {
    const s = summarizeCargoTest(WITH_PANICS, 10);
    expect(s).toEqual([
      '2 failed tests',
      '  t::one',
      '    assertion failed: reached.contains("a")',
      '    got: could not locate',
      '  t::two',
      '    old style message',
    ]);
  });
  test('panic messages are cut at the cap and a test with no block gets none', () => {
    expect(panicMessages(WITH_PANICS, 10).get('t::one')).toBe('assertion ...');
    expect(panicMessages('test x ... FAILED').size).toBe(0);
  });
  test('compiler errors are listed and capped', () => {
    const out = 'error[E0432]: unresolved import `a`\nerror[E0599]: no method\nerror: could not compile `x` (lib) due to 2 previous errors';
    expect(summarizeCargoTest(out, 1)).toEqual(['2 compiler errors', '  error[E0432]: unresolved import `a`']);
  });
  test('a failure with neither says so and shows the tail', () => {
    expect(summarizeCargoTest('Updating index\nfailed to select a version', 5)[0]).toContain('no failed test or compiler error');
  });
  test('svelte-check errors are file, position and message', () => {
    const out = [
      '1791 START "/x"',
      '1791 ERROR "../../../app/frontend/index.ts" 18:7 "Type \'number\' is not assignable to type \'string\'."',
      '1791 WARNING "a.svelte" 1:1 "unused"',
      '1791 COMPLETED 10 FILES 1 ERRORS 1 WARNINGS 2 FILES_WITH_PROBLEMS',
    ].join('\n');
    expect(summarizeSvelteCheck(out, 5)).toEqual([
      '1 type error',
      "../../../app/frontend/index.ts 18:7: Type 'number' is not assignable to type 'string'.",
    ]);
    expect(summarizeSvelteCheck('boom', 5)[0]).toContain('no ERROR lines');
  });
});

describe('scrubCredentials', () => {
  test('drops the core token and the git header config, keeps the rest', () => {
    const env = scrubCredentials({
      CORE_REPO_PAT: 'x',
      GIT_CONFIG_COUNT: '1',
      GIT_CONFIG_KEY_0: 'http.extraheader',
      GIT_CONFIG_VALUE_0: 'AUTHORIZATION: basic abc',
      PATH: '/bin',
      GIT_CONFIG_GLOBAL: '/dev/null',
    });
    expect(Object.keys(env).sort()).toEqual(['GIT_CONFIG_GLOBAL', 'PATH']);
  });
});

describe('the cargo steps do not see the core credential', () => {
  const secrets = {
    CORE_REPO_PAT: 'ghp_secret',
    GIT_CONFIG_COUNT: '1',
    GIT_CONFIG_KEY_0: 'http.https://github.com/.extraheader',
    GIT_CONFIG_VALUE_0: 'AUTHORIZATION: basic c2VjcmV0',
  };
  const realSpawn = runtime.spawn;
  const saved: Record<string, string | undefined> = {};
  let calls: { cmd: string[]; env: Record<string, string | undefined> }[] = [];

  beforeEach(() => {
    calls = [];
    for (const [k, v] of Object.entries(secrets)) {
      saved[k] = process.env[k];
      process.env[k] = v;
    }
    runtime.spawn = ((cmd: string[], o: { env: Record<string, string | undefined> }) => {
      calls.push({ cmd, env: o.env });
      return { stdout: new Blob(['']), stderr: new Blob(['']), exited: Promise.resolve(0) };
    }) as unknown as typeof Bun.spawn;
  });
  afterEach(() => {
    runtime.spawn = realSpawn;
    for (const k of Object.keys(secrets)) {
      if (saved[k] === undefined) delete process.env[k];
      else process.env[k] = saved[k];
    }
  });

  const ctx = { root: tmpdir(), opts: { coreRef: 'main', maxErrors: 5, restore: false } } as unknown as Ctx;
  const leaked = (env: Record<string, string | undefined>) => Object.keys(env).filter((k) => k in secrets);

  test('cargo check builds offline with the credential removed; only the fetch carries it', async () => {
    await cargoCheck.run(ctx);
    const [fetch, check] = calls;
    expect(fetch.cmd).toEqual(['cargo', 'fetch']);
    expect(leaked(fetch.env).sort()).toEqual(Object.keys(secrets).sort());
    expect(check.cmd.slice(0, 3)).toEqual(['cargo', 'check', '--offline']);
    expect(leaked(check.env)).toEqual([]);
  });

  test('cargo test builds and runs offline with the credential removed', async () => {
    await appTestsCheck.run(ctx);
    const test = calls.find((c) => c.cmd[1] === 'test')!;
    expect(test.cmd.slice(0, 3)).toEqual(['cargo', 'test', '--offline']);
    expect(leaked(test.env)).toEqual([]);
    expect(test.env.NODESPACE_HOME).toBeTruthy(); // the isolated test environment still applies
  });

  test('a failed fetch stops before the build', async () => {
    runtime.spawn = ((cmd: string[]) => {
      calls.push({ cmd, env: {} });
      return { stdout: new Blob(['']), stderr: new Blob(['auth failed']), exited: Promise.resolve(101) };
    }) as unknown as typeof Bun.spawn;
    const r = await cargoCheck.run(ctx);
    expect(r.ok).toBe(false);
    expect(calls.map((c) => c.cmd[1])).toEqual(['fetch']);
  });
});
