#!/usr/bin/env bun
/**
 * NodeSpace Sync — follow a core release.
 *
 * Does what a person does today when core publishes a release: moves the core pin, raises the Sync
 * patch version and runs the checks that already exist. It is driven by
 * .github/workflows/follow-core-release.yml (a manual run, or a repository dispatch event), and the
 * logic lives here so it can be tested without Actions (scripts/follow-core-release.test.ts).
 *
 *   bun run follow:core-release --core-ref <vX.Y.Z | 40-hex revision> [--execute]
 *
 * Steps, in order. The run stops at the FIRST one that fails and names it:
 *   1. resolve the core release to one commit (a tag is peeled to the commit it points at);
 *   2. check out core at that commit in .core/ (a clone, git-ignored);
 *   3. raise the Sync patch version (app/Cargo.toml, nodespaced-sync/Cargo.toml, the two Cargo.lock
 *      entries) and move the pin everywhere it is pinned (`bun run bump:core-rev <rev>`, which also
 *      aligns the Tauri-family lock and regenerates the app's generated files);
 *   4. `core lock alignment`   `bun run check:core-lock`
 *   5. `core shape record`     core's own shape record check, run in .core/
 *      `core shape changed`    the shape LEVEL or FLOOR in core's record differs between the old pin and
 *                              the new one. A new level means a database upgrade step in core, which
 *                              Sync relies on (a device declares its shape level), so a person decides.
 *                              A different hash at the same level (a new node type Sync ignores) passes.
 *   6. `previous-release gate` `bun run check:previous-release`
 *   7. `test suite`            `bun run scripts/test-gate.ts` (import boundary, cargo test, clippy), on CPU
 *
 * Two outcomes (plus one neutral):
 *   pass       every check passed. With --execute the change is committed on the branch
 *              `core-follow/<tag>` and pushed (the throwaway branch the publishing step starts from),
 *              and the result is written as outputs and as follow-core-release-result.json.
 *              NOTHING is published, tagged or released here.
 *   fail       a check failed or the shape changed. Nothing is committed or pushed. With --execute the
 *              run posts to ONE tracking issue (found by its fixed title, created when absent) naming
 *              the core release and the check, and the process exits 1 so the run fails.
 *   unchanged  the pin already is that commit: nothing to do, exit 0, no branch.
 *
 * Without --execute nothing leaves the machine (no push, no issue); the working tree is still edited,
 * so run it in a throwaway clone. It refuses a tree with uncommitted changes.
 *
 * Environment: CORE_REPO_PAT (optional while core is public) lets git and cargo read core;
 * GITHUB_TOKEN pushes the branch and posts the issue; GITHUB_REPOSITORY, GITHUB_RUN_ID and
 * GITHUB_SERVER_URL name the run. Secrets are only ever put in the environment of the commands that
 * need them and are never printed.
 */

import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'fs';
import { dirname, join } from 'path';

export const CORE_GIT = 'https://github.com/NodeSpaceAI/nodespace-core.git';
export const TRACKING_TITLE = 'Sync stopped following a core release';
export const RESULT_FILE = 'follow-core-release-result.json';
export const BRANCH_PREFIX = 'core-follow/';
export const SHAPE_CURRENT = 'packages/core/shape-record/current.json';
export const VERSIONED_MANIFESTS = ['app/Cargo.toml', 'nodespaced-sync/Cargo.toml'];
export const VERSIONED_LOCK_PACKAGES = ['nodespace-sync-app', 'nodespaced-sync'];
export const PIN_MANIFESTS = ['Cargo.toml', 'nodespaced-sync/Cargo.toml', 'app/Cargo.toml'];
export const DETAIL_LINES = 30;

// ─── Pure helpers ────────────────────────────────────────────────────────────────────

export interface Options {
  coreRef: string;
  execute: boolean;
}

export function parseArgs(argv: string[]): Options {
  let coreRef = '';
  let execute = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--execute') execute = true;
    else if (a === '--core-ref') coreRef = argv[++i] ?? '';
    else throw new Error(`unknown argument '${a}'`);
  }
  if (!coreRef) throw new Error('--core-ref <vX.Y.Z | 40-hex revision> is required');
  return { coreRef, execute };
}

/** A core release is named by a tag `vX.Y.Z` or by a full commit. Anything else (a branch, a flag, a path) is refused. */
export function validateCoreRef(ref: string): { kind: 'tag' | 'rev'; ref: string } {
  const v = ref.trim();
  if (/^v\d+\.\d+\.\d+$/.test(v)) return { kind: 'tag', ref: v };
  if (/^[0-9a-f]{40}$/.test(v)) return { kind: 'rev', ref: v };
  throw new Error(`'${ref}' is not a core release: give a tag like v0.3.21 or a full 40-character commit`);
}

/** The commit a tag points at, from `git ls-remote <url> refs/tags/<tag> refs/tags/<tag>^{}`. The peeled line wins (an annotated tag). */
export function commitFromLsRemote(output: string, tag: string): string | null {
  let direct: string | null = null;
  for (const line of output.split('\n')) {
    const [sha, name] = line.trim().split(/\s+/);
    if (!/^[0-9a-f]{40}$/.test(sha ?? '')) continue;
    if (name === `refs/tags/${tag}^{}`) return sha;
    if (name === `refs/tags/${tag}`) direct = sha;
  }
  return direct;
}

export function bumpPatch(version: string): string {
  const m = version.match(/^(\d+)\.(\d+)\.(\d+)$/);
  if (!m) throw new Error(`'${version}' is not a plain x.y.z version`);
  return `${m[1]}.${m[2]}.${Number(m[3]) + 1}`;
}

/** The version in the `[package]` table. */
export function packageVersion(manifest: string): string | null {
  let inPackage = false;
  for (const line of manifest.split('\n')) {
    if (/^\[/.test(line)) inPackage = line.trim() === '[package]';
    else if (inPackage) {
      const m = line.match(/^version\s*=\s*"([^"]+)"/);
      if (m) return m[1];
    }
  }
  return null;
}

/** Replace the `[package]` version `from` by `to`; throws when it is not `from` (a manifest out of step). */
export function setPackageVersion(manifest: string, from: string, to: string): string {
  let inPackage = false;
  let done = false;
  const out = manifest.split('\n').map((line) => {
    if (/^\[/.test(line)) inPackage = line.trim() === '[package]';
    else if (inPackage && !done && /^version\s*=\s*"/.test(line)) {
      if (!line.includes(`"${from}"`)) throw new Error(`the manifest version is not ${from}: ${line.trim()}`);
      done = true;
      return line.replace(`"${from}"`, `"${to}"`);
    }
    return line;
  });
  if (!done) throw new Error('the manifest has no [package] version');
  return out.join('\n');
}

/** Replace the version of each named package in Cargo.lock; throws when one is missing or not at `from`. */
export function setLockVersions(lock: string, names: string[], from: string, to: string): string {
  let out = lock;
  for (const name of names) {
    const block = `name = "${name}"\nversion = "${from}"\n`;
    const at = out.indexOf(`[[package]]\n${block}`);
    if (at < 0) throw new Error(`Cargo.lock has no package ${name} at ${from}`);
    out = out.slice(0, at) + `[[package]]\nname = "${name}"\nversion = "${to}"\n` + out.slice(at + `[[package]]\n${block}`.length);
  }
  return out;
}

export interface Shape {
  level: number;
  floor: number;
}

/** The shape level and floor of a core shape record snapshot (`current.json`), or null when it has none. */
export function parseShape(json: string | null): Shape | null {
  if (!json) return null;
  try {
    const v = JSON.parse(json);
    return Number.isInteger(v?.level) && Number.isInteger(v?.floor) ? { level: v.level, floor: v.floor } : null;
  } catch {
    return null;
  }
}

/** Null when Sync can follow; otherwise why a person has to look. A new hash at the same level and floor is not a change. */
export function shapeChange(oldShape: Shape | null, newShape: Shape | null): string | null {
  if (!newShape) return 'core at the new release has no readable shape record, so the shape Sync relies on cannot be compared';
  if (!oldShape) return 'core at the current pin has no readable shape record, so the shape Sync relies on cannot be compared';
  if (oldShape.level !== newShape.level || oldShape.floor !== newShape.floor) {
    return `core's shape level went from ${oldShape.level} to ${newShape.level} and its floor from ${oldShape.floor} to ${newShape.floor}; a person decides whether Sync can follow`;
  }
  return null;
}

/** Lines of git config that make git (and cargo's git CLI) send `token` to github.com. The token is only ever in the returned env. */
export function authEnv(token: string): Record<string, string> {
  const header = Buffer.from(`x-access-token:${token}`).toString('base64');
  return {
    GIT_CONFIG_COUNT: '1',
    GIT_CONFIG_KEY_0: 'http.https://github.com/.extraheader',
    GIT_CONFIG_VALUE_0: `AUTHORIZATION: basic ${header}`,
  };
}

/** The last lines of a command's output, with anything that looks like a credential line dropped. */
export function tail(output: string, lines = DETAIL_LINES): string {
  const kept = output
    .split('\n')
    .filter((l) => !/authorization|x-access-token|extraheader|ghp_|github_pat_/i.test(l))
    .map((l) => l.replace(/\u001b\[[0-9;]*m/g, '').trimEnd());
  while (kept.length && kept[kept.length - 1] === '') kept.pop();
  return kept.slice(-lines).join('\n');
}

export function branchFor(core: { kind: 'tag' | 'rev'; ref: string }, rev: string): string {
  return `${BRANCH_PREFIX}${core.kind === 'tag' ? core.ref : `rev-${rev.slice(0, 12)}`}`;
}

export function coreLabel(core: { kind: 'tag' | 'rev'; ref: string }, rev: string): string {
  return core.kind === 'tag' ? `${core.ref} (${rev.slice(0, 12)})` : `commit ${rev.slice(0, 12)}`;
}

export type Outcome = 'pass' | 'fail' | 'unchanged';

export interface Result {
  outcome: Outcome;
  core: string;
  coreRev: string;
  previousCoreRev: string;
  version: string;
  branch: string;
  failedCheck: string;
  detail: string;
  checks: { name: string; status: 'passed' | 'failed' | 'skipped' }[];
}

export function trackingComment(r: Result, runUrl: string): string {
  return [
    `Sync did not follow core release ${r.core}.`,
    '',
    `Stopped at: ${r.failedCheck}`,
    '',
    '```',
    r.detail || '(no output)',
    '```',
    '',
    `Nothing was prepared for publishing. Run: ${runUrl || '(run address not available)'}`,
  ].join('\n');
}

// ─── The run ─────────────────────────────────────────────────────────────────────────

export interface ShResult {
  code: number;
  out: string;
}

export interface Deps {
  /** Run a command (never through a shell), streaming and capturing its output. `env` adds to the process environment. */
  sh(cmd: string[], opts?: { cwd?: string; env?: Record<string, string> }): Promise<ShResult>;
  read(path: string): string;
  write(path: string, text: string): void;
  exists(path: string): boolean;
  /** Environment values (never printed). */
  env: Record<string, string | undefined>;
  log(line: string): void;
}

type Step = { name: string; run: () => Promise<string | null> }; // null = passed, string = why it failed

function fail(name: string, detail: string): never {
  throw new StepFailure(name, detail);
}

class StepFailure extends Error {
  constructor(
    public check: string,
    public detail: string,
  ) {
    super(`${check}: ${detail}`);
  }
}

export async function followCoreRelease(root: string, opts: Options, deps: Deps): Promise<Result> {
  const p = (rel: string) => join(root, rel);
  const git = (args: string[], env?: Record<string, string>, cwd = root) => deps.sh(['git', ...args], { cwd, env });
  const coreAuth = deps.env.CORE_REPO_PAT ? authEnv(deps.env.CORE_REPO_PAT) : {};
  const result: Result = {
    outcome: 'fail', core: opts.coreRef, coreRev: '', previousCoreRev: '', version: '', branch: '',
    failedCheck: '', detail: '', checks: [],
  };
  const core = validateCoreRef(opts.coreRef);
  const coreDir = p('.core');

  const must = async (name: string, r: Promise<ShResult>, what: string) => {
    const x = await r;
    if (x.code !== 0) fail(name, `${what} failed (exit ${x.code})\n${tail(x.out)}`);
    return x.out;
  };

  const steps: Step[] = [
    {
      name: 'resolve core release',
      run: async () => {
        if (core.kind === 'rev') result.coreRev = core.ref;
        else {
          const out = await must('resolve core release', deps.sh(['git', 'ls-remote', CORE_GIT, `refs/tags/${core.ref}`, `refs/tags/${core.ref}^{}`], { cwd: root, env: coreAuth }), 'git ls-remote');
          const rev = commitFromLsRemote(out, core.ref);
          if (!rev) return `core has no tag ${core.ref}`;
          result.coreRev = rev;
        }
        result.core = coreLabel(core, result.coreRev);
        result.branch = branchFor(core, result.coreRev);
        const pins = PIN_MANIFESTS.map((m) => deps.read(p(m)).match(/nodespace-core\.git", rev = "([0-9a-f]{40})"/)?.[1]).filter(Boolean);
        if (!pins.length) return 'no core pin found in the manifests';
        result.previousCoreRev = pins[0]!;
        return null;
      },
    },
    {
      name: 'core checkout',
      run: async () => {
        if (!deps.exists(join(coreDir, '.git'))) {
          await must('core checkout', deps.sh(['git', 'clone', '--quiet', '--filter=blob:none', CORE_GIT, coreDir], { cwd: root, env: coreAuth }), 'git clone of core');
        }
        for (const rev of [result.previousCoreRev, result.coreRev]) {
          await must('core checkout', git(['fetch', '--quiet', 'origin', rev], coreAuth, coreDir), `fetching core ${rev.slice(0, 12)}`);
        }
        await must('core checkout', git(['-c', 'core.hooksPath=/dev/null', 'checkout', '--quiet', '--detach', result.coreRev], coreAuth, coreDir), 'checking out core');
        return null;
      },
    },
    {
      name: 'move the pin and raise the version',
      run: async () => {
        if (result.previousCoreRev === result.coreRev) return null; // handled after the steps
        const from = packageVersion(deps.read(p('app/Cargo.toml')));
        if (!from) return 'app/Cargo.toml has no plain [package] version';
        const to = bumpPatch(from);
        result.version = to;
        for (const m of VERSIONED_MANIFESTS) deps.write(p(m), setPackageVersion(deps.read(p(m)), from, to));
        deps.write(p('Cargo.lock'), setLockVersions(deps.read(p('Cargo.lock')), VERSIONED_LOCK_PACKAGES, from, to));
        // After the version, so the regenerated app files carry the new one.
        await must('move the pin and raise the version', deps.sh(['bun', 'run', 'bump:core-rev', result.coreRev], { cwd: root, env: coreAuth }), 'bun run bump:core-rev');
        return null;
      },
    },
    {
      name: 'core lock alignment',
      run: async () => {
        const x = await deps.sh(['bun', 'run', 'check:core-lock'], { cwd: root, env: coreAuth });
        return x.code === 0 ? null : tail(x.out);
      },
    },
    {
      name: 'core shape record',
      run: async () => {
        const x = await deps.sh(['cargo', 'run', '-q', '-p', 'nodespace-core', '--example', 'shape_record', '--', 'check'], { cwd: coreDir, env: coreAuth });
        return x.code === 0 ? null : tail(x.out);
      },
    },
    {
      name: 'core shape changed',
      run: async () => {
        const at = async (rev: string) => {
          const x = await git(['show', `${rev}:${SHAPE_CURRENT}`], coreAuth, coreDir);
          return x.code === 0 ? parseShape(x.out) : null;
        };
        return shapeChange(await at(result.previousCoreRev), await at(result.coreRev));
      },
    },
    {
      name: 'previous-release gate',
      run: async () => {
        const token = deps.env.GITHUB_TOKEN ? { GH_TOKEN: deps.env.GITHUB_TOKEN } : {};
        const x = await deps.sh(['bun', 'run', 'check:previous-release'], { cwd: root, env: { ...coreAuth, ...token } });
        return x.code === 0 ? null : tail(x.out);
      },
    },
    {
      name: 'test suite',
      run: async () => {
        const x = await deps.sh(['bun', 'run', 'scripts/test-gate.ts'], {
          cwd: root,
          // CPU only, and no machine slot: a hosted runner has no shared lock directory.
          env: { ...coreAuth, NODESPACE_FORCE_CPU: '1', NODESPACE_GATE_NO_LOCK: '1', CARGO_INCREMENTAL: '0' },
        });
        return x.code === 0 ? null : tail(x.out);
      },
    },
  ];

  const dirty = await git(['status', '--porcelain']);
  if (dirty.out.trim()) throw new Error('the working tree has uncommitted changes; run this in a clean checkout');

  try {
    for (const step of steps) {
      deps.log(`\n== ${step.name}`);
      let problem: string | null;
      try {
        problem = await step.run();
      } catch (e) {
        if (e instanceof StepFailure) {
          result.checks.push({ name: step.name, status: 'failed' });
          result.failedCheck = e.check;
          result.detail = e.detail;
          break;
        }
        throw e;
      }
      if (problem === null) {
        result.checks.push({ name: step.name, status: 'passed' });
        if (step.name === 'move the pin and raise the version' && result.previousCoreRev === result.coreRev) {
          result.outcome = 'unchanged';
          return result;
        }
      } else {
        result.checks.push({ name: step.name, status: 'failed' });
        result.failedCheck = step.name;
        result.detail = problem;
        break;
      }
    }
  } catch (e) {
    result.failedCheck = result.failedCheck || 'run setup';
    result.detail = tail(String((e as Error)?.message ?? e));
  }

  if (result.failedCheck) {
    result.outcome = 'fail';
    result.branch = '';
    return result;
  }
  result.outcome = 'pass';
  return result;
}

/** Commit the prepared change on the throwaway branch and push it. Only called for a pass, with --execute. */
export async function publishBranch(root: string, r: Result, deps: Deps): Promise<void> {
  const token = deps.env.GITHUB_TOKEN;
  if (!token) throw new Error('GITHUB_TOKEN is needed to push the branch');
  const git = async (args: string[], env?: Record<string, string>) => {
    const x = await deps.sh(['git', ...args], { cwd: root, env });
    if (x.code !== 0) throw new Error(`git ${args[0]} failed (exit ${x.code})\n${tail(x.out)}`);
    return x.out;
  };
  await git(['checkout', '-B', r.branch]);
  await git(['add', '--', 'Cargo.toml', 'Cargo.lock', 'nodespaced-sync/Cargo.toml', 'app']);
  const identity = ['-c', 'user.name=github-actions[bot]', '-c', 'user.email=41898282+github-actions[bot]@users.noreply.github.com'];
  await git([...identity, 'commit', '--quiet', '--no-verify', '-m', `Sync ${r.version} builds on the core ${r.core} release`, '-m', `Moves every core pin to ${r.coreRev} and raises the Sync release version to ${r.version}. Every check passed on this change; it is not published.`]);
  // A re-run for the same core release replaces its own earlier branch, and only that one.
  const seen = (await git(['ls-remote', 'origin', `refs/heads/${r.branch}`], authEnv(token))).split(/\s+/)[0] ?? '';
  const lease = `--force-with-lease=refs/heads/${r.branch}:${/^[0-9a-f]{40}$/.test(seen) ? seen : ''}`;
  await git(['push', lease, 'origin', `HEAD:refs/heads/${r.branch}`], authEnv(token));
  const head = (await git(['rev-parse', 'HEAD'])).trim();
  const remote = ((await git(['ls-remote', 'origin', `refs/heads/${r.branch}`], authEnv(token))).split(/\s+/)[0] ?? '').trim();
  if (remote !== head) throw new Error(`the pushed branch ${r.branch} is at ${remote.slice(0, 12)}, not ${head.slice(0, 12)}`);
}

/** Post to the ONE tracking issue (found by its title; created when there is none). */
export async function postTracking(r: Result, deps: Deps): Promise<void> {
  const repo = deps.env.GITHUB_REPOSITORY;
  const token = deps.env.GITHUB_TOKEN;
  if (!repo || !token) throw new Error('GITHUB_REPOSITORY and GITHUB_TOKEN are needed to post to the tracking issue');
  const env = { GH_TOKEN: token };
  const runUrl = deps.env.GITHUB_RUN_ID ? `${deps.env.GITHUB_SERVER_URL ?? 'https://github.com'}/${repo}/actions/runs/${deps.env.GITHUB_RUN_ID}` : '';
  const body = trackingComment(r, runUrl);
  const listed = await deps.sh(['gh', 'issue', 'list', '--repo', repo, '--state', 'open', '--limit', '100', '--json', 'number,title'], { env });
  if (listed.code !== 0) throw new Error(`gh issue list failed\n${tail(listed.out)}`);
  const found = (JSON.parse(listed.out) as { number: number; title: string }[]).find((i) => i.title === TRACKING_TITLE);
  const x = found
    ? await deps.sh(['gh', 'issue', 'comment', String(found.number), '--repo', repo, '--body', body], { env })
    : await deps.sh(['gh', 'issue', 'create', '--repo', repo, '--title', TRACKING_TITLE, '--body', body], { env });
  if (x.code !== 0) throw new Error(`posting to the tracking issue failed\n${tail(x.out)}`);
}

export function summaryMarkdown(r: Result): string {
  const rows = r.checks.map((c) => `| ${c.name} | ${c.status} |`).join('\n');
  const head =
    r.outcome === 'pass' ? `Core ${r.core}: every check passed. Prepared branch \`${r.branch}\` at Sync ${r.version}. Nothing was published.`
    : r.outcome === 'unchanged' ? `Core ${r.core}: Sync is already pinned there. Nothing to do.`
    : `Core ${r.core}: stopped at **${r.failedCheck}**. Nothing was prepared for publishing.`;
  return `${head}\n\n| Check | Result |\n| --- | --- |\n${rows}\n${r.failedCheck ? `\n\`\`\`\n${r.detail}\n\`\`\`\n` : ''}`;
}

// ─── Entry point ─────────────────────────────────────────────────────────────────────

export function realDeps(): Deps {
  return {
    async sh(cmd, opts = {}) {
      const proc = Bun.spawn(cmd, { cwd: opts.cwd, env: { ...process.env, ...opts.env }, stdout: 'pipe', stderr: 'pipe', stdin: 'ignore' });
      let out = '';
      const pump = async (s: ReadableStream<Uint8Array>, to: NodeJS.WriteStream) => {
        for await (const chunk of s) {
          const text = Buffer.from(chunk).toString();
          out += text;
          // The logs show the command's output, minus anything that looks like a credential.
          to.write(tail(text, 100000) + (text.endsWith('\n') ? '\n' : ''));
        }
      };
      await Promise.all([pump(proc.stdout, process.stdout), pump(proc.stderr, process.stderr)]);
      return { code: await proc.exited, out };
    },
    read: (path) => readFileSync(path, 'utf8'),
    write: (path, text) => writeFileSync(path, text),
    exists: (path) => existsSync(path),
    env: process.env,
    log: (line) => console.log(line),
  };
}

if (import.meta.main) {
  const root = dirname(import.meta.dir);
  const deps = realDeps();
  let opts: Options;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (e) {
    console.error(`error: ${(e as Error).message}`);
    process.exit(2);
  }
  if (process.env.GITHUB_ACTIONS) {
    for (const secret of [process.env.CORE_REPO_PAT, process.env.GITHUB_TOKEN]) {
      if (secret) console.log(`::add-mask::${Buffer.from(`x-access-token:${secret}`).toString('base64')}`);
    }
  }
  let result: Result;
  try {
    validateCoreRef(opts.coreRef);
    result = await followCoreRelease(root, opts, deps);
  } catch (e) {
    result = {
      outcome: 'fail', core: opts.coreRef.slice(0, 80), coreRev: '', previousCoreRev: '', version: '', branch: '',
      failedCheck: 'run setup', detail: tail(String((e as Error).message ?? e)), checks: [],
    };
  }
  try {
    if (result.outcome === 'pass' && opts.execute) await publishBranch(root, result, deps);
    else if (result.outcome === 'pass') console.log(`dry run: would push ${result.branch}`);
  } catch (e) {
    result.outcome = 'fail';
    result.failedCheck = 'push the prepared branch';
    result.detail = tail(String((e as Error).message ?? e));
    result.branch = '';
  }
  writeFileSync(join(root, RESULT_FILE), JSON.stringify(result, null, 2) + '\n');
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(
      process.env.GITHUB_OUTPUT,
      [`result=${result.outcome}`, `core_rev=${result.coreRev}`, `version=${result.version}`, `branch=${result.branch}`, `failed_check=${result.failedCheck}`].join('\n') + '\n',
    );
  }
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, summaryMarkdown(result) + '\n');
  console.log(`\nresult: ${result.outcome}${result.failedCheck ? ` (stopped at ${result.failedCheck})` : ''}`);
  if (result.outcome === 'fail') {
    if (opts.execute) {
      try {
        await postTracking(result, deps);
      } catch (e) {
        console.error(`could not post to the tracking issue: ${(e as Error).message}`);
      }
    } else console.log(`dry run: would post to the tracking issue "${TRACKING_TITLE}"`);
    process.exit(1);
  }
}
