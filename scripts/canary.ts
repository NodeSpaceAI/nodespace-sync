#!/usr/bin/env bun
/**
 * NodeSpace Sync — the nightly core canary.
 *
 * Core makes no compatibility promise about its extension points (ADR-082 section 8):
 * everything Sync ships comes from ONE pinned core revision, so a core change reaches
 * Sync only when Sync moves its pin. The canary tells us early whether the NEXT core
 * revision would break Sync. It runs as a scheduled job (.github/workflows/canary.yml),
 * and locally as `bun run canary`.
 *
 * What it does
 *   1. Records the current core pin (all eight rev entries in three manifests).
 *   2. Picks the target: the tip of core's `main`, or `--core-ref <rev|tag|branch>`.
 *   3. Moves all eight pins to it WITHOUT committing, through scripts/bump-core-rev.ts
 *      (which also re-resolves Cargo.lock). The canary never commits or pushes; in CI
 *      the checkout is thrown away, locally pass `--restore` to undo the edit.
 *   4. Runs the checks (see CHECKS below), each one independent of the others.
 *   5. On failure prints WHAT MOVED (old pin -> new pin, core's commit range) and WHAT
 *      BROKE (error count, the first N errors grouped by file) and exits non-zero. On
 *      success prints one OK line. With GITHUB_STEP_SUMMARY set, the same report is
 *      appended to the job summary as markdown.
 *
 * Usage
 *   bun run canary                            # core main tip
 *   bun run canary --core-ref v0.3.5          # a tag, branch or 40-hex rev
 *   bun run canary --max-errors 40 --restore  # show 40 errors; undo the pin edit after
 *   bun run canary --core-dir ~/nodespace/core   # read core history/files from a local
 *                                                #   clone instead of fetching them
 *
 * CHECKS, in the order they run (each is independent: one failing does not stop the others)
 *   - `core lock alignment` (APP_PREPARE; it edits Cargo.lock, so it runs before every compile):
 *     check out core at the new pin into <repo>/.core, align the Tauri-family and tonic
 *     versions in Cargo.lock to core's lockfile (`scripts/check-core-lock-alignment.ts --fix`,
 *     the same step `bump:core-rev` runs) and fail if they cannot be aligned;
 *   - `cargo check --workspace --all-targets` (the daemon, the app crate and the plugin);
 *   - the APP_CHECKS below;
 *   - the mirrored-workarounds check (below).
 *
 * APP_CHECKS (the Sync app, against the core at the new pin; no bundling, signing or
 * notarization, those stay in the installer pipeline)
 *   - `tauri config`: regenerate app/tauri.conf.json and app/Info.sync.plist from core's
 *     config at the new pin and diff them with the committed ones
 *     (`scripts/gen-sync-tauri-conf.ts --check`);
 *   - `app crate tests`: `cargo test` of the app crate and the plugin (the window-capability
 *     contract against the new core capability, the plugin against its fake daemon);
 *   - `frontend build`: core's frontend built with the Sync extension injected through
 *     NODESPACE_EXTENSIONS;
 *   - `svelte-check`: the Sync frontend type-checked inside core's project
 *     (`scripts/svelte-check-sync-frontend.ts`; essential: it catches a component whose props
 *     no longer match the contribution type, which the build and the unit tests both accept);
 *   - `sync frontend tests`: the Sync vitest files, run by core's vitest in core's environment;
 *   - `frontend import boundary`: the Sync frontend imports only the extension API,
 *     `@tauri-apps/api` and `svelte` (`scripts/check-sync-frontend-imports.ts`).
 *
 * Needs, besides the daemon's: bun, a way to clone core (CORE_REPO_PAT in the hosted job; any
 * git credentials locally, or `--core-dir <clone>` to clone from a local copy), and on Linux
 * the Tauri system libraries (libwebkit2gtk-4.1-dev, libsoup-3.0-dev, see the workflow).
 *
 * MIRRORED WORKAROUNDS (the convention; also in CLAUDE.md under Development Standards)
 *   Every workaround in this repo that MIRRORS core code carries a comment directly above
 *   it that names the core file it mirrors, and has one entry in `canary/mirrors.json`:
 *
 *     { "workaround": "<path>[:<anchor>]",  // where the copy lives in this repo; the
 *                                           //   anchor is a line number or a text that
 *                                           //   must occur in that file
 *       "mirrors": "<path in nodespace-core>",
 *       "lines": [first, last],             // optional: hash only this 1-based region
 *       "sha256": "<hash of the mirrored file (or region) when the copy was made>",
 *       "note": "why this copy exists" }
 *
 *   The canary fetches the mirrored file at the TARGET core revision and compares its
 *   sha256 with the entry. A changed hash is a failure naming the entry: a quiet core
 *   change (one that does not break the build) would otherwise leave the copy stale.
 *   After reviewing the core change and updating the copy, refresh the hash with
 *   `bun run canary --hash <core-path> [--core-ref ...] [--lines a-b]`. A missing core
 *   file, or a workaround location that no longer exists here, is also a failure.
 *   Registered today: the app's copy of core's window-capability test
 *   (app/src/window_capability_tests.rs), the app build script's sidecar staging loop
 *   (app/build.rs), and core's gate-lock module with its tests (scripts/gate-lock*.ts). If one bites twice, that is the signal for core to add a
 *   generic hook.
 *
 * Everything below the `main` guard is pure or dependency-injected so
 * scripts/canary.test.ts can test it without cargo, the network or a core checkout.
 */

import { createHash } from 'crypto';
import { appendFileSync, existsSync, mkdtempSync, readFileSync } from 'fs';
import { tmpdir } from 'os';
import { dirname, join } from 'path';
import { violations as importViolations } from './check-sync-frontend-imports';

export const CORE_GIT = 'https://github.com/NodeSpaceAI/nodespace-core.git';
export const EXPECTED_PINS = 8;
export const DEFAULT_MAX_ERRORS = 20;
export const MANIFEST_FILES = ['Cargo.toml', 'nodespaced-sync/Cargo.toml', 'app/Cargo.toml'];
export const MIRRORS_FILE = 'canary/mirrors.json';

// ─── Types ───────────────────────────────────────────────────────────────────────────

export interface Options {
  coreRef: string;
  coreDir?: string;
  maxErrors: number;
  restore: boolean;
  hash?: string;
  lines?: [number, number];
}

export interface Pin {
  file: string;
  line: number;
  rev: string;
}

export interface CargoError {
  code: string | null;
  message: string;
  line: number | null;
}

export interface ErrorGroup {
  file: string;
  errors: CargoError[];
}

export interface CargoSummary {
  errorCount: number;
  groups: ErrorGroup[];
}

export interface MirrorEntry {
  workaround: string;
  mirrors: string;
  sha256: string;
  note?: string;
  lines?: [number, number];
}

export type MirrorStatus = 'ok' | 'stale' | 'missing' | 'orphaned' | 'invalid';

export interface MirrorFinding {
  entry: string;
  status: MirrorStatus;
  detail: string;
}

export interface CheckResult {
  name: string;
  ok: boolean;
  /** Human-readable findings, already trimmed to the requested size. */
  lines: string[];
}

export interface ReportInput {
  coreRef: string;
  oldRev: string;
  newRev: string;
  /** `git log --oneline old..new`, newest first; null when it could not be produced. */
  commits: string[] | null;
  commitTotal?: number;
  results: CheckResult[];
}

// ─── Argument parsing ────────────────────────────────────────────────────────────────

export class UsageError extends Error {}

export function parseArgs(argv: string[]): Options | 'help' {
  const opts: Options = { coreRef: 'main', maxErrors: DEFAULT_MAX_ERRORS, restore: false };
  const value = (i: number, flag: string): string => {
    const v = argv[i + 1];
    if (v === undefined || v.startsWith('--')) throw new UsageError(`${flag} needs a value`);
    return v;
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--help' || a === '-h') return 'help';
    else if (a === '--restore') opts.restore = true;
    else if (a === '--core-ref') opts.coreRef = value(i++, a);
    else if (a === '--core-dir') opts.coreDir = value(i++, a);
    else if (a === '--hash') opts.hash = value(i++, a);
    else if (a === '--lines') {
      const m = value(i++, a).match(/^(\d+)-(\d+)$/);
      if (!m || Number(m[1]) < 1 || Number(m[2]) < Number(m[1])) {
        throw new UsageError('--lines needs a range like 10-40 (1-based, first <= last)');
      }
      opts.lines = [Number(m[1]), Number(m[2])];
    } else if (a === '--max-errors') {
      const n = value(i++, a);
      if (!/^\d+$/.test(n) || Number(n) < 1) throw new UsageError('--max-errors needs a positive integer');
      opts.maxErrors = Number(n);
    } else throw new UsageError(`unknown argument '${a}'`);
  }
  if (opts.lines && !opts.hash) throw new UsageError('--lines only makes sense with --hash');
  return opts;
}

export const HELP = [
  'NodeSpace Sync core canary: moves the core pin without committing and runs the checks.',
  '',
  'Usage:',
  '  bun run canary [--core-ref <rev|tag|branch>] [--max-errors N] [--restore] [--core-dir <path>]',
  '  bun run canary --hash <core-path> [--lines a-b] [--core-ref ...] [--core-dir <path>]',
  '',
  '  --core-ref     target core revision (default: tip of core main)',
  '  --max-errors   how many compiler errors to list in the report (default 20)',
  '  --restore      undo the pin edit (manifests + Cargo.lock) afterwards; for local runs',
  '  --core-dir     read core history and files from this local clone instead of fetching',
  '  --hash         print the sha256 to record in canary/mirrors.json for a core file',
].join('\n');

// ─── Pins ────────────────────────────────────────────────────────────────────────────

const PIN_RE = /nodespace-core\.git", rev = "([0-9a-f]{40})"/;

export function extractPins(files: { path: string; text: string }[]): Pin[] {
  const pins: Pin[] = [];
  for (const f of files) {
    f.text.split('\n').forEach((line, i) => {
      const m = line.match(PIN_RE);
      if (m) pins.push({ file: f.path, line: i + 1, rev: m[1] });
    });
  }
  return pins;
}

/** Returns the single revision all pins share, or throws describing the inconsistency. */
export function currentPin(pins: Pin[]): string {
  if (pins.length !== EXPECTED_PINS) {
    throw new Error(
      `expected ${EXPECTED_PINS} core pins, found ${pins.length}: ` +
        (pins.map((p) => `${p.file}:${p.line}`).join(', ') || 'none'),
    );
  }
  const revs = new Set(pins.map((p) => p.rev));
  if (revs.size !== 1) {
    throw new Error(
      'core pins disagree: ' + pins.map((p) => `${p.file}:${p.line}=${p.rev.slice(0, 12)}`).join(', '),
    );
  }
  return pins[0].rev;
}

/** Picks the commit out of `git ls-remote <url> <ref> <ref>^{}` (peeled tag wins). */
export function parseLsRemote(output: string, ref: string): string | null {
  let direct: string | null = null;
  let peeled: string | null = null;
  for (const line of output.split('\n')) {
    const [sha, name] = line.trim().split(/\s+/);
    if (!sha || !name || !/^[0-9a-f]{40}$/.test(sha)) continue;
    if (name.endsWith('^{}')) peeled ??= sha;
    else if (name === ref || name === `refs/heads/${ref}` || name === `refs/tags/${ref}`) {
      // First exact match wins; an annotated tag's peeled commit (above) takes precedence.
      direct ??= sha;
    }
  }
  return peeled ?? direct;
}

// ─── Cargo errors ────────────────────────────────────────────────────────────────────

/** Groups the `error` diagnostics of `cargo check --message-format=json` output by file. */
export function groupCargoErrors(jsonLines: string): CargoSummary {
  const byFile = new Map<string, CargoError[]>();
  let errorCount = 0;
  for (const raw of jsonLines.split('\n')) {
    if (!raw.startsWith('{')) continue;
    let msg: any;
    try {
      msg = JSON.parse(raw);
    } catch {
      continue;
    }
    if (msg.reason !== 'compiler-message') continue;
    const d = msg.message;
    if (!d || d.level !== 'error') continue;
    // The trailing "aborting due to N previous errors" lines are not errors of their own.
    if (/^aborting due to|^could not compile/.test(d.message ?? '')) continue;
    const span = (d.spans ?? []).find((s: any) => s.is_primary) ?? d.spans?.[0];
    const file: string = span?.file_name ?? '(no source location)';
    const list = byFile.get(file) ?? [];
    list.push({ code: d.code?.code ?? null, message: String(d.message ?? ''), line: span?.line_start ?? null });
    byFile.set(file, list);
    errorCount++;
  }
  const groups = [...byFile.entries()]
    .map(([file, errors]) => ({ file, errors }))
    .sort((a, b) => b.errors.length - a.errors.length || a.file.localeCompare(b.file));
  return { errorCount, groups };
}

/** Renders at most `max` errors, grouped by file, as indented lines. */
export function renderCargoErrors(s: CargoSummary, max: number): string[] {
  const out = [`${s.errorCount} compiler error${s.errorCount === 1 ? '' : 's'}`];
  let shown = 0;
  for (const g of s.groups) {
    if (shown >= max) break;
    out.push(`${g.file} (${g.errors.length})`);
    for (const e of g.errors) {
      if (shown >= max) break;
      out.push(`  ${e.line ?? '?'}: ${e.code ? `[${e.code}] ` : ''}${e.message}`);
      shown++;
    }
  }
  if (s.errorCount > shown) out.push(`... and ${s.errorCount - shown} more (raise --max-errors)`);
  return out;
}

// ─── Mirrored workarounds ────────────────────────────────────────────────────────────

export function sha256(text: string): string {
  return createHash('sha256').update(text).digest('hex');
}

/** The text a manifest entry hashes: the whole file, or the 1-based inclusive line region. */
export function mirroredText(content: string, lines?: [number, number]): string {
  if (!lines) return content;
  return content.split('\n').slice(lines[0] - 1, lines[1]).join('\n');
}

export function parseManifest(json: string): MirrorEntry[] {
  let data: unknown;
  try {
    data = JSON.parse(json);
  } catch (e) {
    throw new Error(`${MIRRORS_FILE} is not valid JSON: ${(e as Error).message}`);
  }
  if (!Array.isArray(data)) throw new Error(`${MIRRORS_FILE} must be a JSON array`);
  return data as MirrorEntry[];
}

function entryProblem(e: any): string | null {
  if (!e || typeof e !== 'object') return 'entry is not an object';
  for (const k of ['workaround', 'mirrors', 'sha256']) {
    if (typeof e[k] !== 'string' || !e[k]) return `missing or empty "${k}"`;
  }
  if (!/^[0-9a-f]{64}$/.test(e.sha256)) return '"sha256" is not a 64-hex digest';
  if (e.lines !== undefined) {
    const l = e.lines;
    if (!Array.isArray(l) || l.length !== 2 || !(l[0] >= 1) || !(l[1] >= l[0])) {
      return '"lines" must be [first, last], 1-based';
    }
  }
  return null;
}

export interface MirrorDeps {
  /** Content of a file in THIS repo, or null when absent. */
  readLocal: (path: string) => string | null;
  /** Content of a core file at the target revision, or null when absent. */
  readCore: (path: string) => string | null;
}

export function checkMirrors(entries: MirrorEntry[], deps: MirrorDeps): MirrorFinding[] {
  const findings: MirrorFinding[] = [];
  for (const [i, e] of entries.entries()) {
    const name = typeof e?.workaround === 'string' && e.workaround ? e.workaround : `entry #${i + 1}`;
    const bad = entryProblem(e);
    if (bad) {
      findings.push({ entry: name, status: 'invalid', detail: bad });
      continue;
    }
    // Where the copy lives: "<path>" or "<path>:<anchor>" (a line number or a text).
    const colon = e.workaround.indexOf(':');
    const path = colon === -1 ? e.workaround : e.workaround.slice(0, colon);
    const anchor = colon === -1 ? '' : e.workaround.slice(colon + 1);
    const local = deps.readLocal(path);
    if (local === null) {
      findings.push({ entry: name, status: 'orphaned', detail: `workaround file '${path}' no longer exists here` });
      continue;
    }
    if (anchor) {
      const gone = /^\d+$/.test(anchor)
        ? Number(anchor) > local.split('\n').length
        : !local.includes(anchor);
      if (gone) {
        findings.push({ entry: name, status: 'orphaned', detail: `anchor '${anchor}' not found in '${path}'` });
        continue;
      }
    }
    const core = deps.readCore(e.mirrors);
    if (core === null) {
      findings.push({
        entry: name,
        status: 'missing',
        detail: `core file '${e.mirrors}' does not exist at the target revision (moved or deleted?)`,
      });
      continue;
    }
    const now = sha256(mirroredText(core, e.lines));
    if (now !== e.sha256) {
      findings.push({
        entry: name,
        status: 'stale',
        detail:
          `core's '${e.mirrors}'${e.lines ? ` lines ${e.lines[0]}-${e.lines[1]}` : ''} changed ` +
          `(recorded ${e.sha256.slice(0, 12)}, now ${now.slice(0, 12)}); review the copy, then refresh the hash` +
          (e.note ? `. Note: ${e.note}` : ''),
      });
      continue;
    }
    findings.push({ entry: name, status: 'ok', detail: `'${e.mirrors}' unchanged` });
  }
  return findings;
}

export function mirrorsResult(findings: MirrorFinding[]): CheckResult {
  const bad = findings.filter((f) => f.status !== 'ok');
  return {
    name: 'mirrored workarounds',
    ok: bad.length === 0,
    lines:
      bad.length === 0
        ? [`${findings.length} mirrored workaround${findings.length === 1 ? '' : 's'} checked, none stale${findings.length === 0 ? ' (the manifest is empty: no workaround is being checked yet)' : ''}`]
        : bad.map((f) => `${f.status.toUpperCase()}: ${f.entry}: ${f.detail}`),
  };
}

// ─── Report ──────────────────────────────────────────────────────────────────────────

const short = (rev: string) => rev.slice(0, 12);

export function reportOk(r: ReportInput): boolean {
  return r.results.every((c) => c.ok);
}

export function formatReport(r: ReportInput, format: 'text' | 'markdown'): string {
  const md = format === 'markdown';
  const failed = r.results.filter((c) => !c.ok);
  const moved = r.oldRev === r.newRev ? `core pin unchanged at ${short(r.newRev)}` : `${short(r.oldRev)} -> ${short(r.newRev)}`;
  if (failed.length === 0) {
    const names = r.results.map((c) => c.name).join(', ');
    const line = `canary OK: sync builds against core ${r.coreRef} (${moved}); checks passed: ${names}`;
    return md ? `### Canary OK\n\n${line}\n` : line;
  }
  const out: string[] = [];
  const h = (t: string) => (md ? `### ${t}` : `== ${t} ==`);
  const code = (ls: string[]) => (md ? ['```', ...ls, '```'] : ls.map((l) => `  ${l}`));
  out.push(md ? '## Canary FAILED' : 'canary FAILED');
  out.push('');
  out.push(h('What moved'));
  out.push(`core ${r.coreRef}: ${moved}`);
  if (r.commits && r.commits.length) {
    const total = r.commitTotal ?? r.commits.length;
    out.push(...code([...r.commits, ...(total > r.commits.length ? [`... ${total - r.commits.length} more commits`] : [])]));
  } else if (r.oldRev !== r.newRev) {
    out.push('(core commit range not available)');
  }
  out.push('');
  out.push(h('What broke'));
  for (const c of failed) {
    out.push(md ? `**${c.name}**` : `-- ${c.name}`);
    out.push(...code(c.lines));
  }
  const passed = r.results.filter((c) => c.ok).map((c) => c.name);
  if (passed.length) out.push('', `passed: ${passed.join(', ')}`);
  return out.join('\n') + '\n';
}

// ─── Checks and orchestration ────────────────────────────────────────────────────────

export interface Ctx {
  root: string;
  opts: Options;
  newRev: string;
  /** Reads a file of core at `newRev` (null when absent). */
  readCore: (path: string) => string | null;
  /**
   * A checkout of core at `newRev` in <root>/.core, made on first use (the commands the app
   * checks run need a working tree, not just file reads) and shared by every check.
   * Resolves to its path.
   */
  coreCheckout: () => Promise<string>;
}

export interface Check {
  name: string;
  run: (ctx: Ctx) => Promise<CheckResult>;
}

/** Everything the orchestrator needs from the outside world, so tests can fake it. */
export interface Deps {
  resolveRef: (ref: string) => Promise<string | null>;
  /** Moves the five pins (and Cargo.lock) to `rev`, without committing. */
  bump: (root: string, rev: string) => Promise<void>;
  /** Makes core's `oldRev..newRev` history and files readable; returns the readers. */
  openCore: (opts: Options, oldRev: string, newRev: string) => Promise<CoreReader>;
  /** Puts <root>/.core at `rev` (cloning it if needed) and installs its dependencies. */
  ensureCore: (root: string, rev: string, opts: Options) => Promise<string>;
  checks: Check[];
  restore: (root: string) => Promise<void>;
}

export interface CoreReader {
  readFile: (path: string) => string | null;
  log: (oldRev: string, newRev: string, max: number) => { commits: string[]; total: number } | null;
}

export async function runCanary(
  root: string,
  opts: Options,
  deps: Deps,
  log: (s: string) => void = console.log,
): Promise<{ exitCode: number; report: ReportInput }> {
  const read = (p: string) => ({ path: p, text: readFileSync(join(root, p), 'utf8') });
  const oldRev = currentPin(extractPins(MANIFEST_FILES.map(read)));

  const newRev = await deps.resolveRef(opts.coreRef);
  if (!newRev) throw new Error(`could not resolve core ref '${opts.coreRef}' on ${CORE_GIT}`);
  log(`canary: core ${opts.coreRef} = ${newRev} (current pin ${oldRev})`);

  const results: CheckResult[] = [];
  let commits: ReportInput['commits'] = null;
  let commitTotal: number | undefined;
  try {
    if (newRev !== oldRev) await deps.bump(root, newRev);
    // The bump must have moved ALL eight pins, or the workspace would build two cores.
    const after = currentPin(extractPins(MANIFEST_FILES.map(read)));
    if (after !== newRev) throw new Error(`pins are at ${after} after the bump, expected ${newRev}`);

    const core = await deps.openCore(opts, oldRev, newRev);
    const l = oldRev === newRev ? null : core.log(oldRev, newRev, 30);
    if (l) {
      commits = l.commits;
      commitTotal = l.total;
    }
    let checkout: Promise<string> | undefined;
    const ctx: Ctx = {
      root,
      opts,
      newRev,
      readCore: core.readFile,
      coreCheckout: () => (checkout ??= deps.ensureCore(root, newRev, opts)),
    };
    for (const c of deps.checks) {
      try {
        results.push(await c.run(ctx));
      } catch (e) {
        results.push({ name: c.name, ok: false, lines: [`check could not run: ${(e as Error).message}`] });
      }
    }
  } catch (e) {
    results.push({ name: 'move the core pin', ok: false, lines: [(e as Error).message] });
  } finally {
    if (opts.restore) await deps.restore(root);
  }

  const report: ReportInput = { coreRef: opts.coreRef, oldRev, newRev, commits, commitTotal, results };
  return { exitCode: reportOk(report) ? 0 : 1, report };
}

// ─── Real implementations (not unit-tested; exercised by the nightly run) ────────────

/** Variables that carry the credential for private core; only git and `cargo fetch` may see them. */
export const CREDENTIAL_ENV = /^(CORE_REPO_PAT|GIT_CONFIG_(COUNT|KEY_\d+|VALUE_\d+))$/;

export function scrubCredentials(env: Record<string, string | undefined>): Record<string, string | undefined> {
  return Object.fromEntries(Object.entries(env).filter(([k]) => !CREDENTIAL_ENV.test(k)));
}

/** The process launcher behind `sh`; a test swaps it to see the environment a child would get. */
export const runtime = { spawn: Bun.spawn as typeof Bun.spawn };

/**
 * Runs a command. `scrub` drops the core credential from its environment: the JavaScript
 * tooling (bun install, vite, vitest, svelte-check) runs third-party code from core's whole
 * dependency tree and has no use for it, and so do cargo's build scripts, proc macros and
 * test binaries once the dependencies are fetched.
 */
async function sh(cmd: string[], cwd: string, env?: Record<string, string>, scrub = false) {
  const base = scrub ? scrubCredentials(process.env) : process.env;
  const p = runtime.spawn(cmd, { cwd, stdout: 'pipe', stderr: 'pipe', env: { ...base, ...env } });
  const [stdout, stderr, code] = await Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text(), p.exited]);
  return { stdout, stderr, code };
}

/**
 * Runs cargo so that only the fetch sees the credential. `cargo fetch` (git dependencies need
 * the token) runs with it; the build itself runs offline and scrubbed, because cargo hands its
 * environment to every dependency's build script and every test binary.
 */
async function cargo(args: string[], cwd: string, env?: Record<string, string>) {
  const fetched = await sh(['cargo', 'fetch'], cwd);
  if (fetched.code !== 0) return fetched;
  const [sub, ...rest] = args;
  return sh(['cargo', sub, '--offline', ...rest], cwd, env, true);
}

function gitShow(dir: string, rev: string, path: string): string | null {
  const p = Bun.spawnSync(['git', '-C', dir, 'show', `${rev}:${path}`], { stdout: 'pipe', stderr: 'pipe' });
  return p.exitCode === 0 ? p.stdout.toString() : null;
}

export async function resolveRef(ref: string): Promise<string | null> {
  if (/^[0-9a-f]{40}$/.test(ref)) return ref;
  const r = await sh(['git', 'ls-remote', CORE_GIT, ref, `${ref}^{}`], process.cwd());
  if (r.code !== 0) throw new Error(`git ls-remote failed: ${r.stderr.trim()}`);
  return parseLsRemote(r.stdout, ref);
}

async function bump(root: string, rev: string): Promise<void> {
  const r = await sh(['bun', 'run', join(root, 'scripts/bump-core-rev.ts'), rev, '--pins-only'], root);
  if (r.code !== 0) throw new Error(`bump-core-rev failed (exit ${r.code}):\n${(r.stdout + r.stderr).trim().split('\n').slice(-15).join('\n')}`);
}

async function openCore(opts: Options, oldRev: string, newRev: string): Promise<CoreReader> {
  let dir = opts.coreDir;
  if (!dir) {
    // A blobless clone keeps this cheap: history for the range, blobs only for the
    // few mirrored files that are read.
    dir = mkdtempSync(join(tmpdir(), 'canary-core-'));
    const init = await sh(['git', 'init', '-q', dir], process.cwd());
    if (init.code !== 0) throw new Error(`git init failed: ${init.stderr}`);
    for (const rev of [newRev, oldRev]) {
      const f = await sh(['git', '-C', dir, 'fetch', '-q', '--filter=blob:none', CORE_GIT, rev], process.cwd());
      if (f.code !== 0 && rev === newRev) throw new Error(`could not fetch core ${newRev}: ${f.stderr.trim()}`);
    }
  }
  const d = dir;
  return {
    readFile: (path) => gitShow(d, newRev, path),
    log: (o, n, max) => {
      const range = `${o}..${n}`;
      const l = Bun.spawnSync(['git', '-C', d, 'log', '--oneline', '--no-decorate', `-${max}`, range], { stdout: 'pipe', stderr: 'pipe' });
      const c = Bun.spawnSync(['git', '-C', d, 'rev-list', '--count', range], { stdout: 'pipe', stderr: 'pipe' });
      if (l.exitCode !== 0) return null; // old pin not an ancestor, or not fetched
      const commits = l.stdout.toString().split('\n').filter(Boolean);
      return { commits, total: c.exitCode === 0 ? Number(c.stdout.toString().trim()) || commits.length : commits.length };
    },
  };
}

async function restore(root: string): Promise<void> {
  await sh(['git', 'checkout', '--', ...MANIFEST_FILES, 'Cargo.lock'], root);
  // The app checks moved .core to the new rev; put it back on the restored pin so the next
  // local build (which refuses a checkout that is not at the pin) still works.
  if (existsSync(join(root, '.core/.git'))) {
    const pin = currentPin(extractPins(MANIFEST_FILES.map((p) => ({ path: p, text: readFileSync(join(root, p), 'utf8') }))));
    await sh(['git', '-C', join(root, '.core'), '-c', 'core.hooksPath=/dev/null', 'checkout', '-q', '--detach', pin], root);
  }
}

export const cargoCheck: Check = {
  name: 'cargo check --workspace --all-targets',
  run: async (ctx) => {
    const r = await cargo(['check', '--workspace', '--all-targets', '--message-format=json'], ctx.root);
    if (r.code === 0) return { name: cargoCheck.name, ok: true, lines: ['compiles'] };
    const summary = groupCargoErrors(r.stdout);
    if (summary.errorCount > 0) {
      return { name: cargoCheck.name, ok: false, lines: renderCargoErrors(summary, ctx.opts.maxErrors) };
    }
    // No compiler diagnostics: dependency resolution, a build script, or the toolchain.
    const tail = r.stderr.trim().split('\n').slice(-25);
    return { name: cargoCheck.name, ok: false, lines: [`cargo exited ${r.code} with no compiler errors (resolution or build script?)`, ...tail] };
  },
};

export const mirrorsCheck: Check = {
  name: 'mirrored workarounds',
  run: async (ctx) => {
    const file = join(ctx.root, MIRRORS_FILE);
    const entries = existsSync(file) ? parseManifest(readFileSync(file, 'utf8')) : [];
    const findings = checkMirrors(entries, {
      readLocal: (p) => (existsSync(join(ctx.root, p)) ? readFileSync(join(ctx.root, p), 'utf8') : null),
      readCore: ctx.readCore,
    });
    return mirrorsResult(findings);
  },
};

// ─── The app checks ──────────────────────────────────────────────────────────────────

export const lastLines = (text: string, n: number): string[] => text.trim().split('\n').slice(-n);

/**
 * The first panic message of each failed test, from the `---- name stdout ----` blocks cargo
 * prints under `failures:`. Both panic formats: the message on the lines after
 * `panicked at file:line:col:` (Rust 1.73+), or inline as `panicked at 'msg', file:line`.
 * Long messages are cut so one assertion cannot flood the summary.
 */
export function panicMessages(output: string, maxChars = 400): Map<string, string> {
  const out = new Map<string, string>();
  const blocks = output.split(/^---- (\S+) stdout ----$/m);
  for (let i = 1; i + 1 < blocks.length; i += 2) {
    const body = blocks[i + 1];
    const m = /panicked at ([^\n]*?):?\n([\s\S]*?)(?:\nnote: run with|\n\n|\n---- |\nfailures:|$)/.exec(body);
    let msg = m ? m[2].trim() : '';
    if (!msg) {
      const inline = /panicked at '([\s\S]*?)', [^\n]+/.exec(body);
      msg = inline ? inline[1].trim() : '';
    }
    if (msg && !out.has(blocks[i])) out.set(blocks[i], msg.length > maxChars ? `${msg.slice(0, maxChars)}...` : msg);
  }
  return out;
}

/** Failed tests, and compiler errors, out of `cargo test` output (stdout and stderr together). */
export function summarizeCargoTest(output: string, max: number): string[] {
  const out: string[] = [];
  const failed = [...output.matchAll(/^test (\S+) \.\.\. FAILED$/gm)].map((m) => m[1]);
  const why = panicMessages(output);
  if (failed.length) {
    out.push(`${failed.length} failed test${failed.length === 1 ? '' : 's'}`);
    for (const f of failed.slice(0, max)) {
      out.push(`  ${f}`);
      const msg = why.get(f);
      if (msg) out.push(...msg.split('\n').map((l) => `    ${l}`));
    }
  }
  const compile = [...output.matchAll(/^error(\[E\d+\])?: .+$/gm)].map((m) => m[0]).filter((l) => !/^error: (could not compile|test failed|aborting)/.test(l));
  if (compile.length) out.push(`${compile.length} compiler error${compile.length === 1 ? '' : 's'}`, ...compile.slice(0, max).map((c) => `  ${c}`));
  if (out.length === 0) out.push('cargo test failed with no failed test or compiler error (resolution or build script?)', ...lastLines(output, 20));
  return out;
}

/** The ERROR lines of `svelte-check --output machine` (the default), one per diagnostic. */
export function summarizeSvelteCheck(output: string, max: number): string[] {
  const errors = [...output.matchAll(/^\d+ ERROR "([^"]+)" (\d+:\d+) "(.*)"$/gm)].map((m) => `${m[1]} ${m[2]}: ${m[3]}`);
  if (errors.length === 0) return ['svelte-check failed with no ERROR lines', ...lastLines(output, 20)];
  return [`${errors.length} type error${errors.length === 1 ? '' : 's'}`, ...errors.slice(0, max), ...(errors.length > max ? [`... and ${errors.length - max} more (raise --max-errors)`] : [])];
}

async function ensureCoreCheckout(root: string, rev: string, opts: Options): Promise<string> {
  const dir = join(root, '.core');
  const git = async (...args: string[]) => {
    // Core's own hooks (its husky post-checkout) have no business running here.
    const r = await sh(['git', '-C', dir, '-c', 'core.hooksPath=/dev/null', ...args], root);
    if (r.code !== 0) throw new Error(`git ${args.join(' ')} failed in .core: ${r.stderr.trim().split('\n').slice(-5).join(' | ')}`);
  };
  if (!existsSync(join(dir, '.git'))) {
    // Clone from the local clone when one is given, else from core (blobless: history, and
    // the blobs of the one tree that is checked out).
    const source = opts.coreDir ?? CORE_GIT;
    const c = await sh(['git', 'clone', '-q', '--no-checkout', ...(opts.coreDir ? [] : ['--filter=blob:none']), source, dir], root);
    if (c.code !== 0) throw new Error(`could not clone core into .core: ${c.stderr.trim().split('\n').slice(-5).join(' | ')}`);
  }
  const have = await sh(['git', '-C', dir, 'cat-file', '-e', `${rev}^{commit}`], root);
  if (have.code !== 0) await git('fetch', '-q', opts.coreDir ?? CORE_GIT, rev);
  await git('checkout', '-q', '--detach', rev);
  // --ignore-scripts: core's `prepare` installs its own Rust tooling into the checkout and wires
  // its git hooks, neither of which the Sync checks use.
  const install = await sh(['bun', 'install', '--frozen-lockfile', '--ignore-scripts'], dir, undefined, true);
  if (install.code !== 0) throw new Error(`bun install in .core failed:\n${lastLines(install.stdout + install.stderr, 15).join('\n')}`);
  return dir;
}

/** A scratch home so a test that touches NODESPACE_HOME never reaches a real one. */
function isolatedTestEnv(): Record<string, string> {
  const home = mkdtempSync(join(tmpdir(), 'canary-home-'));
  return { NODESPACE_HOME: home, NODESPACED_MODEL_PATH: join(home, 'no-model.gguf') };
}

const outcome = (name: string, ok: boolean, lines: string[]): CheckResult => ({ name, ok, lines });

/** Aligns the Tauri family and tonic in Cargo.lock to core's, as `bump:core-rev` does. */
export const lockAlignmentCheck: Check = {
  name: 'core lock alignment',
  run: async (ctx) => {
    const core = await ctx.coreCheckout();
    const r = await sh(['bun', 'scripts/check-core-lock-alignment.ts', core, '--fix'], ctx.root);
    const ok = r.code === 0;
    return outcome(lockAlignmentCheck.name, ok, ok ? lastLines(r.stdout, 1) : lastLines(r.stderr || r.stdout, 25));
  },
};

export const tauriConfigCheck: Check = {
  name: 'tauri config',
  run: async (ctx) => {
    await ctx.coreCheckout();
    const r = await sh(['bun', 'scripts/gen-sync-tauri-conf.ts', '--check'], ctx.root, undefined, true);
    return outcome(tauriConfigCheck.name, r.code === 0, lastLines(r.code === 0 ? r.stdout : r.stderr || r.stdout, 30));
  },
};

export const appTestsCheck: Check = {
  name: 'app crate tests',
  run: async (ctx) => {
    const r = await cargo(['test', '-p', 'tauri-plugin-nodespace-sync', '-p', 'nodespace-sync-app'], ctx.root, isolatedTestEnv());
    return outcome(appTestsCheck.name, r.code === 0, r.code === 0 ? ['passed'] : summarizeCargoTest(r.stdout + r.stderr, ctx.opts.maxErrors));
  },
};

async function desktopApp(ctx: Ctx): Promise<string> {
  return join(await ctx.coreCheckout(), 'packages/desktop-app');
}

const extensionsEnv = (ctx: Ctx) => ({ NODESPACE_EXTENSIONS: join(ctx.root, 'app/frontend/index.ts') });

export const frontendBuildCheck: Check = {
  name: 'frontend build',
  run: async (ctx) => {
    const r = await sh(['bun', 'run', 'build'], await desktopApp(ctx), extensionsEnv(ctx), true);
    return outcome(frontendBuildCheck.name, r.code === 0, r.code === 0 ? ['built'] : lastLines(r.stdout + r.stderr, 30));
  },
};

export const svelteCheck: Check = {
  name: 'svelte-check',
  run: async (ctx) => {
    await desktopApp(ctx);
    const r = await sh(['bun', 'scripts/svelte-check-sync-frontend.ts'], ctx.root, undefined, true);
    return outcome(svelteCheck.name, r.code === 0, r.code === 0 ? ['no type errors'] : summarizeSvelteCheck(r.stdout + r.stderr, ctx.opts.maxErrors));
  },
};

export const syncFrontendTestsCheck: Check = {
  name: 'sync frontend tests',
  run: async (ctx) => {
    // Core's vitest picks the Sync test files up through NODESPACE_EXTENSIONS; the filter is
    // the Sync directory's absolute path, so only those run.
    const r = await sh(['bunx', 'vitest', 'run', join(ctx.root, 'app/frontend')], await desktopApp(ctx), extensionsEnv(ctx), true);
    const out = r.stdout + r.stderr;
    return outcome(syncFrontendTestsCheck.name, r.code === 0, r.code === 0 ? lastLines(out.match(/^\s*Tests\s.*$/m)?.[0] ?? 'passed', 1) : lastLines(out, 30));
  },
};

export const importBoundaryCheck: Check = {
  name: 'frontend import boundary',
  run: async (ctx) => {
    const bad = importViolations(join(ctx.root, 'app/frontend'));
    return outcome(importBoundaryCheck.name, bad.length === 0, bad.length === 0 ? ['only the extension API, @tauri-apps/api and svelte'] : bad);
  },
};

/** Runs before every compile: it edits Cargo.lock. */
export const APP_PREPARE: Check[] = [lockAlignmentCheck];

/** The app checks, after the workspace compiles. See the header. */
export const APP_CHECKS: Check[] = [tauriConfigCheck, appTestsCheck, frontendBuildCheck, svelteCheck, syncFrontendTestsCheck, importBoundaryCheck];

export const CHECKS: Check[] = [...APP_PREPARE, cargoCheck, ...APP_CHECKS, mirrorsCheck];

// ─── Entry point ─────────────────────────────────────────────────────────────────────

if (import.meta.main) {
  const root = dirname(import.meta.dir);
  let opts: Options | 'help';
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (e) {
    console.error(`error: ${(e as Error).message}\n\n${HELP}`);
    process.exit(2);
  }
  if (opts === 'help') {
    console.log(HELP);
    process.exit(0);
  }

  if (opts.hash) {
    // Helper for recording a mirrors.json entry: hash a core file at the target rev.
    const rev = await resolveRef(opts.coreRef);
    if (!rev) {
      console.error(`error: could not resolve core ref '${opts.coreRef}'`);
      process.exit(1);
    }
    const core = await openCore(opts, rev, rev);
    const text = core.readFile(opts.hash);
    if (text === null) {
      console.error(`error: '${opts.hash}' does not exist in core at ${rev}`);
      process.exit(1);
    }
    console.log(sha256(mirroredText(text, opts.lines)));
    process.exit(0);
  }

  try {
    const { exitCode, report } = await runCanary(root, opts, {
      resolveRef,
      bump,
      openCore,
      ensureCore: ensureCoreCheckout,
      checks: CHECKS,
      restore,
    });
    console.log(formatReport(report, 'text'));
    const summary = process.env.GITHUB_STEP_SUMMARY;
    if (summary) appendFileSync(summary, formatReport(report, 'markdown'));
    process.exit(exitCode);
  } catch (e) {
    const msg = `canary could not run: ${(e as Error).message}`;
    console.error(msg);
    const summary = process.env.GITHUB_STEP_SUMMARY;
    if (summary) appendFileSync(summary, `## Canary could not run\n\n\`\`\`\n${(e as Error).message}\n\`\`\`\n`);
    process.exit(1);
  }
}
