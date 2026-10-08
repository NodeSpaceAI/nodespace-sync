#!/usr/bin/env bun
/**
 * Generates the Sync app's Tauri configuration from core's: app/tauri.conf.json is core's
 * `tauri.conf.json` at the PINNED core checkout plus app/tauri.overlay.json, and
 * app/Info.sync.plist is the bundle's property list (ADR-082 section 1, ADR-084 section 5).
 * Both generated files are committed; the canary regenerates them against the next core and
 * diffs (`--check`), so a core config change reaches Sync as a failing diff, never silently.
 *
 *   bun scripts/gen-sync-tauri-conf.ts [<core-checkout>]           write the two files
 *   bun scripts/gen-sync-tauri-conf.ts [<core-checkout>] --check   fail if they are not current
 *
 * The checkout defaults to <repo>/.core. The script REFUSES a checkout whose HEAD is not the
 * revision every core pin in this repo names: a config generated from any other revision
 * would describe a bundle core's pinned code does not build.
 *
 * What it does to core's config
 *   - merges app/tauri.overlay.json: objects merge recursively, scalars are replaced, an
 *     array is refused unless it is `bundle.externalBin` or `bundle.resources` (appended to,
 *     never restated), and anything under `app.security` is refused;
 *   - `version` is the Sync release version, from app/Cargo.toml (the one place it is set);
 *   - `build.frontendDist` points at the frontend built in the checkout, `build.beforeBuildCommand`
 *     is cleared (the build script builds the frontend), and the icon paths point into the
 *     checkout, so the generated file is the same on every machine;
 *   - core's `identifier`, `productName`, windows, CSP, `resources` and `externalBin` are kept
 *     as they are. In particular core's `binaries/nodespaced` sidecar entry stays: the Sync
 *     daemon has the same name and is supplied at that path (scripts/build-sync-app.sh).
 *   - app/Info.sync.plist declares NodeSpaceProduct (the product value the daemon reports with
 *     `--edition`) and NodeSpaceCoreVersion (the version in core's config at the pin).
 */
import { existsSync, readFileSync, writeFileSync } from 'fs';
import { dirname, join, resolve } from 'path';

export const REPO = dirname(import.meta.dir);
export const CONF_PATH = 'app/tauri.conf.json';
export const PLIST_PATH = 'app/Info.sync.plist';
/** Manifests that name core by git revision. */
export const PIN_MANIFESTS = ['Cargo.toml', 'nodespaced-sync/Cargo.toml', 'app/Cargo.toml'];
export const CORE_CONF = 'packages/desktop-app/src-tauri/tauri.conf.json';
export const FRONTEND_DIST = '../.core/packages/desktop-app/build';
export const CORE_APP_DIR = '.core/packages/desktop-app/src-tauri';

type Json = Record<string, any>;

const APPENDABLE = new Set(['bundle.externalBin', 'bundle.resources']);

/** The one revision every core pin names, or throws describing the disagreement. */
export function pinnedRev(manifests: { path: string; text: string }[]): string {
  const revs = new Set<string>();
  for (const m of manifests) {
    for (const hit of m.text.matchAll(/nodespace-core\.git", rev = "([0-9a-f]{40})"/g)) revs.add(hit[1]);
  }
  if (revs.size === 0) throw new Error('no core pin found in the manifests');
  if (revs.size !== 1) throw new Error(`core pins disagree: ${[...revs].join(', ')}`);
  return [...revs][0];
}

/** Refuses a checkout that is not at the pin. */
export function assertAtPin(head: string, pin: string): void {
  if (head !== pin) throw new Error(`core checkout HEAD ${head} is not the pinned rev ${pin}`);
}

export function packageVersion(cargoToml: string): string {
  const pkg = cargoToml.split(/^\[/m).find((s) => s.startsWith('package]'));
  const v = pkg?.match(/^version\s*=\s*"([^"]+)"/m)?.[1];
  if (!v) throw new Error('app/Cargo.toml has no [package] version');
  return v;
}

function merge(into: Json, from: Json, path: string): void {
  for (const [k, v] of Object.entries(from)) {
    const here = path ? `${path}.${k}` : k;
    if (Array.isArray(v)) {
      if (!APPENDABLE.has(here)) throw new Error(`overlay array ${here} is not appendable`);
      const current: unknown[] = into[k] ?? [];
      into[k] = [...current, ...v.filter((x) => !current.includes(x))];
    } else if (v && typeof v === 'object') {
      into[k] ??= {};
      merge(into[k], v, here);
    } else {
      into[k] = v;
    }
  }
}

export interface GenerateInput {
  coreConf: Json;
  overlay: Json;
  syncVersion: string;
}

export function generateConf({ coreConf, overlay, syncVersion }: GenerateInput): Json {
  if (overlay.app?.security !== undefined) throw new Error('the overlay may not touch app.security');
  const conf: Json = JSON.parse(JSON.stringify(coreConf));
  merge(conf, overlay, '');
  conf.version = syncVersion;
  conf.build.beforeBuildCommand = '';
  conf.build.frontendDist = FRONTEND_DIST;
  conf.bundle.icon = (coreConf.bundle.icon as string[]).map((i) => `../${CORE_APP_DIR}/${i}`);
  return conf;
}

export function renderConf(conf: Json): string {
  return JSON.stringify(conf, null, 2) + '\n';
}

export function renderPlist(product: string, coreVersion: string): string {
  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>NodeSpaceProduct</key>
	<string>${product}</string>
	<key>NodeSpaceCoreVersion</key>
	<string>${coreVersion}</string>
</dict>
</plist>
`;
}

/** The product value the Sync daemon reports with `--edition`, read from where it is defined. */
export function daemonProduct(mainRs: string): string {
  const m = mainRs.match(/const PRODUCT: &str = "([^"]+)";/);
  if (!m) throw new Error('could not find the PRODUCT constant in nodespaced-sync/src/main.rs');
  return m[1];
}

/** Both generated files for `core`, a checkout already known to be at the pin. */
export function generateFiles(repo: string, core: string): { conf: string; plist: string } {
  const read = (base: string, p: string) => readFileSync(join(base, p), 'utf8');
  const coreConf: Json = JSON.parse(read(core, CORE_CONF));
  const overlay: Json = JSON.parse(read(repo, 'app/tauri.overlay.json'));
  const conf = generateConf({ coreConf, overlay, syncVersion: packageVersion(read(repo, 'app/Cargo.toml')) });
  const plist = renderPlist(daemonProduct(read(repo, 'nodespaced-sync/src/main.rs')), String(coreConf.version));
  return { conf: renderConf(conf), plist };
}

export function gitHead(core: string): string {
  const p = Bun.spawnSync(['git', '-C', core, 'rev-parse', 'HEAD'], { stdout: 'pipe', stderr: 'pipe' });
  if (p.exitCode !== 0) throw new Error(`not a git checkout: ${core}: ${p.stderr.toString().trim()}`);
  return p.stdout.toString().trim();
}

/** Throws unless `core` is at the pin; returns the pin. */
export function verifyCheckout(repo: string, core: string): string {
  const pin = pinnedRev(PIN_MANIFESTS.map((path) => ({ path, text: readFileSync(join(repo, path), 'utf8') })));
  assertAtPin(gitHead(core), pin);
  return pin;
}

/** What differs between the committed files and `generated`, as short messages. */
export function stale(repo: string, generated: { conf: string; plist: string }): string[] {
  const out: string[] = [];
  for (const [path, text] of [[CONF_PATH, generated.conf], [PLIST_PATH, generated.plist]] as const) {
    const have = existsSync(join(repo, path)) ? readFileSync(join(repo, path), 'utf8') : null;
    if (have === text) continue;
    if (have === null) {
      out.push(`${path} does not exist`);
      continue;
    }
    const a = have.split('\n');
    const b = text.split('\n');
    const n = Math.max(a.length, b.length);
    const lines: string[] = [];
    for (let i = 0; i < n && lines.length < 12; i++) {
      if (a[i] !== b[i]) lines.push(`  line ${i + 1}: committed ${JSON.stringify(a[i] ?? null)} / generated ${JSON.stringify(b[i] ?? null)}`);
    }
    out.push(`${path} is not what core's config at the pin generates:`, ...lines);
  }
  return out;
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  const check = args.includes('--check');
  const dir = args.find((a) => !a.startsWith('--'));
  const core = resolve(dir ?? join(REPO, '.core'));
  try {
    const pin = verifyCheckout(REPO, core);
    const generated = generateFiles(REPO, core);
    if (check) {
      const problems = stale(REPO, generated);
      if (problems.length) {
        console.error(problems.join('\n'));
        console.error('run: bun scripts/gen-sync-tauri-conf.ts   (then review and commit the result)');
        process.exit(1);
      }
      console.log(`${CONF_PATH} and ${PLIST_PATH} are current for core ${pin.slice(0, 9)}`);
    } else {
      writeFileSync(join(REPO, CONF_PATH), generated.conf);
      writeFileSync(join(REPO, PLIST_PATH), generated.plist);
      console.log(`generated ${CONF_PATH} and ${PLIST_PATH} from core ${pin.slice(0, 9)}`);
    }
  } catch (e) {
    console.error(`error: ${(e as Error).message}`);
    process.exit(1);
  }
}
