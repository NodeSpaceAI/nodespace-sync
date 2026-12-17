// Shared fixtures for the installer script tests (pkg-*.test.ts). Not a test file.
//
// Nothing here runs the installer, launchctl or any installed binary, and nothing touches
// /Applications, ~/Library/LaunchAgents or the real ~/.nodespace: every script runs against a
// temporary tree, with tool shims in front of the system tools it would call.
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, truncateSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { dirname, join } from 'path';

export const REPO = dirname(import.meta.dir);
export const SCRIPTS = join(REPO, 'scripts');
export const RES = join(SCRIPTS, 'pkg-resources');
export const LIB = join(SCRIPTS, 'pkg-lib.sh');
export const onMac = process.platform === 'darwin';
/** The Sync release version, read as build-sync-pkg.sh reads it (app/Cargo.toml is the one place it is set). */
export const SYNC_VERSION = /^version *= *"([^"]+)"/m.exec(readFileSync(join(REPO, 'app', 'Cargo.toml'), 'utf8'))![1];

const cleanups: string[] = [];
export function tmp(prefix = 'pkgt-'): string {
  // Short path: nothing here uses sockets, but keep the habit.
  const d = mkdtempSync(join(tmpdir(), prefix));
  cleanups.push(d);
  return d;
}
export function cleanupAll(): void {
  for (const d of cleanups.splice(0)) rmSync(d, { recursive: true, force: true });
}

export interface Run { status: number; out: string; err: string }

/** Runs a bash script text with a scrubbed environment plus `env`. */
export function bash(script: string, env: Record<string, string> = {}, args: string[] = []): Run {
  const p = Bun.spawnSync(['/bin/bash', '-c', script, 'bash', ...args], {
    env: { PATH: '/usr/bin:/bin:/usr/sbin:/sbin', HOME: '/nonexistent-home', ...env },
  });
  return { status: p.exitCode ?? -1, out: p.stdout.toString(), err: p.stderr.toString() };
}

/** Runs a script file. */
export function runFile(file: string, env: Record<string, string> = {}, args: string[] = []): Run {
  const p = Bun.spawnSync(['/bin/bash', file, ...args], {
    env: { PATH: '/usr/bin:/bin:/usr/sbin:/sbin', HOME: '/nonexistent-home', ...env },
  });
  return { status: p.exitCode ?? -1, out: p.stdout.toString(), err: p.stderr.toString() };
}

/** Runs one function of pkg-lib.sh: `lib('ns_resolve_release_config', env)`. */
export function lib(call: string, env: Record<string, string> = {}): Run {
  return bash(`source "${LIB}"; ${call}`, env);
}

/** Writes executable shims (name -> shell script body) into a new directory and returns it. */
export function shims(bodies: Record<string, string>): string {
  const dir = tmp('shim-');
  for (const [name, body] of Object.entries(bodies)) {
    const f = join(dir, name);
    writeFileSync(f, `#!/bin/bash\n${body}\n`);
    chmodSync(f, 0o755);
  }
  return dir;
}

/** Writes a file whose first four bytes are the 64-bit Mach-O magic (not runnable). */
export function fakeMachO(path: string): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, Buffer.concat([Buffer.from([0xcf, 0xfa, 0xed, 0xfe]), Buffer.from('fake executable\n')]));
  chmodSync(path, 0o755);
}

export function plainFile(path: string, text = 'text\n', mode = 0o644): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, text);
  chmodSync(path, mode);
}

export interface AppOptions {
  product?: string | null;       // NodeSpaceProduct; null leaves the key out
  coreVersion?: string | null;   // NodeSpaceCoreVersion
  version?: string;              // CFBundleShortVersionString
  releaseTeam?: string | null;   // NodeSpaceReleaseTeam, the team the updater was built for (default ABCDE12345); null leaves the key out
  identifier?: string;
  model?: boolean | 'placeholder';    // ship the embedding model, a sparse file over the size floor (default true)
  skill?: boolean | 'installer-only'; // ship the skill installer sidecar and its resources (default true)
  updateHelper?: boolean;        // ship the update helper sidecar (default true)
}

/** Writes a bundle's Info.plist. */
export function writeInfoPlist(app: string, o: AppOptions = {}): void {
  const key = (k: string, v: string | null | undefined) => (v === null || v === undefined ? '' : `<key>${k}</key><string>${v}</string>`);
  mkdirSync(join(app, 'Contents'), { recursive: true });
  writeFileSync(
    join(app, 'Contents', 'Info.plist'),
    `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>${key('CFBundleIdentifier', o.identifier ?? 'com.nodespace.desktop')}${key('CFBundleShortVersionString', o.version ?? SYNC_VERSION)}${key('NodeSpaceProduct', o.product === undefined ? 'sync' : o.product)}${key('NodeSpaceCoreVersion', o.coreVersion === undefined ? '0.3.4' : o.coreVersion)}${key('NodeSpaceReleaseTeam', o.releaseTeam === undefined ? 'ABCDE12345' : o.releaseTeam)}</dict></plist>
`,
  );
}

/**
 * A small REAL arm64 Mach-O that answers `--edition` with `sync` (the installer build checks the
 * staged daemon that way) and otherwise exits 0. Needs the Xcode command line tools; returns
 * null without them, and the tests that need it skip.
 */
let edition: string | null | undefined;
export function editionBinary(): string | null {
  if (edition !== undefined) return edition;
  const dir = tmp('cc-');
  writeFileSync(
    join(dir, 'e.c'),
    '#include <string.h>\n#include <stdio.h>\nint main(int c,char**v){for(int i=1;i<c;i++)if(!strcmp(v[i],"--edition")){puts("sync");return 0;}return 0;}\n',
  );
  const p = Bun.spawnSync(['cc', '-arch', 'arm64', '-o', join(dir, 'ed'), join(dir, 'e.c')]);
  edition = p.exitCode === 0 && existsSync(join(dir, 'ed')) ? join(dir, 'ed') : null;
  return edition;
}

/** A Sync app bundle as the Tauri build lays it out (sidecars in Contents/MacOS). */
export function makeSyncApp(root: string, bin: string, o: AppOptions = {}): string {
  const app = join(root, 'NodeSpace.app');
  writeInfoPlist(app, o);
  const names = ['nodespace-sync-app', 'nodespaced', 'nodespace'];
  if (o.updateHelper !== false) names.push('nodespace-update-helper');
  for (const name of names) {
    const dest = join(app, 'Contents', 'MacOS', name);
    mkdirSync(dirname(dest), { recursive: true });
    writeFileSync(dest, readFileSync(bin));
    chmodSync(dest, 0o755);
  }
  mkdirSync(join(app, 'Contents', 'Resources'), { recursive: true });
  if (o.model !== false) {
    const model = join(app, 'Contents', 'Resources', 'resources', 'models', 'nomic-embed-text-v1.5.Q8_0.gguf');
    mkdirSync(dirname(model), { recursive: true });
    if (o.model === 'placeholder') writeFileSync(model, 'no embedding model staged\n');
    else writeSparse(model, 100_000_001);
  }
  if (o.skill !== false) {
    // The skill installer is an externalBin (Contents/MacOS); its resources are bundle resources.
    const installer = join(app, 'Contents', 'MacOS', 'nodespace-skill-installer');
    writeFileSync(installer, readFileSync(bin));
    chmodSync(installer, 0o755);
    if (o.skill !== 'installer-only') plainFile(join(app, 'Contents', 'Resources', 'resources', 'skill', 'SKILL.md'), '# skill\n');
  }
  return app;
}

export function read(p: string): string {
  return readFileSync(p, 'utf8');
}

/** A file of the given size without the bytes on disk. */
export function writeSparse(path: string, size: number): void {
  writeFileSync(path, '');
  truncateSync(path, size);
}
