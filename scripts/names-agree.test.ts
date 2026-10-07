import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';

/**
 * Three names must agree or the installer and the product check disagree:
 *   1. the product value (`sync`): what the daemon reports with `--edition` and what the
 *      installer compares against (the app's `NodeSpaceProduct` plist key carries the same
 *      value; the app project does not exist on main yet, so it is not covered here),
 *   2. the installer's own comparison (`EXPECTED_PRODUCT` in the postinstall script),
 *   3. the daemon's binary name: the `[[bin]]` name in the crate manifest, which must be the
 *      ONE daemon name core's default `binary_name` uses (no suffix), and which the plist,
 *      the postinstall script and the packaging script must all install/launch.
 * Each value is read from ONE place.
 */
const ROOT = join(import.meta.dir, '..');
const read = (p: string) => readFileSync(join(ROOT, p), 'utf8');

// Core's default `DaemonProfile.binary_name` (`DAEMON_BINARY_NAME` in core's app-lib
// daemon_profile.rs at the pinned revision). The Sync daemon supplies no override.
const CORE_DEFAULT_BINARY_NAME = 'nodespaced';

function capture(text: string, re: RegExp, what: string): string {
  const m = text.match(re);
  if (!m) throw new Error(`could not find ${what}`);
  return m[1];
}

const manifestBin = capture(read('nodespaced-sync/Cargo.toml'), /\[\[bin\]\][^\[]*?\nname\s*=\s*"([^"]+)"/, '[[bin]] name');
const product = capture(read('nodespaced-sync/src/main.rs'), /const PRODUCT: &str = "([^"]+)";/, 'PRODUCT constant');
const installerProduct = capture(read('scripts/pkg-resources/postinstall'), /^EXPECTED_PRODUCT="([^"]+)"/m, 'EXPECTED_PRODUCT');
const plistProgram = capture(
  read('scripts/pkg-resources/com.nodespace.daemon.plist'),
  /<key>ProgramArguments<\/key>\s*<array>\s*<string>([^<]+)<\/string>/,
  'plist ProgramArguments[0]',
);
const postinstallDaemon = capture(read('scripts/pkg-resources/postinstall'), /^SYNC_DAEMON="\$\{INSTALL_PREFIX\}\/([^"]+)"/m, 'SYNC_DAEMON');
const installPrefix = capture(read('scripts/pkg-resources/postinstall'), /^INSTALL_PREFIX="([^"]+)"/m, 'INSTALL_PREFIX');
const pkgDaemon = capture(read('scripts/build-sync-pkg.sh'), /^DAEMON_BIN_NAME="([^"]+)"/m, 'DAEMON_BIN_NAME');

describe('the three names agree', () => {
  test('the product value is `sync` and the installer compares against the same value', () => {
    expect(product).toBe('sync');
    expect(installerProduct).toBe(product);
  });

  test('the built binary is the one daemon name core defaults to', () => {
    expect(manifestBin).toBe(CORE_DEFAULT_BINARY_NAME);
  });

  test('the plist, postinstall and packaging script all use the manifest binary name', () => {
    expect(plistProgram).toBe(`${installPrefix}/${manifestBin}`);
    expect(postinstallDaemon).toBe(manifestBin);
    expect(pkgDaemon).toBe(manifestBin);
  });

  test('no script, workflow or example refers to the old suffixed binary name', () => {
    const files = Bun.spawnSync(['git', 'ls-files', 'scripts', '.github', 'nodespaced-sync/examples'], { cwd: ROOT })
      .stdout.toString()
      .split('\n')
      .filter((f) => f && !f.endsWith('.ts')); // .ts files name the crate directory, not a binary
    const offenders: string[] = [];
    for (const f of files) {
      read(f).split('\n').forEach((line, i) => {
        // crate/package flags and paths (-p nodespaced-sync, nodespaced-sync/...) are fine
        const stripped = line.replace(/-p nodespaced-sync/g, '').replace(/nodespaced-sync\//g, '').replace(/"nodespaced-sync"/g, '');
        if (/nodespaced-sync/.test(stripped)) offenders.push(`${f}:${i + 1}: ${line.trim()}`);
      });
    }
    expect(offenders).toEqual([]);
  });
});
