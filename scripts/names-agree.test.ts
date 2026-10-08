import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';

/**
 * The names must agree or the installer, the app and the product check disagree:
 *   1. the product value (`sync`): what the daemon reports with `--edition`, what the
 *      installer compares against and what the app bundle's `NodeSpaceProduct` plist key says,
 *   2. the installer's own comparison (`EXPECTED_PRODUCT` in the postinstall script),
 *   3. the daemon's binary name: the `[[bin]]` name in the crate manifest, which must be the
 *      ONE daemon name core's default `binary_name` uses (no suffix), and which the plist,
 *      the postinstall script, the packaging script and the app's daemon profile must all
 *      install/launch,
 *   4. the extension id the daemon declares supported, which the app's daemon profile expects
 *      the running daemon to report (the startup product check).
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
  read('scripts/pkg-resources/app.nodespace.daemon.plist'),
  /<key>ProgramArguments<\/key>\s*<array>\s*<string>([^<]+)<\/string>/,
  'plist ProgramArguments[0]',
);
const postinstallDaemon = capture(read('scripts/pkg-resources/postinstall'), /^SYNC_DAEMON="\$\{INSTALL_PREFIX\}\/([^"]+)"/m, 'SYNC_DAEMON');
const installPrefix = capture(read('scripts/pkg-resources/postinstall'), /^INSTALL_PREFIX="([^"]+)"/m, 'INSTALL_PREFIX');
const pkgDaemon = capture(read('scripts/build-sync-pkg.sh'), /^DAEMON_BIN_NAME="([^"]+)"/m, 'DAEMON_BIN_NAME');

const appMain = read('app/src/main.rs');
const appBinaryName = capture(appMain, /const DAEMON_BINARY_NAME: &str = "([^"]+)";/, "the app's DAEMON_BINARY_NAME");
const appExtensionId = capture(appMain, /const SYNC_EXTENSION_ID: &str = "([^"]+)";/, "the app's SYNC_EXTENSION_ID");
const daemonExtensionId = capture(read('nodespaced-sync/src/sync_settings.rs'), /pub const SYNC_EXTENSION_ID: &str = "([^"]+)";/, "the daemon's SYNC_EXTENSION_ID");
const appPlistProduct = capture(read('app/Info.sync.plist'), /<key>NodeSpaceProduct<\/key>\s*<string>([^<]+)<\/string>/, 'NodeSpaceProduct in the app plist');

describe('the names agree', () => {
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

  test('the shared launchd label is the same in the plist and in every script that handles it', () => {
    const plistLabel = capture(read('scripts/pkg-resources/app.nodespace.daemon.plist'), /<key>Label<\/key>\s*<string>([^<]+)<\/string>/, 'plist Label');
    expect(plistLabel).toBe('app.nodespace.daemon');
    expect(capture(read('scripts/pkg-resources/postinstall'), /^LAUNCHD_LABEL="([^"]+)"/m, 'postinstall LAUNCHD_LABEL')).toBe(plistLabel);
    expect(capture(read('scripts/pkg-resources/preinstall'), /^LAUNCHD_LABEL="([^"]+)"/m, 'preinstall LAUNCHD_LABEL')).toBe(plistLabel);
    expect(capture(read('scripts/uninstall-sync.sh'), /^LAUNCHD_LABEL="([^"]+)"/m, 'uninstall LAUNCHD_LABEL')).toBe(plistLabel);
    expect(capture(read('scripts/pkg-lib.sh'), /^NS_LAUNCHD_LABEL="([^"]+)"/m, 'lib label')).toBe(plistLabel);
    expect(capture(read('scripts/pkg-resources/postinstall'), /^LAUNCHD_PLIST="\/Library\/LaunchAgents\/([^"]+)\.plist"/m, 'postinstall plist')).toBe(plistLabel);
  });

  test('the uninstaller\'s product comparison and the bundle key it reads are the product the daemon reports', () => {
    expect(read('scripts/uninstall-sync.sh')).toContain(`"\${APP_PRODUCT}" == "${product}"`);
    expect(read('scripts/uninstall-sync.sh')).toContain('NodeSpaceProduct');
  });

  test('the app bundle declares the product the daemon reports', () => {
    expect(appPlistProduct).toBe(product);
  });

  test('the app installs and starts the daemon the manifest builds', () => {
    expect(appBinaryName).toBe(manifestBin);
  });

  test('the app expects the extension id the daemon declares supported', () => {
    expect(appExtensionId).toBe(daemonExtensionId);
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
