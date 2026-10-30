import { describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, existsSync, symlinkSync, readFileSync } from 'fs';
import { tmpdir } from 'os';
import { basename, join } from 'path';

/**
 * The two-device script must launch the Sync app (the one with the sign-in pill), built by
 * build-sync-app.sh, never core's own app, which has no Sync sign-in.
 */
const ROOT = join(import.meta.dir, '..');
const script = readFileSync(join(ROOT, 'scripts/device-sync.sh'), 'utf8');
const code = script
  .split('\n')
  .filter((l) => !l.trim().startsWith('#'))
  .join('\n');

describe('device-sync.sh launches the Sync app', () => {
  test('the launched binary is nodespace-sync-app in this repo\'s target', () => {
    expect(code).toMatch(/APP_BIN="\$SYNC\/target\/\$PROFILE\/bundle\/macos\/NodeSpace\.app\/Contents\/MacOS\/nodespace-sync-app"/);
  });

  test('the app is built with build-sync-app.sh, not core\'s tauri build', () => {
    expect(code).toContain('scripts/build-sync-app.sh');
    expect(code).not.toContain('bunx tauri build');
  });

  test('core\'s nodespace-app binary is never referenced', () => {
    expect(code).not.toMatch(/nodespace-app\b/);
  });
});

describe('device-sync.sh cleanup is scoped', () => {
  test('no unguarded recursive delete and no ignored NODESPACE_DB_PATH', () => {
    expect(code).not.toContain('NODESPACE_DB_PATH');
    const rms = code.split('\n').filter((l) => /rm -rf/.test(l));
    expect(rms).toEqual(['  rm -rf -- "$target"']);
  });

  test('the script never starts or stops a launchd job', () => {
    expect(code).not.toMatch(/launchctl|launchd/);
  });

  // Runs the real function body from the script against scratch directories.
  const run = (target: string, parent: string, expected = basename(target)) => {
    const fn = script.slice(script.indexOf('safe_rm_scratch() {'), script.indexOf('pkill -f'));
    return Bun.spawnSync(['bash', '-c', `${fn}\nsafe_rm_scratch "$1" "$2" "$3"`, 'x', target, expected, parent]);
  };

  test('removes a device directory under the allowed parent', () => {
    const parent = mkdtempSync(join(tmpdir(), 'ds-'));
    const dir = join(parent, 'device-host');
    mkdirSync(dir);
    expect(run(dir, parent).exitCode).toBe(0);
    expect(existsSync(dir)).toBe(false);
  });

  test('refuses a directory not owned by the current user and checks ownership before deleting', () => {
    expect(code).toContain('[ -O "$target" ]');
    // /private/tmp is a real directory with an allowed-looking parent but is owned by root.
    const r = run('/private/tmp', '/private', 'tmp');
    expect(r.exitCode).not.toBe(0);
    expect(r.stderr.toString()).toContain('not owned by the current user');
    expect(existsSync('/private/tmp')).toBe(true);
  });

  test('requires the exact expected name', () => {
    const parent = mkdtempSync(join(tmpdir(), 'ds-'));
    const dir = join(parent, 'device-other');
    mkdirSync(dir);
    expect(run(dir, parent, 'device-host').exitCode).not.toBe(0);
    expect(existsSync(dir)).toBe(true);
  });

  test('refuses a directory outside the allowed parent, a wrong name, and a symlink', () => {
    const parent = mkdtempSync(join(tmpdir(), 'ds-'));
    const other = mkdtempSync(join(tmpdir(), 'ds-'));
    const outside = join(other, 'device-host');
    mkdirSync(outside);
    expect(run(outside, parent).exitCode).not.toBe(0);
    expect(existsSync(outside)).toBe(true);

    const named = join(parent, 'databases');
    mkdirSync(named);
    expect(run(named, parent, 'device-host').exitCode).not.toBe(0);
    expect(existsSync(named)).toBe(true);

    const link = join(parent, 'device-link');
    symlinkSync(other, link);
    expect(run(link, parent).exitCode).not.toBe(0);
    expect(existsSync(outside)).toBe(true);
  });
});
