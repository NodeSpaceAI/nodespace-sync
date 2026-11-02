import { afterAll, describe, expect, test } from 'bun:test';
import { chmodSync, existsSync, symlinkSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

/** start-daemon.sh with a stand-in binary that dumps its environment: isolation, the shim, the refusals. */
const SCRIPT = join(import.meta.dir, 'start-daemon.sh');
const root = mkdtempSync(join(tmpdir(), 'sd-'));
afterAll(() => rmSync(root, { recursive: true, force: true }));

function fakeBinary(dump: string, dirName = 'debug') {
  const dir = join(root, 'target', dirName, String(Math.random()).slice(2));
  mkdirSync(dir, { recursive: true });
  const bin = join(dir, 'nodespaced');
  writeFileSync(bin, `#!/bin/sh\nenv > '${dump}'\n"$(command -v open)" "http://127.0.0.1:9/authorize?x=1"\n`);
  chmodSync(bin, 0o755);
  return bin;
}
const run = (bin: string, env: Record<string, string>) =>
  Bun.spawnSync(['bash', SCRIPT, bin], { env: { PATH: process.env.PATH!, HOME: '/Users/someone', ...env } });
const GOOD = { NODESPACED_SYNC_HOST: 'w.example', NODESPACED_SYNC_SUPABASE_URL: 'https://p.supabase.co', NODESPACED_SYNC_ANON_KEY: 'anon' };

describe('start-daemon.sh', () => {
  test('runs the binary in an isolated scratch environment on the fixed sign-in port, with an open shim', () => {
    const dir = join(root, 'w1');
    const dump = join(root, 'dump1');
    const r = run(fakeBinary(dump), { ...GOOD, WEB_HARNESS_DIR: dir, WEB_HARNESS_SIGNIN_PORT: '47555', SECRET_FROM_PARENT: 'x' });
    expect(r.exitCode).toBe(0);
    const env = Object.fromEntries(readFileSync(dump, 'utf8').trim().split('\n').map((l) => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]));
    expect(env.HOME).toBe(join(dir, 'home'));
    expect(env.NODESPACE_HOME).toBe(join(dir, 'home'));
    expect(env.NODESPACED_SOCKET).toBe(join(dir, 'd.sock'));
    expect(env.NODESPACED_SYNC_LOOPBACK_PORT).toBe('47555');
    expect(env.NODESPACED_SYNC_HOST).toBe('w.example');
    expect(env.PATH).toBe(`${join(dir, 'shim')}:/usr/bin:/bin`);
    expect(env.SECRET_FROM_PARENT).toBeUndefined(); // the environment is cleared, not inherited
    expect(env.NODESPACED_MODEL_PATH).toBe(join(dir, 'home', 'no-model.gguf'));
    // the shim handed the URL to the file the bridge reads, and opened nothing
    expect(readFileSync(join(dir, 'open.url'), 'utf8').trim()).toBe('http://127.0.0.1:9/authorize?x=1');
    expect(statSync(dir).mode & 0o777).toBe(0o700);
  });
  test('an existing state directory with loose permissions is tightened to 0700', () => {
    const dir = join(root, 'w7');
    mkdirSync(join(dir, 'home'), { recursive: true });
    chmodSync(dir, 0o755);
    chmodSync(join(dir, 'home'), 0o755);
    expect(run(fakeBinary(join(root, 'd7')), { ...GOOD, WEB_HARNESS_DIR: dir }).exitCode).toBe(0);
    expect(statSync(dir).mode & 0o777).toBe(0o700);
    expect(statSync(join(dir, 'home')).mode & 0o777).toBe(0o700);
  });
  test('a state directory that is a symbolic link is refused and its target is not touched', () => {
    const target = join(root, 'w8-target');
    mkdirSync(target);
    chmodSync(target, 0o755);
    const link = join(root, 'w8');
    symlinkSync(target, link);
    const r = run(fakeBinary(join(root, 'd8')), { ...GOOD, WEB_HARNESS_DIR: link });
    expect(r.exitCode).toBe(2);
    expect(r.stderr.toString()).toContain('not a plain directory');
    expect(statSync(target).mode & 0o777).toBe(0o755);
    expect(existsSync(join(target, 'shim'))).toBe(false);
  });
  test('a symbolic link written with a trailing slash is refused and its target is not touched', () => {
    const target = join(root, 'w9-target');
    mkdirSync(target);
    chmodSync(target, 0o755);
    const link = join(root, 'w9');
    symlinkSync(target, link);
    const r = run(fakeBinary(join(root, 'd9')), { ...GOOD, WEB_HARNESS_DIR: `${link}/` });
    expect(r.exitCode).toBe(2);
    expect(r.stderr.toString()).toContain('not a plain directory');
    expect(statSync(target).mode & 0o777).toBe(0o755);
    expect(existsSync(join(target, 'shim'))).toBe(false);
  });
  test('the three variables can come from an env file; only those keys are read', () => {
    const file = join(root, 'daemon-env.txt');
    writeFileSync(file, '# comment\nNODESPACED_SYNC_HOST=f.example\nNODESPACED_SYNC_SUPABASE_URL=https://f.supabase.co\nNODESPACED_SYNC_ANON_KEY=k\nPATH=/evil\n');
    const dump = join(root, 'dump2');
    const r = run(fakeBinary(dump), { WEB_HARNESS_DIR: join(root, 'w2'), WEB_HARNESS_ENV_FILE: file });
    expect(r.exitCode).toBe(0);
    const text = readFileSync(dump, 'utf8');
    expect(text).toContain('NODESPACED_SYNC_HOST=f.example');
    expect(text).not.toContain('/evil');
  });
  test('refuses a missing variable, a release or bundled binary and a missing binary', () => {
    expect(run(fakeBinary(join(root, 'd3')), { NODESPACED_SYNC_HOST: 'x', WEB_HARNESS_DIR: join(root, 'w3') }).exitCode).toBe(2);
    const release = run(fakeBinary(join(root, 'd4'), 'release'), { ...GOOD, WEB_HARNESS_DIR: join(root, 'w4') });
    expect(release.exitCode).toBe(2);
    expect(release.stderr.toString()).toContain('debug/');
    expect(existsSync(join(root, 'd4'))).toBe(false);
    const bundled = join(root, 'NodeSpace.app', 'Contents', 'MacOS');
    mkdirSync(bundled, { recursive: true });
    writeFileSync(join(bundled, 'nodespaced'), '#!/bin/sh\n');
    chmodSync(join(bundled, 'nodespaced'), 0o755);
    expect(run(join(bundled, 'nodespaced'), { ...GOOD, WEB_HARNESS_DIR: join(root, 'w5') }).exitCode).toBe(2);
    expect(run(join(root, 'nope'), { ...GOOD, WEB_HARNESS_DIR: join(root, 'w6') }).exitCode).toBe(2);
  });
  test.skipIf(process.getuid?.() === 0)('an ancestor that cannot be examined is refused with a message and exit code 2', () => {
    const closed = join(root, 'w9-closed');
    mkdirSync(join(closed, 'inner'), { recursive: true });
    chmodSync(closed, 0o600);
    try {
      const r = run(fakeBinary(join(root, 'd9')), { ...GOOD, WEB_HARNESS_DIR: join(closed, 'inner', 'dir') });
      expect(r.exitCode).toBe(2);
      expect(r.stderr.toString()).toContain('a parent of');
    } finally {
      chmodSync(closed, 0o700);
    }
  });
});
