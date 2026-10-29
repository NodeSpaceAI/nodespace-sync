import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';

/**
 * `NODESPACED_SYNC_ACCESS_TOKEN` is a dev/test shortcut that skips the browser sign-in. It must
 * exist only in debug builds, and the rig scripts that mint and inject it must never target the
 * production project: they take a non-production ref from NS_SUPABASE_REF (no default). The
 * daemon refuses a production target itself (unit tests in nodespaced-sync/src/cloud_sync/mod.rs).
 */
const ROOT = join(import.meta.dir, '..');
const read = (p: string) => readFileSync(join(ROOT, p), 'utf8');
const PROD_REF = 'vorydxpabgkmikbhwdse';
const TOKEN_SCRIPTS = [
  'conflict-delete-check', 'conflict-lww-check', 'conflict-offline-check',
  'structural-sync-check', 'two-daemon-smoke', 'two-window-demo',
].map((n) => `scripts/${n}.sh`);

function devRef(env: Record<string, string>) {
  const r = Bun.spawnSync(['bash', '-c', `. "${join(ROOT, 'scripts/lib/dev-ref.sh')}"; ns_dev_ref && echo "$REF|$URL"`], {
    env: { PATH: process.env.PATH ?? '', ...env },
  });
  return { code: r.exitCode, out: r.stdout.toString().trim(), err: r.stderr.toString() };
}

describe('dev-ref.sh', () => {
  test('there is no default project', () => {
    const r = devRef({});
    expect(r.code).not.toBe(0);
    expect(r.err).toContain('NS_SUPABASE_REF is not set');
  });
  test('the production ref is refused in any case', () => {
    for (const ref of [PROD_REF, PROD_REF.toUpperCase()]) {
      const r = devRef({ NS_SUPABASE_REF: ref });
      expect(r.code).not.toBe(0);
      expect(r.err).toContain('production');
    }
  });
  test('a non-production ref sets REF and URL', () => {
    expect(devRef({ NS_SUPABASE_REF: 'abcdef' }).out).toBe('abcdef|https://abcdef.supabase.co');
  });
});

describe('the scripts that inject the token', () => {
  test.each(TOKEN_SCRIPTS)('%s gets its project from dev-ref.sh and names no production ref', (f) => {
    const text = read(f);
    expect(text).toContain('lib/dev-ref.sh');
    expect(text).toContain('ns_dev_ref');
    expect(text.toLowerCase()).not.toContain(PROD_REF);
  });
  test('every script that exports the token is in the list', () => {
    const found = Bun.spawnSync(['grep', '-l', 'NODESPACED_SYNC_ACCESS_TOKEN=', ...['scripts'].map((d) => join(ROOT, d)), '-r', '--include=*.sh'])
      .stdout.toString().trim().split('\n').filter(Boolean).map((p) => p.slice(ROOT.length + 1)).sort();
    expect(found).toEqual([...TOKEN_SCRIPTS].sort());
  });
});

describe('daemon path assignment', () => {
  test.each(TOKEN_SCRIPTS)('%s assigns BIN or DAEMON on a line of code, not inside a comment', (f) => {
    const lines = read(f).split('\n');
    const assigns = lines.filter((l) => /^(BIN|DAEMON)=/.test(l));
    expect(assigns.length).toBeGreaterThan(0);
    const swallowed = lines.filter((l) => /^[^#]*#.*\b(BIN|DAEMON)=/.test(l));
    expect(swallowed).toEqual([]);
  });
  test.each(TOKEN_SCRIPTS)('%s parses', (f) => {
    expect(Bun.spawnSync(['bash', '-n', join(ROOT, f)]).exitCode).toBe(0);
  });
});

describe('the daemon', () => {
  test('reads the token only inside a debug-only function', () => {
    const main = read('nodespaced-sync/src/main.rs');
    const reads = main.match(/std::env::var\("NODESPACED_SYNC_ACCESS_TOKEN"\)/g) ?? [];
    expect(reads.length).toBe(1);
    const at = main.indexOf('std::env::var("NODESPACED_SYNC_ACCESS_TOKEN")');
    const fnStart = main.lastIndexOf('\nfn ', at);
    expect(main.slice(fnStart - 40, fnStart).trim().endsWith('#[cfg(debug_assertions)]')).toBe(true);
  });
  test('no other source reads the variable from the environment', () => {
    const r = Bun.spawnSync(['grep', '-rln', 'env::var("NODESPACED_SYNC_ACCESS_TOKEN")', join(ROOT, 'nodespaced-sync/src'), join(ROOT, 'src')]);
    expect(r.stdout.toString().trim().split('\n').filter(Boolean).map((p) => p.slice(ROOT.length + 1))).toEqual(['nodespaced-sync/src/main.rs']);
  });
  test('the production refusal is called at startup and where the token is used', () => {
    expect(read('nodespaced-sync/src/main.rs')).toContain('sync_config.dev_token_refusal()');
    expect(read('nodespaced-sync/src/cloud_sync/orchestrator.rs')).toContain('self.config.dev_token_refusal()');
  });
});
