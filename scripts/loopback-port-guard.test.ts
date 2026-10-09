import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';

/**
 * `NODESPACED_SYNC_LOOPBACK_PORT` pins the sign-in loopback listener to a fixed port so an ssh tunnel
 * can carry the browser's redirect (web mode). A fixed port is guessable by a page probing for it, so the
 * variable must exist only in debug builds: release builds always bind an ephemeral port on 127.0.0.1.
 */
const ROOT = join(import.meta.dir, '..');
const PKCE = 'nodespaced-sync/src/auth/pkce.rs';
const read = (p: string) => readFileSync(join(ROOT, p), 'utf8');

function sources(dir: string): string[] {
  const r = Bun.spawnSync(['grep', '-rl', '--include=*.rs', 'LOOPBACK_PORT', join(ROOT, dir)]);
  return r.stdout.toString().trim().split('\n').filter(Boolean).map((p) => p.slice(ROOT.length + 1));
}

describe('the fixed sign-in port is debug-only', () => {
  const pkce = read(PKCE);
  const lines = pkce.split('\n');
  const before = (needle: string, n = 3) => {
    const at = lines.findIndex((l) => l.includes(needle));
    expect(at).toBeGreaterThan(0);
    return lines.slice(Math.max(0, at - n), at).join('\n');
  };

  test('only the PKCE module names the variable, once, as a debug-only constant', () => {
    for (const dir of ['nodespaced-sync/src', 'src', 'app']) {
      expect(sources(dir).filter((f) => f !== PKCE)).toEqual([]);
    }
    expect(pkce.match(/"NODESPACED_SYNC_LOOPBACK_PORT"/g)?.length).toBe(1);
    expect(before('const LOOPBACK_PORT_ENV').trim().endsWith('#[cfg(debug_assertions)]')).toBe(true);
  });

  test('the environment is read only under cfg(debug_assertions); release always passes no fixed port', () => {
    expect(pkce.match(/env::var\(LOOPBACK_PORT_ENV\)/g)?.length).toBe(1);
    expect(before('env::var(LOOPBACK_PORT_ENV)', 2)).toContain('#[cfg(debug_assertions)]');
    expect(before('let fixed = None;', 1)).toContain('#[cfg(not(debug_assertions))]');
    expect(before('fn fixed_port_from_env', 2)).toContain('#[cfg(debug_assertions)]');
  });

  test('the listener stays on 127.0.0.1 and never on a wildcard address', () => {
    expect(pkce).toContain('TcpListener::bind(("127.0.0.1", port))');
    expect(pkce).not.toMatch(/bind\(\s*\(?"0\.0\.0\.0/);
    expect(pkce).toContain('let redirect_uri = format!("http://127.0.0.1:{port}/cb");');
  });
});
