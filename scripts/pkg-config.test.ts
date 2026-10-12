// The release configuration and the LaunchAgent plist (ADR-096 section 6, installer-distribution):
// the three NODESPACED_SYNC_* variables are fixed into the plist at package build time from the
// release configuration, and a build with a missing, empty, malformed or http value, or a
// placeholder left over, must fail.
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { join } from 'path';
import { RES, cleanupAll, lib, onMac, plainFile, read, tmp } from './pkg-test-helpers';

setDefaultTimeout(30_000);
afterAll(cleanupAll);

const GOOD = { SYNC_SUPABASE_URL: 'https://abcdef.supabase.co', SYNC_ANON_KEY: 'sb_publishable_AbC-123_x.y' };
const TEMPLATE = join(RES, 'app.nodespace.daemon.plist');
const resolve = (env: Record<string, string>) =>
  lib('ns_resolve_release_config && echo "$NS_SUPABASE_URL|$NS_HOST"', env);

describe('release configuration', () => {
  test('accepts a url and key, and defaults the host to sync.nodespace.ai', () => {
    const r = resolve(GOOD);
    expect(r.status).toBe(0);
    expect(r.out.trim()).toBe('https://abcdef.supabase.co|sync.nodespace.ai');
  });

  test('an explicit bare host (with a port) is accepted', () => {
    expect(resolve({ ...GOOD, SYNC_HOST: 'sync.example.test:8443' }).out.trim()).toBe('https://abcdef.supabase.co|sync.example.test:8443');
  });

  test('a missing url, a missing key, and both missing are each reported by name', () => {
    expect(resolve({ SYNC_ANON_KEY: GOOD.SYNC_ANON_KEY })).toMatchObject({ status: 1 });
    expect(resolve({ SYNC_ANON_KEY: GOOD.SYNC_ANON_KEY }).err).toContain('SYNC_SUPABASE_URL is not set');
    expect(resolve({ SYNC_SUPABASE_URL: GOOD.SYNC_SUPABASE_URL }).err).toContain('SYNC_ANON_KEY is not set');
    const both = resolve({});
    expect(both.status).toBe(1);
    expect(both.err).toContain('SYNC_SUPABASE_URL is not set');
    expect(both.err).toContain('SYNC_ANON_KEY is not set');
  });

  test('an empty value counts as missing', () => {
    expect(resolve({ ...GOOD, SYNC_ANON_KEY: '' }).err).toContain('SYNC_ANON_KEY is not set');
    expect(resolve({ ...GOOD, SYNC_SUPABASE_URL: '' }).err).toContain('SYNC_SUPABASE_URL is not set');
  });

  test('never accepts an http url', () => {
    const r = resolve({ ...GOOD, SYNC_SUPABASE_URL: 'http://abcdef.supabase.co' });
    expect(r.status).toBe(1);
    expect(r.err).toContain('must use https');
  });

  test('never accepts an http host, a url, a path or credentials as the host', () => {
    for (const host of ['http://sync.nodespace.ai', 'https://sync.nodespace.ai', 'sync.nodespace.ai/path', 'user@sync.nodespace.ai', 'sync nodespace.ai', '-bad.example']) {
      const r = resolve({ ...GOOD, SYNC_HOST: host });
      expect(r.status).toBe(1);
      expect(r.err).toContain('SYNC_HOST');
    }
  });

  test('a url with a path, query or credentials is refused', () => {
    for (const url of ['https://abc.supabase.co/rest/v1', 'https://user@abc.supabase.co', 'https://abc.supabase.co?x=1', 'https://']) {
      expect(resolve({ ...GOOD, SYNC_SUPABASE_URL: url }).status).toBe(1);
    }
  });

  test('a key with shell, XML or whitespace characters is refused and never echoed', () => {
    const bad = 'key"with<bad>&chars and spaces';
    const r = resolve({ ...GOOD, SYNC_ANON_KEY: bad });
    expect(r.status).toBe(1);
    expect(r.err).not.toContain(bad);
  });
});

// One plist in /Library/LaunchAgents serves every user who logs in, and launchd takes its strings
// literally: no ~, no variables, no working directory to resolve a relative path against. A path it
// cannot open (the 0.1.0 installer's ~/Library/Logs/... log path) fails every spawn with EX_CONFIG,
// so the daemon never starts. The daemon opens its own log instead (nodespaced-sync/src/service_log.rs).
describe('the LaunchAgent plist names only paths launchd can open', () => {
  const strings = (text: string) => [...text.matchAll(/<string>([^<]*)<\/string>/g)].map((m) => m[1]);
  const looksLikePath = (v: string) => v.includes('/') && !/^[a-z][a-z0-9+.-]*:\/\//i.test(v);
  const unusable = (text: string) =>
    strings(text).filter((v) => v.startsWith('~') || v.startsWith('$') || (looksLikePath(v) && !v.startsWith('/')));

  test('no string value starts with ~ or $ or is a relative path', () => {
    expect(strings(read(TEMPLATE)).length).toBeGreaterThan(0);
    expect(unusable(read(TEMPLATE))).toEqual([]);
  });

  test('the check catches each kind of path launchd cannot open', () => {
    for (const bad of ['~/Library/Logs/com.nodespace/nodespaced.log', '$HOME/x.log', '${HOME}/x.log', 'Library/Logs/x.log']) {
      expect(unusable(read(TEMPLATE).replace('<string>--tray</string>', `<string>${bad}</string>`))).toEqual([bad]);
    }
    expect(unusable('<string>https://abcdef.supabase.co</string><string>/usr/local/bin/nodespaced</string>')).toEqual([]);
  });

  test('there is no log path at all: one machine-wide plist cannot name a per-user file', () => {
    expect(read(TEMPLATE)).not.toMatch(/<key>Standard(Out|Error)Path<\/key>/);
  });

  test('no comment claims launchd expands ~', () => {
    expect(read(TEMPLATE)).not.toMatch(/expand(s|ed)?\s+~|~[^\n]*\bexpand/i);
  });
});

describe.skipIf(!onMac)('the LaunchAgent plist', () => {
  const render = (env: Record<string, string>, template = TEMPLATE) => {
    const out = join(tmp(), 'out.plist');
    const r = lib(`ns_resolve_release_config && ns_render_daemon_plist "${template}" "${out}"`, env);
    return { r, out };
  };
  const value = (plist: string, keypath: string) =>
    Bun.spawnSync(['/usr/bin/plutil', '-extract', keypath, 'raw', '-o', '-', plist]).stdout.toString().trim();

  test('the template has exactly the three placeholders, one per variable', () => {
    const found = [...read(TEMPLATE).matchAll(/__[A-Z][A-Z0-9_]*__/g)].map((m) => m[0]).sort();
    expect(found).toEqual(['__NODESPACED_SYNC_ANON_KEY__', '__NODESPACED_SYNC_HOST__', '__NODESPACED_SYNC_SUPABASE_URL__']);
  });

  test('renders the three values, the shared label, nodespaced --tray and KeepAlive SuccessfulExit=false', () => {
    const { r, out } = render({ ...GOOD, SYNC_HOST: 'sync.nodespace.ai' });
    expect(r.status).toBe(0);
    expect(value(out, 'EnvironmentVariables.NODESPACED_SYNC_SUPABASE_URL')).toBe(GOOD.SYNC_SUPABASE_URL);
    expect(value(out, 'EnvironmentVariables.NODESPACED_SYNC_ANON_KEY')).toBe(GOOD.SYNC_ANON_KEY);
    expect(value(out, 'EnvironmentVariables.NODESPACED_SYNC_HOST')).toBe('sync.nodespace.ai');
    expect(value(out, 'Label')).toBe('app.nodespace.daemon');
    expect(value(out, 'ProgramArguments.0')).toBe('/usr/local/bin/nodespaced');
    expect(value(out, 'ProgramArguments.1')).toBe('--tray');
    expect(value(out, 'KeepAlive.SuccessfulExit')).toBe('false');
    expect(read(out)).not.toMatch(/__[A-Z][A-Z0-9_]*__/);
  });

  test('the tray is told the Sync app executable, which is the app crate bin name', () => {
    const { r, out } = render(GOOD);
    expect(r.status).toBe(0);
    const bin = /^name = "([^"]+)"/m.exec(read(join(import.meta.dir, '../app/Cargo.toml')))?.[1];
    expect(bin).toBe('nodespace-sync-app');
    expect(value(out, 'EnvironmentVariables.NODESPACE_UI_BINARY')).toBe(`/Applications/NodeSpace.app/Contents/MacOS/${bin}`);
  });

  test('a plist whose UI binary is core\'s executable fails the check', () => {
    const t = join(tmp(), 'template.plist');
    plainFile(t, read(TEMPLATE).replace('MacOS/nodespace-sync-app', 'MacOS/nodespace-app'));
    const { r } = render(GOOD, t);
    expect(r.status).toBe(1);
    expect(r.err).toContain('NODESPACE_UI_BINARY');
  });

  test('the host defaults to sync.nodespace.ai in the rendered plist', () => {
    const { r, out } = render(GOOD);
    expect(r.status).toBe(0);
    expect(value(out, 'EnvironmentVariables.NODESPACED_SYNC_HOST')).toBe('sync.nodespace.ai');
  });

  test('a template that gains a placeholder the build does not fill fails the build', () => {
    const t = join(tmp(), 'template.plist');
    plainFile(t, read(TEMPLATE).replace('</dict>\n</plist>', '<key>X</key><string>__NEW_PLACEHOLDER__</string></dict>\n</plist>'));
    const { r, out } = render(GOOD, t);
    expect(r.status).toBe(1);
    expect(r.err).toContain('__NEW_PLACEHOLDER__');
    expect(Bun.file(out).size).toBe(0); // nothing is left behind to be packaged
  });

  test('a template that lost a variable fails the check (empty or missing never ships)', () => {
    for (const name of ['NODESPACED_SYNC_SUPABASE_URL', 'NODESPACED_SYNC_ANON_KEY', 'NODESPACED_SYNC_HOST']) {
      const t = join(tmp(), 'template.plist');
      const text = read(TEMPLATE)
        .replace(new RegExp(`\\s*<key>${name}</key>\\s*<string>__${name}__</string>`), '');
      plainFile(t, text);
      const { r } = render(GOOD, t);
      expect(r.status).toBe(1);
      expect(r.err).toContain(name);
    }
  });

  test('a plist with an empty value fails the check', () => {
    const t = join(tmp(), 'template.plist');
    plainFile(t, read(TEMPLATE).replace('__NODESPACED_SYNC_ANON_KEY__', ''));
    const { r } = render(GOOD, t);
    expect(r.status).toBe(1);
    expect(r.err).toContain('NODESPACED_SYNC_ANON_KEY');
  });

  test('a plist under another label, or with plain KeepAlive, fails the check', () => {
    for (const [from, to, what] of [
      ['<string>app.nodespace.daemon</string>', '<string>com.nodespace.daemon</string>', 'Label'],
      ['<dict>\n        <key>SuccessfulExit</key>\n        <false/>\n    </dict>', '<true/>', 'KeepAlive'],
      ['        <string>--tray</string>\n', '', '--tray'],
    ]) {
      const t = join(tmp(), 'template.plist');
      const text = read(TEMPLATE);
      expect(text).toContain(from);
      plainFile(t, text.replace(from, to));
      const { r } = render(GOOD, t);
      expect(r.status).toBe(1);
      expect(r.err).toContain(what);
    }
  });

  test('XML-special characters in a value are escaped, so the plist stays valid', () => {
    expect(lib('ns_xml_escape "a&b<c>\\"d\'"').out).toBe('a&amp;b&lt;c&gt;&quot;d&apos;');
  });
});
