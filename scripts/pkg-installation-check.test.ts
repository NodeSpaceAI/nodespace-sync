// The Distribution installation check (scripts/pkg-resources/distribution.xml.in): the same
// decisions as preinstall (P1 to P4), made earlier in the Installer window. The JavaScript is cut
// out of the template between its BEGIN/END markers, the build's placeholder filled, and run
// against a mock of the Installer's `system` and `my` objects.
import { describe, expect, test } from 'bun:test';
import { join } from 'path';
import { RES, read } from './pkg-test-helpers';

const TEMPLATE = read(join(RES, 'distribution.xml.in'));
const SCRIPT = TEMPLATE.match(/BEGIN installation-check[^\n]*\n\s*<script><!\[CDATA\[([\s\S]*?)\]\]><\/script>\s*<!-- END installation-check/)![1];

interface World {
  running?: boolean;
  brewService?: boolean;
  cask?: boolean;
  app?: { NodeSpaceCoreVersion?: string; CFBundleShortVersionString?: string } | null;
  throws?: boolean;
  base?: string;
}

function check(w: World = {}) {
  const logs: string[] = [];
  const result: { type?: string; title?: string; message?: string } = {};
  const compare = (a: string, b: string) => {
    const x = a.split('.').map(Number);
    const y = b.split('.').map(Number);
    for (let i = 0; i < Math.max(x.length, y.length); i++) {
      const d = (x[i] ?? 0) - (y[i] ?? 0);
      if (d !== 0) return d > 0 ? 1 : -1;
    }
    return 0;
  };
  const system = {
    log: (m: string) => logs.push(m),
    run: (path: string, ...args: string[]) => {
      if (w.throws) throw new Error('boom');
      if (path === '/usr/bin/pgrep') return w.running ? 0 : 1;
      const cmd = args.join(' ');
      if (cmd.includes('homebrew.mxcl.nodespace-cli')) return w.brewService ? 0 : 113;
      if (cmd.includes('/opt/homebrew/Caskroom/nodespace')) return w.cask ? 0 : 1;
      return 1;
    },
    files: {
      fileExistsAtPath: (p: string) => p === '/Applications/NodeSpace.app' && w.app !== undefined && w.app !== null,
      plistAtPath: () => w.app ?? null,
    },
    compareVersions: compare,
  };
  const src = SCRIPT.replace('__NODESPACE_CORE_VERSION__', w.base ?? '0.3.4');
  const fn = new Function('system', 'my', `${src}\nreturn nodespaceSyncInstallationCheck();`);
  const ok = fn(system, { result });
  return { ok, result, logs };
}

describe('the installation check', () => {
  test('passes on a Mac without NodeSpace, and over core at or below the base', () => {
    expect(check().ok).toBe(true);
    expect(check({ app: { CFBundleShortVersionString: '0.3.4' } }).ok).toBe(true);
    expect(check({ app: { CFBundleShortVersionString: '0.3.0' } }).ok).toBe(true);
  });

  test('P1 refuses while NodeSpace is running', () => {
    const c = check({ running: true });
    expect(c.ok).toBe(false);
    expect(c.result.type).toBe('Fatal');
    expect(c.result.message).toBe('Quit NodeSpace, then run the installer again.');
  });

  test('P2 refuses while the Homebrew formula service is loaded', () => {
    const c = check({ brewService: true });
    expect(c.ok).toBe(false);
    expect(c.result.message).toBe('Run `brew services stop nodespace-cli`, then run this installer again.');
  });

  test('P3 refuses when Homebrew records the cask', () => {
    const c = check({ cask: true });
    expect(c.ok).toBe(false);
    expect(c.result.message).toBe(
      'NodeSpace was installed with Homebrew. Run `brew uninstall --cask nodespace` (without `--zap`), then run this installer again. Your databases stay on this Mac.',
    );
  });

  test('P4 refuses a newer core with both versions, using NodeSpaceCoreVersion for a Sync app', () => {
    const core = check({ app: { CFBundleShortVersionString: '0.3.5' } });
    expect(core.ok).toBe(false);
    expect(core.result.message).toBe(
      'This NodeSpace Sync is built on NodeSpace 0.3.4, and the NodeSpace on this Mac (0.3.5) is newer. Install a NodeSpace Sync built on 0.3.5 or later.',
    );
    // A Sync app with a high own version but the same core base is not newer.
    expect(check({ app: { NodeSpaceCoreVersion: '0.3.4', CFBundleShortVersionString: '9.0.0' } }).ok).toBe(true);
    expect(check({ app: { NodeSpaceCoreVersion: '0.4.0', CFBundleShortVersionString: '0.1.0' } }).ok).toBe(false);
  });

  test('compares numbers (0.10.0 is newer than 0.9.9) and ignores a version it cannot read', () => {
    expect(check({ base: '0.9.9', app: { CFBundleShortVersionString: '0.10.0' } }).ok).toBe(false);
    expect(check({ app: { CFBundleShortVersionString: 'weird' } }).ok).toBe(true);
    expect(check({ app: {} }).ok).toBe(true);
  });

  test('if the check itself throws it logs and lets the install go on to preinstall', () => {
    const c = check({ throws: true });
    expect(c.ok).toBe(true);
    expect(c.logs.join('\n')).toContain('NodeSpace Sync installation check failed');
  });

  test('the Installer window and the preinstall script give the same refusal text', () => {
    const pre = read(join(RES, 'preinstall')).replace(/\\`/g, '`'); // bash source escapes backticks
    for (const msg of [
      'Quit NodeSpace, then run the installer again.',
      'Run `brew services stop nodespace-cli`, then run this installer again.',
      'NodeSpace was installed with Homebrew. Run `brew uninstall --cask nodespace` (without `--zap`), then run this installer again. Your databases stay on this Mac.',
    ]) {
      expect(TEMPLATE).toContain(msg);
      expect(pre).toContain(msg);
    }
  });

  test('P1 uses the same app-executable pattern as preinstall', () => {
    const pre = read(join(RES, 'preinstall'));
    const pattern = pre.match(/pgrep"\}" -f '([^']+)'/)?.[1] ?? pre.match(/PGREP\}" -f '([^']+)'/)?.[1];
    expect(pattern).toBeDefined();
    expect(TEMPLATE).toContain(`'${pattern!.replace(/\\/g, '\\\\')}'`);
  });

  test('the template restricts the target to Apple Silicon and the startup disk, and fills only its two placeholders', () => {
    expect(TEMPLATE).toMatch(/<options [^>]*hostArchitectures="arm64"/);
    expect(TEMPLATE).toMatch(/<options [^>]*rootVolumeOnly="true"/);
    const found = [...new Set([...TEMPLATE.matchAll(/__[A-Z][A-Z0-9_]*__/g)].map((m) => m[0]))].sort();
    expect(found).toEqual(['__NODESPACE_CORE_VERSION__', '__PKG_VERSION__']);
  });

  test('the check executes no installed binary: it calls only system tools by absolute path', () => {
    const calls = [...SCRIPT.matchAll(/system\.run\(\s*'([^']+)'/g)].map((m) => m[1]);
    expect(calls.length).toBeGreaterThan(0);
    for (const c of calls) expect(['/usr/bin/pgrep', '/bin/sh']).toContain(c);
    expect(SCRIPT).not.toMatch(/\/usr\/local\/bin|NodeSpace\.app\/Contents\/MacOS\/nodespaced/);
  });
});
