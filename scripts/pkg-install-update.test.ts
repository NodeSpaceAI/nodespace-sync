// scripts/pkg-resources/install-update: what the app's updater runs as root. Run here
// unprivileged, as a copy whose tools (pkgutil, installer, stat) and directories point into a
// temporary folder; nothing is installed.
import { afterAll, describe, expect, test } from 'bun:test';
import { existsSync, readFileSync, readdirSync, symlinkSync, writeFileSync } from 'fs';
import { join } from 'path';
import { RES, cleanupAll, onMac, plainFile, read, shims, tmp } from './pkg-test-helpers';

afterAll(cleanupAll);

const SCRIPT = join(RES, 'install-update');
const SIGNED =
  'Package "NodeSpace-Sync.pkg":\n   Status: signed by a developer certificate issued by Apple for distribution\n   Notarization: trusted by the Apple notary service\n   Certificate Chain:\n    1. Developer ID Installer: NodeSpace (ABCDE12345)\n    2. Developer ID Certification Authority\n';
const MY_UID = String(process.getuid!());
const sha = (bytes: string) => new Bun.CryptoHasher('sha256').update(bytes).digest('hex');

function world(pkgutilOut = SIGNED, owner?: string) {
  const d = tmp('iu-');
  plainFile(join(d, 'pkgutil.out'), pkgutilOut);
  const bin = shims({
    pkgutil: `cat '${d}/pkgutil.out'`,
    // Records the package it was given, its bytes, the requester file and its own environment.
    installer: `echo "$2" > '${d}/installed.path'; cat "$2" > '${d}/installed.bytes'; cat '${d}/shared/update-requester' > '${d}/requester.seen'; /usr/bin/env > '${d}/installer.env'; [ -e '${d}/installer.fails' ] && exit 1; exit 0`,
    stat: owner === undefined ? '/usr/bin/stat "$@"' : `echo ${owner}`,
  });
  plainFile(join(d, 'shared/.keep'), '');
  plainFile(join(d, 'tmp/.keep'), '');
  const text = read(SCRIPT)
    .replace('PKGUTIL=/usr/sbin/pkgutil', `PKGUTIL='${bin}/pkgutil'`)
    .replace('INSTALLER=/usr/sbin/installer', `INSTALLER='${bin}/installer'`)
    .replace('STAT=/usr/bin/stat', `STAT='${bin}/stat'`)
    .replace('SHARED_DIR="/Library/Application Support/NodeSpace"', `SHARED_DIR='${d}/shared'`)
    .replace('TMP_BASE=/private/var/tmp', `TMP_BASE='${d}/tmp'`);
  const code = text.split('\n').filter((l) => !l.startsWith('#')).join('\n');
  for (const real of ['/usr/sbin/pkgutil', '/usr/sbin/installer', '/usr/bin/stat', '/Library/Application Support', '/private/var/tmp']) {
    expect(code).not.toContain(real);
  }
  const script = join(d, 'install-update.sh');
  writeFileSync(script, text);
  const run = (args: string[], env: Record<string, string> = {}) => {
    const p = Bun.spawnSync(['/bin/bash', script, ...args], { env: { PATH: '/usr/bin:/bin', ...env } });
    return { status: p.exitCode, err: p.stderr.toString() };
  };
  const tmpEntries = () => readdirSync(join(d, 'tmp')).filter((f) => f !== '.keep');
  return { d, run, tmpEntries, path: (n: string) => join(d, n) };
}

describe.skipIf(!onMac)('install-update', () => {
  test('installs a checked private copy, names the package owner as the requester, and cleans up', () => {
    const w = world();
    plainFile(w.path('NodeSpace-Sync.pkg'), 'the package');
    const r = w.run([w.path('NodeSpace-Sync.pkg'), sha('the package'), 'ABCDE12345']);
    expect(r.status).toBe(0);
    expect(read(w.path('installed.path'))).toStartWith(join(w.d, 'tmp/nodespace-update.'));
    expect(read(w.path('installed.bytes'))).toBe('the package');
    expect(read(w.path('requester.seen'))).toBe(`${MY_UID}\n`);
    expect(existsSync(w.path('shared/update-requester'))).toBe(false);
    expect(w.tmpEntries()).toEqual([]);
  });

  test('the caller\'s environment never reaches what it runs', () => {
    const w = world();
    plainFile(w.path('NodeSpace-Sync.pkg'), 'pkg');
    const hostile = { PERL5OPT: '-MNOPE', PERL5LIB: w.d, DYLD_INSERT_LIBRARIES: join(w.d, 'x.dylib'), DYLD_LIBRARY_PATH: w.d, PYTHONPATH: w.d, IFS: '/', HOME: w.d, NS_EVIL: '1' };
    const r = w.run([w.path('NodeSpace-Sync.pkg'), sha('pkg'), 'ABCDE12345'], hostile);
    expect(r.status).toBe(0);
    const names = read(w.path('installer.env')).split('\n').filter(Boolean).map((l) => l.split('=')[0]).sort();
    for (const n of names) expect(['LC_ALL', 'NS_INSTALL_UPDATE_CLEAN', 'OLDPWD', 'PATH', 'PWD', 'SHLVL', '_']).toContain(n);
    expect(read(w.path('installer.env'))).toContain('PATH=/usr/bin:/bin:/usr/sbin:/sbin\n');
  });

  test('a package that changed, or is not signed for distribution, notarized and the team\'s, is refused', () => {
    const w = world();
    plainFile(w.path('NodeSpace-Sync.pkg'), 'another package');
    expect(w.run([w.path('NodeSpace-Sync.pkg'), sha('the package'), 'ABCDE12345']).status).toBe(66);
    expect(existsSync(w.path('installed.path'))).toBe(false);
    expect(w.tmpEntries()).toEqual([]);
    for (const out of [
      SIGNED.replace('ABCDE12345', 'ZZZZZ99999'),
      SIGNED.replace('   Notarization: trusted by the Apple notary service\n', ''),
      SIGNED.replace('for distribution', 'for development'),
      SIGNED.replace('Developer ID Installer', 'Developer ID Application'),
    ]) {
      const v = world(out);
      plainFile(v.path('NodeSpace-Sync.pkg'), 'pkg');
      expect(v.run([v.path('NodeSpace-Sync.pkg'), sha('pkg'), 'ABCDE12345']).status).toBe(67);
      expect(existsSync(v.path('installed.path'))).toBe(false);
      expect(v.tmpEntries()).toEqual([]);
    }
  });

  test('arguments that are not what the updater passes, a linked package, or one root owns are refused', () => {
    const w = world();
    const pkg = w.path('NodeSpace-Sync.pkg');
    plainFile(pkg, 'x');
    for (const args of [
      [pkg, 'ab', 'ABCDE12345'],
      [pkg, 'AB'.repeat(32), 'ABCDE12345'],
      [pkg, sha('x'), 'ABC.*'],
      [pkg, sha('x'), 'ABCDE12345', '501'],
      [pkg, sha('x')],
      [w.path('missing.pkg'), sha('x'), 'ABCDE12345'],
    ]) {
      expect(w.run(args).status).toBe(64);
    }
    symlinkSync(pkg, w.path('link.pkg'));
    expect(w.run([w.path('link.pkg'), sha('x'), 'ABCDE12345']).status).toBe(64);
    const rootOwned = world(SIGNED, '0');
    plainFile(rootOwned.path('NodeSpace-Sync.pkg'), 'x');
    expect(rootOwned.run([rootOwned.path('NodeSpace-Sync.pkg'), sha('x'), 'ABCDE12345']).status).toBe(64);
    expect(existsSync(w.path('installed.path'))).toBe(false);
  });

  test('a failed install reports it and still cleans up', () => {
    const w = world();
    writeFileSync(w.path('installer.fails'), '');
    plainFile(w.path('NodeSpace-Sync.pkg'), 'pkg');
    expect(w.run([w.path('NodeSpace-Sync.pkg'), sha('pkg'), 'ABCDE12345']).status).toBe(70);
    expect(existsSync(w.path('shared/update-requester'))).toBe(false);
    expect(w.tmpEntries()).toEqual([]);
  });

  test('it runs no script: no Perl, Python or shell tool besides bash itself', () => {
    const text = read(SCRIPT);
    expect(text).not.toMatch(/shasum|perl|python|ruby/);
  });
});
