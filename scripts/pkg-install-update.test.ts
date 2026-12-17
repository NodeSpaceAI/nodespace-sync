// scripts/pkg-resources/install-update: what the app's updater runs as root. Run here
// unprivileged, as a copy whose tools (pkgutil, installer, stat) and directories point into a
// temporary folder and whose built-in team is a test team; nothing is installed. The packages are
// real xar archives holding only a Distribution.
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { chmodSync, existsSync, linkSync, mkdirSync, readFileSync, readdirSync, symlinkSync, writeFileSync } from 'fs';
import { join } from 'path';
import { RES, cleanupAll, onMac, plainFile, read, shims, tmp } from './pkg-test-helpers';

setDefaultTimeout(60_000);
afterAll(cleanupAll);

const SCRIPT = join(RES, 'install-update');
const TEAM = 'ABCDE12345';
const signedBy = (team: string) =>
  `Package "NodeSpace-Sync.pkg":\n   Status: signed by a developer certificate issued by Apple for distribution\n   Notarization: trusted by the Apple notary service\n   Certificate Chain:\n    1. Developer ID Installer: Some Vendor (${team})\n    2. Developer ID Certification Authority\n`;
const SIGNED = signedBy(TEAM);
const RECEIPT = 'package-id: com.nodespace.sync.pkg\nversion: 0.1.19\nvolume: /\nlocation: /\n';
const MY_UID = String(process.getuid!());
const sha = (file: string) => new Bun.CryptoHasher('sha256').update(readFileSync(file)).digest('hex');

// productbuild's Distribution as it comes out (one pkg-ref with a version, two without).
const distribution = (version: string, id = 'com.nodespace.sync.pkg', more = '') =>
  `<?xml version="1.0" encoding="utf-8"?>\n<installer-gui-script minSpecVersion="1">\n    <pkg-ref id="${id}"/>\n    <choice id="${id}" visible="false">\n        <pkg-ref id="${id}"/>\n    </choice>\n    <pkg-ref id="${id}" version="${version}" onConclusion="none" installKBytes="0" updateKBytes="0">#NodeSpace-Sync-component.pkg</pkg-ref>\n    <pkg-ref id="${id}">\n        <bundle-version/>\n    </pkg-ref>\n${more}</installer-gui-script>\n`;

/** Writes a xar package at `path` whose Distribution is `dist` (none when null). */
function makePkg(path: string, dist: string | null = distribution('0.1.20'), salt = '') {
  const src = tmp('xar-');
  if (dist !== null) writeFileSync(join(src, 'Distribution'), dist);
  writeFileSync(join(src, 'Other'), `payload ${salt}`);
  const p = Bun.spawnSync(['/usr/bin/xar', '-cf', path, ...(dist === null ? [] : ['Distribution']), 'Other'], { cwd: src });
  expect(p.exitCode).toBe(0);
  chmodSync(path, 0o644);
  return sha(path);
}

interface WorldOpts {
  signature?: string;
  receipt?: string | null;
  team?: string;
  /** Replaces stat for the step: gets the real stat's arguments, prints what the step reads. */
  stat?: string;
}

function world(o: WorldOpts = {}) {
  const d = tmp('iu-');
  chmodSync(d, 0o700);
  plainFile(join(d, 'pkgutil.sig'), o.signature ?? SIGNED);
  if (o.receipt !== null) plainFile(join(d, 'pkgutil.receipt'), o.receipt ?? RECEIPT);
  const bin = shims({
    pkgutil: `case "$1" in --check-signature) cat '${d}/pkgutil.sig';; --pkg-info) [ "$2" = com.nodespace.sync.pkg ] && [ -e '${d}/pkgutil.receipt' ] && cat '${d}/pkgutil.receipt';; *) exit 9;; esac`,
    // Records the package it was given, its bytes, the requester file and its own environment.
    installer: `echo "$2" > '${d}/installed.path'; cat "$2" > '${d}/installed.bytes'; cat '${d}/shared/update-requester' > '${d}/requester.seen'; /usr/bin/env > '${d}/installer.env'; [ -e '${d}/installer.fails' ] && exit 1; exit 0`,
    stat: o.stat ?? '/usr/bin/stat "$@"',
  });
  plainFile(join(d, 'shared/.keep'), '');
  plainFile(join(d, 'tmp/.keep'), '');
  const text = read(SCRIPT)
    .replace('PKGUTIL=/usr/sbin/pkgutil', `PKGUTIL='${bin}/pkgutil'`)
    .replace('INSTALLER=/usr/sbin/installer', `INSTALLER='${bin}/installer'`)
    .replace('STAT=/usr/bin/stat', `STAT='${bin}/stat'`)
    .replace('SHARED_DIR="/Library/Application Support/NodeSpace"', `SHARED_DIR='${d}/shared'`)
    .replace('TMP_BASE=/private/var/tmp', `TMP_BASE='${d}/tmp'`)
    .replace("TEAM='__NODESPACE_TEAM_ID__'", `TEAM='${o.team ?? TEAM}'`);
  const code = text.split('\n').filter((l) => !l.startsWith('#')).join('\n');
  for (const real of ['/usr/sbin/pkgutil', '/usr/sbin/installer', '/usr/bin/stat', '/Library/Application Support', '/private/var/tmp', '__NODESPACE_TEAM_ID__']) {
    expect(code).not.toContain(real);
  }
  const script = join(d, 'install-update.sh');
  writeFileSync(script, text);
  const run = (args: string[], env: Record<string, string> = {}) => {
    const p = Bun.spawnSync(['/bin/bash', script, ...args], { env: { PATH: '/usr/bin:/bin', ...env }, cwd: d });
    return { status: p.exitCode, err: p.stderr.toString() };
  };
  const tmpEntries = () => readdirSync(join(d, 'tmp')).filter((f) => f !== '.keep');
  const installed = () => existsSync(join(d, 'installed.path'));
  const pkg = join(d, 'downloads/NodeSpace-Sync.pkg');
  mkdirSync(join(d, 'downloads'), { mode: 0o700 });
  return { d, run, tmpEntries, installed, pkg, path: (n: string) => join(d, n) };
}

describe.skipIf(!onMac)('install-update', () => {
  test('installs a checked private copy, names the package owner as the requester, and cleans up', () => {
    const w = world();
    const s = makePkg(w.pkg);
    const r = w.run([w.pkg, s, TEAM]);
    expect(r.err).toBe('');
    expect(r.status).toBe(0);
    expect(read(w.path('installed.path'))).toStartWith(join(w.d, 'tmp/nodespace-update.'));
    expect(sha(w.path('installed.bytes'))).toBe(s);
    expect(read(w.path('requester.seen'))).toBe(`${MY_UID}\n`);
    expect(existsSync(w.path('shared/update-requester'))).toBe(false);
    expect(w.tmpEntries()).toEqual([]);
  });

  test('the caller\'s environment never reaches what it runs', () => {
    const w = world();
    const s = makePkg(w.pkg);
    const hostile = { PERL5OPT: '-MNOPE', PERL5LIB: w.d, DYLD_INSERT_LIBRARIES: join(w.d, 'x.dylib'), DYLD_LIBRARY_PATH: w.d, PYTHONPATH: w.d, IFS: '/', HOME: w.d, NS_EVIL: '1' };
    const r = w.run([w.pkg, s, TEAM], hostile);
    expect(r.status).toBe(0);
    const names = read(w.path('installer.env')).split('\n').filter(Boolean).map((l) => l.split('=')[0]).sort();
    for (const n of names) expect(['LC_ALL', 'NS_INSTALL_UPDATE_CLEAN', 'OLDPWD', 'PATH', 'PWD', 'SHLVL', '_']).toContain(n);
    expect(read(w.path('installer.env'))).toContain('PATH=/usr/bin:/bin:/usr/sbin:/sbin\n');
  });

  test('the team is the one built in: another vendor\'s package is refused whatever team the caller names', () => {
    // The review's case: another vendor's notarized package, called with that vendor's team.
    const evil = world({ signature: signedBy('EVILTEAM12') });
    const s = makePkg(evil.pkg);
    expect(evil.run([evil.pkg, s, 'EVILTEAM12']).status).toBe(64);
    expect(evil.run([evil.pkg, s, TEAM]).status).toBe(67);
    expect(evil.installed()).toBe(false);
    expect(evil.tmpEntries()).toEqual([]);
    // A step built without a team installs nothing.
    const none = world({ team: '' });
    expect(none.run([none.pkg, makePkg(none.pkg), TEAM]).status).toBe(67);
    expect(none.installed()).toBe(false);
  });

  test('a package that changed, or is not signed for distribution, notarized and the team\'s, is refused', () => {
    const w = world();
    makePkg(w.pkg);
    expect(w.run([w.pkg, 'a'.repeat(64), TEAM]).status).toBe(66);
    expect(w.installed()).toBe(false);
    expect(w.tmpEntries()).toEqual([]);
    for (const out of [
      signedBy('ZZZZZ99999'),
      SIGNED.replace('   Notarization: trusted by the Apple notary service\n', ''),
      SIGNED.replace('for distribution', 'for development'),
      SIGNED.replace('Developer ID Installer', 'Developer ID Application'),
    ]) {
      const v = world({ signature: out });
      expect(v.run([v.pkg, makePkg(v.pkg), TEAM]).status).toBe(67);
      expect(v.installed()).toBe(false);
      expect(v.tmpEntries()).toEqual([]);
    }
  });

  test('only NodeSpace Sync\'s package, newer than the one installed, is installed', () => {
    const newer: [string, string][] = [['0.1.20', '0.1.19'], ['0.2.0', '0.1.19'], ['0.1.100', '0.1.19'], ['1.0', '0.9.9'], ['0.1.19.1', '0.1.19']];
    newer.push(['0.1.09', '0.1.8'], ['10.0', '9.99']);
    for (const [offered, installed] of newer) {
      const w = world({ receipt: `package-id: com.nodespace.sync.pkg\nversion: ${installed}\n` });
      expect([offered, w.run([w.pkg, makePkg(w.pkg, distribution(offered)), TEAM]).status]).toEqual([offered, 0]);
    }
    const refused: [string | null, string | null, string][] = [
      // The review's case: a team-signed older release, whose postinstall would run as root.
      [distribution('0.1.19'), RECEIPT, 'not newer'],
      [distribution('0.1.18'), RECEIPT, 'not newer'],
      [distribution('0.0.99'), RECEIPT, 'not newer'],
      [distribution('0.1.20', 'com.example.other.pkg'), RECEIPT, "not NodeSpace Sync's"],
      [distribution('0.1.20', 'com.nodespace.sync.pkg', '    <pkg-ref id="com.example.other.pkg" version="9.9"/>\n'), RECEIPT, "not NodeSpace Sync's"],
      [distribution('0.1.20', 'com.nodespace.sync.pkg', '    <pkg-ref id="com.nodespace.sync.pkg" version="9.9"/>\n'), RECEIPT, 'version could not be read'],
      [distribution('0.1.20-beta'), RECEIPT, 'version could not be read'],
      // A reference the checks cannot read is refused, not skipped.
      [distribution('0.1.20', 'com.nodespace.sync.pkg', '    <pkg-ref id="com.nodespace.sync.pkg" id="com.example.other.pkg"/>\n'), RECEIPT, 'package reference that could not be read'],
      [distribution('0.1.20', 'com.nodespace.sync.pkg', '    <pkg-ref\n        id="com.example.other.pkg"/>\n'), RECEIPT, 'package reference that could not be read'],
      [distribution('0.1.20').replace(' version="0.1.20"', ''), RECEIPT, 'version could not be read'],
      [null, RECEIPT, 'distribution'],
      [distribution('0.1.20'), null, 'no installed NodeSpace Sync'],
      [distribution('0.1.20'), 'package-id: com.nodespace.sync.pkg\nversion: banana\n', 'no installed NodeSpace Sync'],
    ];
    for (const [dist, receipt, why] of refused) {
      const w = world({ receipt });
      const r = w.run([w.pkg, makePkg(w.pkg, dist), TEAM]);
      expect([why, r.status]).toEqual([why, 68]);
      expect(r.err).toContain(why);
      expect(w.installed()).toBe(false);
      expect(existsSync(w.path('shared/update-requester'))).toBe(false);
      expect(w.tmpEntries()).toEqual([]);
    }
  });

  test('arguments that are not what the updater passes, a linked package, or one root owns are refused', () => {
    const w = world();
    const s = makePkg(w.pkg);
    for (const args of [
      [w.pkg, 'ab', TEAM],
      [w.pkg, 'AB'.repeat(32), TEAM],
      [w.pkg, s, 'ABC.*'],
      [w.pkg, s, TEAM, '501'],
      [w.pkg, s],
      [w.path('downloads/missing.pkg'), s, TEAM],
      ['downloads/NodeSpace-Sync.pkg', s, TEAM],
      ['-rf', s, TEAM],
      ['--', s, TEAM],
    ]) {
      expect([args[0], w.run(args).status]).toEqual([args[0], 64]);
    }
    symlinkSync(w.pkg, w.path('downloads/link.pkg'));
    expect(w.run([w.path('downloads/link.pkg'), s, TEAM]).status).toBe(64);
    const rootOwned = world({ stat: `out=$(/usr/bin/stat "$@") || exit; case "$2" in '%d:%i %u %l %HT') echo "$out" | /usr/bin/awk '{$2="0"; print}';; *) echo "$out";; esac` });
    expect(rootOwned.run([rootOwned.pkg, makePkg(rootOwned.pkg), TEAM]).status).toBe(64);
    // What was opened is not a plain file (a pipe put in its place before the open).
    const notFile = world({ stat: `out=$(/usr/bin/stat "$@") || exit; case "$2" in '%d:%i %u %l %HT') echo "\${out% Regular File} Fifo File";; *) echo "$out";; esac` });
    const r = notFile.run([notFile.pkg, makePkg(notFile.pkg), TEAM]);
    expect(r.status).toBe(64);
    expect(r.err).toContain('not a file');
    expect(notFile.installed()).toBe(false);
    expect(w.installed()).toBe(false);
    expect(rootOwned.installed()).toBe(false);
  });

  test('the package must be its owner\'s alone: one link, in a directory only that owner can write', () => {
    // A second name (a hard link from someone else's folder) is refused.
    const linked = world();
    const s = makePkg(linked.pkg);
    linkSync(linked.pkg, linked.path('downloads/second.pkg'));
    expect(linked.run([linked.pkg, s, TEAM]).status).toBe(64);
    // A directory others can write to.
    for (const mode of [0o770, 0o707, 0o777, 0o1777]) {
      const w = world();
      const t = makePkg(w.pkg);
      chmodSync(w.path('downloads'), mode);
      expect([mode.toString(8), w.run([w.pkg, t, TEAM]).status]).toEqual([mode.toString(8), 64]);
    }
    // A directory another person owns.
    const other = world({ stat: `out=$(/usr/bin/stat "$@") || exit; case "$2" in '%u %Lp') echo "$out" | /usr/bin/awk '{$1="4242"; print}';; *) echo "$out";; esac` });
    expect(other.run([other.pkg, makePkg(other.pkg), TEAM]).status).toBe(64);
    for (const w of [linked, other]) expect(w.installed()).toBe(false);
  });

  test('the bytes installed come from the file whose owner was read, even if the path is swapped', () => {
    // The review's case: the path is replaced by another file while the step runs. The stat shim
    // runs in the world's directory (the step keeps its working directory) and swaps once.
    const swap = 'if [ ! -e swapped ]; then : > swapped; /bin/mv -f downloads/other.pkg downloads/NodeSpace-Sync.pkg; fi';
    // Right after the open file's owner is read: the path no longer names the opened file.
    const early = world({ stat: `out=$(/usr/bin/stat "$@") || exit; [ "$#" = 2 ] && { ${swap}; }; echo "$out"` });
    const s1 = makePkg(early.pkg, distribution('0.1.20'), 'first');
    makePkg(early.path('downloads/other.pkg'), distribution('0.1.20'), 'second');
    const r1 = early.run([early.pkg, s1, TEAM]);
    expect(existsSync(early.path('swapped'))).toBe(true);
    expect(r1.status).toBe(64);
    expect(r1.err).toContain('changed while it was opened');
    expect(early.installed()).toBe(false);
    // After every check of the path: the copy still comes from the file that was opened.
    const late = world({ stat: `out=$(/usr/bin/stat "$@") || exit; [ "$2" = '%u %Lp' ] && { ${swap}; }; echo "$out"` });
    const s2 = makePkg(late.pkg, distribution('0.1.20'), 'first');
    const other = makePkg(late.path('downloads/other.pkg'), distribution('0.1.20'), 'second');
    const r2 = late.run([late.pkg, s2, TEAM]);
    expect(existsSync(late.path('swapped'))).toBe(true);
    expect(sha(late.pkg)).toBe(other);
    expect(r2.status).toBe(0);
    expect(sha(late.path('installed.bytes'))).toBe(s2);
    expect(read(late.path('requester.seen'))).toBe(`${MY_UID}\n`);
  });

  test('a failed install reports it and still cleans up', () => {
    const w = world();
    writeFileSync(w.path('installer.fails'), '');
    expect(w.run([w.pkg, makePkg(w.pkg), TEAM]).status).toBe(70);
    expect(existsSync(w.path('shared/update-requester'))).toBe(false);
    expect(w.tmpEntries()).toEqual([]);
  });

  test('it runs no script: no Perl, Python or shell tool besides bash itself', () => {
    const text = read(SCRIPT);
    expect(text).not.toMatch(/shasum|perl|python|ruby/);
  });
});
