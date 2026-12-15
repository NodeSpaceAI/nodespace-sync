// The post-install steps Q1 to Q5 (ADR-084 section 3.2) in scripts/pkg-resources/postinstall,
// run against a fixture volume with launchctl shimmed (the real launchctl is never called).
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { chmodSync, existsSync, linkSync, lstatSync, mkdirSync, rmSync, symlinkSync, utimesSync } from 'fs';
import { join } from 'path';
import { RES, cleanupAll, fakeMachO, onMac, plainFile, read, runFile, shims, tmp, writeInfoPlist } from './pkg-test-helpers';

setDefaultTimeout(30_000);
afterAll(cleanupAll);

const POST = join(RES, 'postinstall');

interface Opts {
  product?: string | null;
  bootstrapFails?: number;     // how many bootstrap calls fail before one succeeds (99 = always)
  loadedAfterFailure?: boolean; // `launchctl print` reports the service as loaded
  userPlistProgram?: string;
  daemon?: 'launcher' | 'symlink' | 'missing'; // what /usr/local/bin/nodespaced is
  noUser?: boolean;            // no console user to register for (a headless install)
  rootUid?: string;            // the owner that counts as root (default: the test's own uid, which owns every fixture file)
  requester?: { text: string; mode?: number; link?: boolean; ageSecs?: number; hardLink?: boolean }; // the update-requester file the updater's privileged step writes
}

const LAUNCHER = join(RES, 'nodespaced-launcher');
const MY_UID = String(process.getuid!());

function setup(o: Opts = {}) {
  const volume = tmp('vol-');
  const home = join(volume, 'Users/someuser');
  mkdirSync(home, { recursive: true });
  const app = join(volume, 'Applications/NodeSpace.app');
  writeInfoPlist(app, { product: o.product === undefined ? 'sync' : o.product });
  // The bundle's executables are scripts that leave a mark if anything runs them: postinstall runs
  // as root and the bundle becomes the user's, so it must execute none of them.
  const ran = join(volume, 'bundle-code-ran');
  for (const n of ['nodespace-sync-app', 'nodespaced', 'nodespace', 'nodespace-skill-installer']) {
    plainFile(join(app, 'Contents/MacOS', n), `#!/bin/bash\necho "${n} $*" >> "${ran}"\necho sync\n`, 0o755);
  }
  chmodSync(join(app, 'Contents/MacOS/nodespaced'), 0o644); // the script must fix the mode
  plainFile(join(app, 'Contents/Resources/resources/skill/SKILL.md'), '# skill\n');
  symlinkSync('MacOS/nodespace-sync-app', join(app, 'Contents/link-inside')); // a symlink inside the bundle
  mkdirSync(join(volume, 'usr/local/bin'), { recursive: true });
  const daemon = o.daemon ?? 'launcher';
  if (daemon === 'launcher') plainFile(join(volume, 'usr/local/bin/nodespaced'), read(LAUNCHER), 0o755);
  else if (daemon === 'symlink') symlinkSync('../../../Applications/NodeSpace.app/Contents/MacOS/nodespaced', join(volume, 'usr/local/bin/nodespaced'));
  symlinkSync('../../../Applications/NodeSpace.app/Contents/MacOS/nodespace', join(volume, 'usr/local/bin/nodespace'));
  if (o.userPlistProgram) {
    plainFile(
      join(home, 'Library/LaunchAgents/app.nodespace.daemon.plist'),
      `<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>${o.userPlistProgram}</string></array></dict></plist>`,
    );
  }
  plainFile(join(home, '.nodespace/database/nodespace.db'), 'data');
  if (o.requester) {
    const file = join(volume, 'Library/Application Support/NodeSpace/update-requester');
    if (o.requester.link) {
      plainFile(join(volume, 'elsewhere'), o.requester.text);
      mkdirSync(join(volume, 'Library/Application Support/NodeSpace'), { recursive: true });
      symlinkSync(join(volume, 'elsewhere'), file);
    } else {
      plainFile(file, o.requester.text, o.requester.mode ?? 0o644);
      if (o.requester.hardLink) linkSync(file, join(volume, 'second-link'));
      if (o.requester.ageSecs) {
        const when = new Date(Date.now() - o.requester.ageSecs * 1000);
        utimesSync(file, when, when);
      }
    }
  }
  const log = join(volume, 'calls.log');
  const chowns = join(volume, 'chown.log');
  plainFile(chowns, '');
  const count = join(volume, 'bootstrap.count');
  plainFile(log, '');
  plainFile(count, '0');
  const fails = o.bootstrapFails ?? 0;
  const bin = shims({
    launchctl: `echo "launchctl $*" >> "${log}"
case "$1" in
  bootstrap) n=$(cat "${count}"); echo $((n+1)) > "${count}"; if [ "$n" -lt ${fails} ]; then exit 5; fi; exit 0;;
  print) ${o.loadedAfterFailure ? 'exit 0' : 'exit 113'};;
  *) exit 0;;
esac`,
    // `id -un <uid>` names requester-<uid>, whose `id -u` is that uid; everyone else is 501.
    id: o.noUser ? 'echo 0' : `case "$1 $2" in "-un "*) echo "requester-$2";; "-u requester-"*) echo "\${2#requester-}";; *) echo 501;; esac`,
    stat: `case "$*" in *%u*) exec /usr/bin/stat "$@";; *) ${o.noUser ? 'echo root' : 'echo someuser'};; esac`,
    // A test may write <volume>/race.sh: what an attacker does between find's listing and the chown.
    chown: `[ -f "${volume}/race.sh" ] && . "${volume}/race.sh"
for a in "$@"; do echo "chown $a" >> "${chowns}"; done`,
  });
  const run = () =>
    runFile(POST, { NS_TEST_BIN: bin, NS_TEST_USER: o.noUser ? 'root' : 'someuser', USER: o.noUser ? 'root' : 'someuser', NS_TEST_USER_HOME: home, NS_TEST_SLEEP: '0', NS_TEST_ROOT_UID: o.rootUid ?? MY_UID }, ['/tmp/pkg', '/', volume]);
  return {
    run, volume, home, app,
    calls: () => read(log).split('\n').filter(Boolean),
    // Each chown line is one argument; the paths are what follows `-h <uid:gid>` in each call.
    chowned: () => read(chowns).split('\n').filter(Boolean).map((l) => l.slice('chown '.length)),
    ran: () => (existsSync(ran) ? read(ran) : ''),
  };
}

describe.skipIf(!onMac)('postinstall', () => {
  test('Q1a: a bundle with an ACL anywhere is not handed over and nothing in it is chmod\'ed', () => {
    const t = setup();
    expect(Bun.spawnSync(['/bin/chmod', '+a', 'everyone allow add_file,delete_child,add_subdirectory', join(t.app, 'Contents/Resources')]).exitCode).toBe(0);
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.err).toContain('it was left as it is');
    expect(t.chowned()).toEqual([]);
    expect(Bun.spawnSync(['/usr/bin/stat', '-f', '%Lp', join(t.app, 'Contents/MacOS/nodespaced')]).stdout.toString().trim()).toBe('644');
  });

  test('Q1a: a hard link planted in Contents/MacOS keeps the bundle from being chmod\'ed or handed over', () => {
    const t = setup();
    const outside = join(t.volume, 'private/var/db/SystemKey');
    plainFile(outside, 'secret', 0o400);
    linkSync(outside, join(t.app, 'Contents/MacOS/x'));
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.err).toContain('it was left as it is');
    expect(Bun.spawnSync(['/usr/bin/stat', '-f', '%Lp', outside]).stdout.toString().trim()).toBe('400');
    expect(t.chowned()).toEqual([]);
  });

  test('the password route: the bundle and the service go to the person the root-owned requester file names', () => {
    const t = setup({ requester: { text: '777\n' } });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.err).not.toContain('update-requester');
    expect(t.calls()).toContain('launchctl bootstrap gui/777 /Library/LaunchAgents/app.nodespace.daemon.plist');
    expect(t.chowned()[1]).toMatch(/^777:/);
    // Read once: a later install (an administrator's double-click) is not handed to 777.
    expect(existsSync(join(t.volume, 'Library/Application Support/NodeSpace/update-requester'))).toBe(false);
    const again = t.run();
    expect(again.status).toBe(0);
    expect(t.calls().filter((c) => c.startsWith('launchctl bootstrap')).pop()).toBe('launchctl bootstrap gui/501 /Library/LaunchAgents/app.nodespace.daemon.plist');
  });

  test('a requester file anyone else could have written, a link, or one naming root or no uid is ignored', () => {
    for (const requester of [
      { text: '777\n', mode: 0o664 },
      { text: '777\n', mode: 0o646 },
      { text: '777\n', link: true },
      { text: '0\n' },
      { text: 'root\n' },
      { text: '777; rm -rf /\n' },
      { text: '777\n', ageSecs: 3600 },
      { text: '777\n', hardLink: true },
    ]) {
      const t = setup({ requester });
      const r = t.run();
      expect(r.status).toBe(0);
      expect(r.err).toContain('ignored');
      // Removed whatever it held (a link is removed, not what it points to).
      expect(existsSync(join(t.volume, 'Library/Application Support/NodeSpace/update-requester'))).toBe(false);
      if (requester.link) expect(existsSync(join(t.volume, 'elsewhere'))).toBe(true);
      expect(t.calls()).toContain('launchctl bootstrap gui/501 /Library/LaunchAgents/app.nodespace.daemon.plist');
      expect(t.calls().join('\n')).not.toContain('777');
    }
  });

  test('a requester file owned by someone other than root is ignored', () => {
    const t = setup({ requester: { text: '777\n' }, rootUid: '0' });
    const r = t.run();
    expect(r.err).toContain('ignored');
    expect(t.calls().join('\n')).not.toContain('777');
  });

  test('Q1: refuses (exit 1) before any registration when the app does not declare sync', () => {
    for (const product of [null, 'community', 'pro']) {
      const t = setup({ product });
      const r = t.run();
      expect(r.status).toBe(1);
      expect(r.err).toContain("expected 'sync'");
      expect(t.calls()).toEqual([]); // not even a bootout: stop before Q2
    }
  });

  test('Q2 then Q4: boots the label out, then bootstraps the machine-wide plist, in that order', () => {
    const t = setup();
    const r = t.run();
    expect(r.status).toBe(0);
    expect(t.calls()).toEqual([
      'launchctl bootout gui/501/app.nodespace.daemon',
      'launchctl bootstrap gui/501 /Library/LaunchAgents/app.nodespace.daemon.plist',
    ]);
  });

  test('fixes the mode of the bundle\'s daemon, which /usr/local/bin/nodespaced runs', () => {
    const t = setup();
    t.run();
    expect(Bun.spawnSync(['/usr/bin/stat', '-f', '%Lp', join(t.app, 'Contents/MacOS/nodespaced')]).stdout.toString().trim()).toBe('755');
  });

  test('Q1: executes nothing from the bundle, the daemon included (it runs as root over a bundle the user will own)', () => {
    const t = setup();
    chmodSync(join(t.app, 'Contents/MacOS/nodespaced'), 0o755); // runnable, had anything tried
    expect(t.run().status).toBe(0);
    expect(t.ran()).toBe('');
  });

  test('Q1: the root-owned launcher passes without a warning', () => {
    const t = setup();
    const r = t.run();
    expect(r.err).not.toContain('NodeSpace Sync:');
  });

  test('Q1: a /usr/local/bin/nodespaced that is not the root-owned launcher is a warning, not a failed install', () => {
    for (const daemon of ['symlink', 'missing'] as const) {
      const t = setup({ daemon });
      const r = t.run();
      expect(r.status).toBe(0);
      expect(r.err).toContain('/usr/local/bin/nodespaced is not the root-owned launcher');
      expect(t.ran()).toBe('');
    }
  });

  test('Q1: a bundle with no daemon for the launcher to run is a warning', () => {
    const t = setup();
    rmSync(join(t.app, 'Contents/MacOS/nodespaced'));
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.err).toContain('the app has no Contents/MacOS/nodespaced');
  });

  test('Q1a: the whole bundle is given to the installing user, links themselves and contents before their directory', () => {
    const t = setup();
    expect(t.run().status).toBe(0);
    const args = t.chowned();
    expect(args[0]).toBe('-h');
    expect(args[1]).toBe('501:501');
    const paths = args.filter((a) => a.startsWith('/'));
    for (const p of ['', '/Contents', '/Contents/Info.plist', '/Contents/MacOS', '/Contents/MacOS/nodespaced', '/Contents/link-inside', '/Contents/Resources/resources/skill/SKILL.md']) {
      expect(paths).toContain(t.app + p);
    }
    // -depth: a directory after everything in it, the bundle itself last.
    expect(paths.indexOf(t.app + '/Contents/MacOS')).toBeGreaterThan(paths.indexOf(t.app + '/Contents/MacOS/nodespaced'));
    expect(paths[paths.length - 1]).toBe(t.app);
    // -h on every call: never what a symlink points to.
    expect(args.filter((a) => a === '-h').length).toBe(args.filter((a) => a === '501:501').length);
  });

  test('Q1a: nothing outside the bundle is chowned, /usr/local/bin\'s links included', () => {
    const t = setup();
    t.run();
    expect(t.chowned().filter((a) => a.startsWith('/')).every((p) => p === t.app || p.startsWith(t.app + '/'))).toBe(true);
    expect(read(POST)).not.toMatch(/chown root:wheel/);
  });

  test('Q1a: a file with a second hard link is left as it is, and named', () => {
    const t = setup();
    const outside = join(t.volume, 'outside-file');
    plainFile(outside, 'not the bundle\'s');
    linkSync(outside, join(t.app, 'Contents/Resources/hardlinked'));
    const r = t.run();
    expect(r.status).toBe(0);
    expect(t.chowned()).not.toContain(join(t.app, 'Contents/Resources/hardlinked'));
    expect(r.err).toContain('more than one hard link');
  });

  test('Q1a: a bundle path that is a symlink is not handed over', () => {
    const t = setup();
    const real = join(t.volume, 'real.app');
    Bun.spawnSync(['/bin/mv', t.app, real]);
    symlinkSync(real, t.app);
    t.run();
    expect(t.chowned()).toEqual([]);
    expect(lstatSync(t.app).isSymbolicLink()).toBe(true);
  });

  test('Q1a: a bundle that is not entirely root\'s is left exactly as it is: no handover, no chmod', () => {
    const t = setup({ rootUid: '0' }); // every fixture entry is the test user's, as in a bundle a user already owns
    const r = t.run();
    expect(r.status).toBe(0);
    expect(t.chowned()).toEqual([]);
    expect(Bun.spawnSync(['/usr/bin/stat', '-f', '%Lp', join(t.app, 'Contents/MacOS/nodespaced')]).stdout.toString().trim()).toBe('644');
    expect(r.err).toContain('it was left as it is');
    // The launcher is the test user's too, not root's.
    expect(r.err).toContain('/usr/local/bin/nodespaced is not the root-owned launcher');
    expect(t.calls()).toContain('launchctl bootstrap gui/501 /Library/LaunchAgents/app.nodespace.daemon.plist');
  });

  test('Q1a: one entry others can write is enough to leave the bundle alone, so a swap planted there never runs', () => {
    // A directory the user could write, and a chown that would swap a listed path for a link to a
    // root file outside the bundle between find's listing and the chown (the race). The check
    // before any chown sees the writable directory, so the chown never runs.
    for (const mode of [0o775, 0o757]) {
      const outside = join(tmp('outside-'), 'sudoers');
      const t = setup();
      plainFile(outside, 'root only', 0o600);
      const plant = join(t.app, 'Contents/Resources/x');
      plainFile(join(t.volume, 'race.sh'), `rm -rf "${plant}/sub"; ln -s "${join(outside, '..')}" "${plant}/sub"\n`);
      plainFile(join(plant, 'sub/sudoers'), 'x');
      chmodSync(plant, mode);
      const r = t.run();
      expect(t.chowned()).toEqual([]);
      expect(lstatSync(join(plant, 'sub')).isSymbolicLink()).toBe(false);
      expect(r.err).toContain(plant);
      chmodSync(plant, 0o755);
    }
  });

  test('Q1a: the executables are made executable without following a link out of the bundle', () => {
    const t = setup();
    const outside = join(tmp('outside-'), 'SystemKey');
    plainFile(outside, 'secret', 0o600);
    symlinkSync(outside, join(t.app, 'Contents/MacOS/planted'));
    expect(t.run().status).toBe(0);
    expect(Bun.spawnSync(['/usr/bin/stat', '-f', '%Lp', outside]).stdout.toString().trim()).toBe('600');
    expect(Bun.spawnSync(['/usr/bin/stat', '-f', '%Lp', join(t.app, 'Contents/MacOS/nodespaced')]).stdout.toString().trim()).toBe('755');
  });

  test('Q1a: with no console user the bundle stays as it is and nothing is registered', () => {
    const t = setup({ noUser: true });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(t.chowned()).toEqual([]);
    expect(t.calls()).toEqual([]);
  });

  test('Q3: a per-user registration that runs another program is deleted', () => {
    const t = setup({ userPlistProgram: '/Users/someuser/.nodespace/bin/nodespaced-pro' });
    t.run();
    expect(existsSync(join(t.home, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
  });

  // Core's app and the Sync app both write a per-user plist that runs ~/.nodespace/bin/nodespaced
  // under the shared label; core's carries no Sync environment. Left beside the machine-wide plist,
  // launchd would pick one of the two at login.
  test('Q3: a per-user registration that runs nodespaced is deleted too', () => {
    const t = setup({ userPlistProgram: '/Users/someuser/.nodespace/bin/nodespaced' });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(existsSync(join(t.home, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
  });

  test('Q3: other per-user LaunchAgents and the data are left alone', () => {
    const t = setup({ userPlistProgram: '/Users/someuser/.nodespace/bin/nodespaced' });
    plainFile(join(t.home, 'Library/LaunchAgents/com.example.other.plist'), 'other');
    t.run();
    expect(existsSync(join(t.home, 'Library/LaunchAgents/com.example.other.plist'))).toBe(true);
    expect(read(join(t.home, '.nodespace/database/nodespace.db'))).toBe('data');
  });

  test('Q4: retries once on an I/O error and succeeds', () => {
    const t = setup({ bootstrapFails: 1 });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(t.calls().filter((c) => c.startsWith('launchctl bootstrap')).length).toBe(2);
    expect(r.err).not.toContain('Warning');
  });

  test('Q4: "already loaded" after two failures is success, with a note', () => {
    const t = setup({ bootstrapFails: 99, loadedAfterFailure: true });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.err).toContain('already registered');
    expect(r.err).not.toContain('Warning');
  });

  test('Q4: a registration that cannot be made is a warning, not a failed install', () => {
    const t = setup({ bootstrapFails: 99 });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.err).toContain('Warning: failed to register');
    expect(r.err).toContain('registers it on first launch');
  });

  test('Q5: touches no data under ~/.nodespace and never uses the keychain', () => {
    const t = setup();
    t.run();
    expect(read(join(t.home, '.nodespace/database/nodespace.db'))).toBe('data');
    expect(read(POST)).not.toMatch(/\bsecurity\b\s+(delete|add|find|dump)/);
    expect(t.calls().every((c) => c.startsWith('launchctl'))).toBe(true);
  });

  test('keeps the product the daemon reports in step with what the installer expects', () => {
    expect(read(POST)).toMatch(/^EXPECTED_PRODUCT="sync"$/m);
  });
});
