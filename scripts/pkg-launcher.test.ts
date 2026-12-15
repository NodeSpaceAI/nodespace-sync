// /usr/local/bin/nodespaced, the root-owned launcher (scripts/pkg-resources/nodespaced-launcher).
// Run from a copy whose fixed lines (the app's path, root's uid, the running uid) name a scratch
// bundle, so nothing installed is looked at or run. The bundle's daemon is a script that prints
// its arguments; one test links the bun binary running the suite in instead, to see the name the
// daemon is started under (a script cannot show it, and a copied system binary is not allowed to run).
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { chmodSync, linkSync, mkdirSync, renameSync, rmSync, symlinkSync } from 'fs';
import { join } from 'path';
import { RES, cleanupAll, onMac, plainFile, read, tmp } from './pkg-test-helpers';

setDefaultTimeout(30_000);
afterAll(cleanupAll);

const LAUNCHER = join(RES, 'nodespaced-launcher');

interface Opts {
  me?: string;    // the uid the launcher runs as (default: the real one)
  root?: string;  // the uid that counts as root (default 0)
}

function setup(o: Opts = {}) {
  const dir = tmp('launch-');
  const app = join(dir, 'Applications/NodeSpace.app');
  mkdirSync(join(app, 'Contents/MacOS'), { recursive: true });
  const daemon = join(app, 'Contents/MacOS/nodespaced');
  plainFile(daemon, '#!/bin/bash\necho "RAN $*"\n', 0o755);
  let text = read(LAUNCHER);
  const fixed = (line: string, value: string) => {
    expect(text).toContain(line);
    text = text.replace(line, value);
  };
  fixed('APP="/Applications/NodeSpace.app"', `APP="${app}"`);
  if (o.root) fixed('ROOT_UID=0', `ROOT_UID=${o.root}`);
  if (o.me) fixed('ME="$(/usr/bin/id -u)" || exit 1', `ME=${o.me}`);
  const launcher = join(dir, 'nodespaced');
  plainFile(launcher, text, 0o755);
  const run = (env: Record<string, string> = {}, args = ['--tray']) => {
    const p = Bun.spawnSync([launcher, ...args], { env: { PATH: '/nonexistent', ...env } });
    return { status: p.exitCode, out: p.stdout.toString(), err: p.stderr.toString() };
  };
  return { app, daemon, run };
}

describe.skipIf(!onMac)('nodespaced launcher', () => {
  test('runs its own user\'s daemon with its arguments', () => {
    const t = setup();
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.err).toBe('');
    expect(r.out.trim()).toBe('RAN --tray');
  });

  test('starts the daemon under the name core looks for', () => {
    const t = setup();
    rmSync(t.daemon);
    linkSync(process.execPath, t.daemon); // a hard link: never chmod it, it is the running bun
    const r = t.run({}, ['-e', 'console.log(process.argv0)']);
    expect(r.out.trim()).toBe('/usr/local/bin/nodespaced');
  });

  test('runs a root-owned daemon for anyone', () => {
    const me = String(process.getuid!());
    const r = setup({ root: me, me: '99999' }).run();
    expect(r.out.trim()).toBe('RAN --tray');
  });

  test('never runs another user\'s daemon, and exits 0 so launchd does not retry', () => {
    const r = setup({ me: '99999' }).run();
    expect(r.status).toBe(0);
    expect(r.out).toBe('');
    expect(r.err).toContain('belongs to another user on this Mac');
  });

  test('refuses when the bundle, a directory in it or the daemon can be changed by others', () => {
    for (const rel of ['', 'Contents', 'Contents/MacOS', 'Contents/MacOS/nodespaced']) {
      for (const bits of [0o020, 0o002]) {
        const t = setup();
        const p = rel ? join(t.app, rel) : t.app;
        chmodSync(p, 0o755 | bits);
        const r = t.run();
        expect(r.status).toBe(0);
        expect(r.out).toBe('');
        expect(r.err).toContain('can be changed by other users');
      }
    }
  });

  test('refuses when an ACL lets others change the bundle, a directory in it, the daemon, or anything else in the bundle', () => {
    for (const rel of ['', 'Contents', 'Contents/MacOS', 'Contents/MacOS/nodespaced', 'Contents/Resources', 'Contents/Resources/model.bin']) {
      const t = setup();
      plainFile(join(t.app, 'Contents/Resources/model.bin'), 'weights');
      const p = rel ? join(t.app, rel) : t.app;
      const isFile = rel.endsWith('nodespaced') || rel.endsWith('.bin');
      const acl = isFile ? 'everyone allow write' : 'everyone allow add_file,delete_child';
      expect(Bun.spawnSync(['/bin/chmod', '+a', acl, p]).exitCode).toBe(0);
      const r = t.run();
      expect(r.status).toBe(0);
      expect(r.out).toBe('');
      expect(r.err).toContain('can be changed by others');
    }
  });

  test('refuses an entry anywhere in the bundle that others can write or that another user owns', () => {
    const t = setup();
    plainFile(join(t.app, 'Contents/Resources/model.bin'), 'weights', 0o646);
    expect(t.run().err).toContain('Contents/Resources/model.bin belongs to another user or can be changed by others');
    // A root-owned file is fine for anyone; one another user owns is not. Root's file stands in
    // for "another user" by telling the launcher root is some other uid (skipped where a hard
    // link to a root-owned file on this volume cannot be made).
    const u = setup({ root: '99998' });
    const other = join(u.app, 'Contents/Resources/other');
    mkdirSync(join(u.app, 'Contents/Resources'), { recursive: true });
    if (Bun.spawnSync(['/bin/ln', '/private/etc/hosts', other]).exitCode === 0) {
      try {
        expect(u.run().err).toContain('belongs to another user or can be changed by others');
        expect(setup().run().out.trim()).toBe('RAN --tray');
      } finally {
        rmSync(other);
      }
    }
  });

  test('refuses a symbolic link anywhere on the way, and a missing daemon', () => {
    for (const rel of ['', 'Contents', 'Contents/MacOS', 'Contents/MacOS/nodespaced']) {
      const t = setup();
      const p = rel ? join(t.app, rel) : t.app;
      renameSync(p, p + '.real');
      symlinkSync(p + '.real', p);
      const r = t.run();
      expect(r.status).toBe(0);
      expect(r.out).toBe('');
      expect(r.err).toContain('is a symbolic link');
    }
    const t = setup();
    renameSync(t.daemon, t.daemon + '.gone');
    const r = t.run();
    expect(r.out).toBe('');
    expect(r.err).toContain('is missing');
  });

  test('the caller\'s environment does not change what runs', () => {
    const t = setup();
    const evil = join(tmp('evil-'), 'env.sh');
    plainFile(evil, 'echo HIJACKED >&2\n');
    const r = t.run({ BASH_ENV: evil, ENV: evil, 'BASH_FUNC_refuse%%': '() { echo HIJACKED >&2; }', 'BASH_FUNC_check%%': '() { :; }', SHELLOPTS: 'xtrace' });
    expect(r.err).not.toContain('HIJACKED');
    expect(r.out.trim()).toBe('RAN --tray');
    // The same environment cannot wave through a bundle the launcher refuses.
    const u = setup({ me: '99999' });
    const s = u.run({ 'BASH_FUNC_check%%': '() { :; }', BASH_ENV: evil });
    expect(s.out).toBe('');
    expect(s.err).toContain('belongs to another user');
  });

  test('the name it starts the daemon under is the program the LaunchAgent names', () => {
    const plist = read(join(RES, 'app.nodespace.daemon.plist'));
    const program = plist.match(/<key>ProgramArguments<\/key>\s*<array>\s*<string>([^<]+)<\/string>/)![1];
    expect(read(LAUNCHER)).toContain(`exec -a ${program} "\${DAEMON}" "$@"`);
  });
});
