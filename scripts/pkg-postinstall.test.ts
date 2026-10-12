// The post-install steps Q1 to Q5 (ADR-084 section 3.2) in scripts/pkg-resources/postinstall,
// run against a fixture volume with launchctl shimmed (the real launchctl is never called).
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { chmodSync, existsSync, mkdirSync } from 'fs';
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
}

function setup(o: Opts = {}) {
  const volume = tmp('vol-');
  const home = join(volume, 'Users/someuser');
  mkdirSync(home, { recursive: true });
  writeInfoPlist(join(volume, 'Applications/NodeSpace.app'), { product: o.product === undefined ? 'sync' : o.product });
  fakeMachO(join(volume, 'usr/local/bin/nodespaced'));
  fakeMachO(join(volume, 'usr/local/bin/nodespace'));
  chmodSync(join(volume, 'usr/local/bin/nodespaced'), 0o644); // the script must fix the mode
  if (o.userPlistProgram) {
    plainFile(
      join(home, 'Library/LaunchAgents/app.nodespace.daemon.plist'),
      `<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>${o.userPlistProgram}</string></array></dict></plist>`,
    );
  }
  plainFile(join(home, '.nodespace/database/nodespace.db'), 'data');
  const log = join(volume, 'calls.log');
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
    id: 'echo 501',
    stat: 'echo someuser',
    chown: 'exit 0',
  });
  const run = () =>
    runFile(POST, { NS_TEST_BIN: bin, NS_TEST_USER: 'someuser', USER: 'someuser', NS_TEST_USER_HOME: home, NS_TEST_SLEEP: '0' }, ['/tmp/pkg', '/', volume]);
  return { run, volume, home, calls: () => read(log).split('\n').filter(Boolean) };
}

describe.skipIf(!onMac)('postinstall', () => {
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

  test('fixes the mode of the installed daemon', () => {
    const t = setup();
    t.run();
    expect(Bun.spawnSync(['/usr/bin/stat', '-f', '%Lp', join(t.volume, 'usr/local/bin/nodespaced')]).stdout.toString().trim()).toBe('755');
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
