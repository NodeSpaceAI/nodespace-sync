// "Uninstall NodeSpace Sync" (ADR-084 section 6.1): scripts/uninstall-sync.sh. Run against a
// fixture root with shims for launchctl, security, pkgutil, sudo and id, so nothing real is
// stopped, removed or read: not the launchd job, not the keychain, not /Applications.
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { existsSync, mkdirSync } from 'fs';
import { join } from 'path';
import { SCRIPTS, cleanupAll, fakeMachO, onMac, plainFile, read, runFile, shims, tmp, writeInfoPlist } from './pkg-test-helpers';

setDefaultTimeout(30_000);
afterAll(cleanupAll);

const SCRIPT = join(SCRIPTS, 'uninstall-sync.sh');

// What `security dump-keychain` prints for the items of interest (attributes only).
const KEYCHAIN_DUMP = `keychain: "/Users/me/Library/Keychains/login.keychain-db"
class: "genp"
attributes:
    "acct"<blob>="user-1"
    "svce"<blob>="nodespace.tenant_acme"
class: "genp"
attributes:
    "acct"<blob>="user-1"
    "svce"<blob>="nodespace.tenant_beta_2"
class: "genp"
attributes:
    "acct"<blob>="user-2"
    "svce"<blob>="nodespace.tenant_acme"
class: "genp"
attributes:
    "acct"<blob>="token"
    "svce"<blob>="nodespace.dev-tools"
class: "genp"
attributes:
    "acct"<blob>="x"
    "svce"<blob>="com.example.other"
`;

interface Opts {
  app?: 'sync' | 'community' | 'none';
  receipt?: boolean;
  root?: boolean;       // run as root
  otherUser?: boolean;  // a second user on the Mac
}

function setup(o: Opts = {}) {
  const root = tmp('uni-');
  const me = join(root, 'Users/me');
  const other = join(root, 'Users/other');
  const log = join(root, 'calls.log');
  const receipt = join(root, 'receipt');
  plainFile(log, '');
  const app = join(root, 'Applications/NodeSpace.app');
  const appKind = o.app ?? 'sync';
  if (appKind !== 'none') {
    writeInfoPlist(app, { product: appKind });
    plainFile(join(app, 'Contents/Resources/uninstall-sync.sh'), '#!/bin/bash\n', 0o755);
  }
  fakeMachO(join(root, 'usr/local/bin/nodespaced'));
  fakeMachO(join(root, 'usr/local/bin/nodespace'));
  plainFile(join(root, 'Library/LaunchAgents/app.nodespace.daemon.plist'), '<plist/>');
  const homes = [me, ...(o.otherUser ? [other] : [])];
  for (const h of homes) {
    plainFile(join(h, 'Library/LaunchAgents/app.nodespace.daemon.plist'),
      '<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>/usr/local/bin/nodespaced</string></array></dict></plist>');
    fakeMachO(join(h, '.nodespace/bin/nodespaced'));
    fakeMachO(join(h, '.nodespace/bin/nodespace'));
    plainFile(join(h, '.nodespace/daemon.sock'), '');
    plainFile(join(h, '.nodespace/daemon.lock'), '');
    plainFile(join(h, '.nodespace/database/nodespace.db'), 'precious');
    plainFile(join(h, '.nodespace/databases.toml'), 'registry');
    plainFile(join(h, '.nodespace/models/m.gguf'), 'model');
  }
  if (o.receipt ?? true) plainFile(receipt, 'x');
  const kc = join(root, 'keychain.dump');
  plainFile(kc, KEYCHAIN_DUMP);
  const bin = shims({
    id: `case "$*" in "-u") echo ${o.root ? 0 : 501};; "-un") echo me;; "-u me") echo 501;; *) echo 501;; esac`,
    stat: `case "$*" in *"/dev/console"*) echo me;; *"-f %u"*) echo 501;; *) echo 501;; esac`,
    launchctl: `echo "launchctl $*" >> "${log}"; if [ "$1" = asuser ]; then shift 2; exec "$@"; fi; exit 0`,
    sudo: `echo "sudo $*" >> "${log}"; shift; shift; shift; exec "$@"`, // sudo -u <user> -H <cmd...>
    security: `echo "security $*" >> "${log}"
case "$1" in
  dump-keychain) cat "${kc}";;
  delete-generic-password) svc="$3"; f="${root}/deleted.$svc"; n=0; [ -f "$f" ] && n=$(cat "$f")
    case "$svc" in nodespace.tenant_acme) max=2;; *) max=1;; esac   # acme has two accounts, beta one
    if [ "$n" -ge "$max" ]; then exit 44; fi; echo $((n+1)) > "$f"; exit 0;;
esac`,
    pkgutil: `echo "pkgutil $*" >> "${log}"
case "$1" in
  --pkg-info) [ -f "${receipt}" ] && exit 0 || exit 1;;
  --forget) rm -f "${receipt}"; exit 0;;
esac`,
  });
  const env = { NS_TEST_ROOT: root, NS_TEST_BIN: bin, NS_TEST_USERS: homes.join('\n'), HOME: me, SUDO_USER: 'me' };
  return { root, me, other, log: () => read(log).split('\n').filter(Boolean), run: () => runFile(SCRIPT, env), app, receipt };
}

describe.skipIf(!onMac)('uninstall-sync.sh', () => {
  test('as an administrator: stops the job, clears every workspace\'s keychain item, removes the Sync pieces', () => {
    const t = setup({ root: true });
    const r = t.run();
    expect(r.status).toBe(0);
    // job stopped
    expect(t.log()).toContain('launchctl bootout gui/501/app.nodespace.daemon');
    // keychain: both tenants, every account, and nothing else
    const deleted = t.log().filter((c) => c.startsWith('security delete-generic-password'));
    const services = new Set(deleted.map((c) => c.split(' -s ')[1]));
    expect(services).toEqual(new Set(['nodespace.tenant_acme', 'nodespace.tenant_beta_2'])); // not dev-tools, not other apps
    expect(deleted.length).toBe(5); // acme: 2 accounts + the miss that ends the loop; beta: 1 + the miss
    expect(r.out).toContain('Cleared 3 saved sign-in(s)');
    // as the person, in their session
    expect(t.log().some((c) => c.startsWith('launchctl asuser 501'))).toBe(true);
    expect(t.log().some((c) => c.startsWith('sudo -u me'))).toBe(true);
    // removed
    expect(existsSync(join(t.root, 'Applications/NodeSpace.app'))).toBe(false);
    expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(false);
    expect(existsSync(join(t.root, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    expect(existsSync(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    expect(existsSync(join(t.me, '.nodespace/bin/nodespaced'))).toBe(false);
    expect(existsSync(join(t.me, '.nodespace/daemon.sock'))).toBe(false);
    expect(t.log()).toContain('pkgutil --forget com.nodespace.sync.pkg');
  });

  test('keeps core\'s CLI and ALL data under ~/.nodespace', () => {
    const t = setup({ root: true });
    t.run();
    expect(existsSync(join(t.root, 'usr/local/bin/nodespace'))).toBe(true);
    expect(read(join(t.me, '.nodespace/database/nodespace.db'))).toBe('precious');
    expect(read(join(t.me, '.nodespace/databases.toml'))).toBe('registry');
    expect(read(join(t.me, '.nodespace/models/m.gguf'))).toBe('model');
    expect(existsSync(join(t.me, '.nodespace/bin/nodespace'))).toBe(true); // the CLI copy stays too
  });

  test('handles every user on the Mac when run as an administrator', () => {
    const t = setup({ root: true, otherUser: true });
    t.run();
    expect(existsSync(join(t.other, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    expect(existsSync(join(t.other, '.nodespace/bin/nodespaced'))).toBe(false);
    expect(read(join(t.other, '.nodespace/database/nodespace.db'))).toBe('precious');
  });

  test('is idempotent: a second run succeeds and changes nothing more', () => {
    const t = setup({ root: true });
    expect(t.run().status).toBe(0);
    const before = t.log().length;
    const again = t.run();
    expect(again.status).toBe(3); // nothing of Sync is left: the distinct "nothing to remove" status
    expect(read(join(t.me, '.nodespace/database/nodespace.db'))).toBe('precious');
    // nothing of Sync is left to stop or forget the second time
    expect(t.log().slice(before).some((c) => c.includes('bootout') || c.includes('--forget'))).toBe(false);
  });

  test('removes the app only when it declares sync: over core nothing of the app, daemon or service is touched', () => {
    const t = setup({ root: true, app: 'community', receipt: false });
    const r = t.run();
    expect(r.status).toBe(3);
    expect(r.out).toContain('is not NodeSpace Sync');
    expect(r.out).toContain('nothing was removed');
    expect(existsSync(join(t.root, 'Applications/NodeSpace.app'))).toBe(true);
    expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(true);
    expect(existsSync(join(t.root, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(true);
    expect(t.log().some((c) => c.includes('bootout'))).toBe(false);
  });

  test('with no Sync app and no receipt it says nothing was removed, exits 3 and does not claim the usual closing lines', () => {
    const t = setup({ root: true, app: 'none', receipt: false });
    const r = t.run();
    expect(r.status).toBe(3);
    expect(r.out).toContain('There is no NodeSpace Sync on this Mac, so nothing was removed.');
    expect(r.out).not.toContain('go back to the free NodeSpace');
  });

  test('a run that removed something never exits 3 (with the receipt but no app, and with the app)', () => {
    expect(setup({ root: true, app: 'none', receipt: true }).run().status).toBe(0);
    expect(setup({ root: true }).run().status).toBe(0);
    expect(setup({ root: false }).run().status).toBe(1); // Sync found but left: still 1
  });

  test('with the receipt but the app already gone, it still finishes the job (a partial run is retried)', () => {
    const t = setup({ root: true, app: 'none', receipt: true });
    t.run();
    expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(false);
    expect(t.log()).toContain('pkgutil --forget com.nodespace.sync.pkg');
  });

  test('never removes a foreign per-user registration (one that runs another program)', () => {
    const t = setup({ root: true });
    plainFile(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'),
      '<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>/opt/other/tool</string></array></dict></plist>');
    t.run();
    expect(existsSync(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(true);
  });

  test('without administrator rights: does the user-level steps, leaves the machine-wide ones, says so, and fails', () => {
    const t = setup({ root: false });
    const r = t.run();
    expect(r.status).toBe(1);
    expect(r.err).toContain('not removed without administrator rights');
    expect(existsSync(join(t.root, 'Applications/NodeSpace.app'))).toBe(true);
    expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(true);
    expect(t.log().filter((c) => c.startsWith('security delete-generic-password')).length).toBeGreaterThan(0);
    expect(existsSync(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    expect(t.log().some((c) => c.startsWith('sudo') || c.startsWith('launchctl asuser'))).toBe(false);
  });

  test('says what stays and points to core\'s download', () => {
    const r = setup({ root: true }).run();
    expect(r.out).toContain('Your databases and everything else under ~/.nodespace stay on this Mac');
    expect(r.out).toContain('https://github.com/NodeSpaceAI/nodespace-core/releases/latest');
  });

  test('run from inside the app it removes, it finishes (it runs from a copy)', () => {
    const t = setup({ root: true });
    const inApp = join(t.app, 'Contents/Resources/uninstall-sync.sh');
    plainFile(inApp, read(SCRIPT), 0o755);
    const bin = shims({
      id: `case "$*" in "-u") echo 0;; "-un") echo me;; *) echo 501;; esac`,
      stat: 'echo me',
      launchctl: 'if [ "$1" = asuser ]; then shift 2; exec "$@"; fi; exit 0',
      sudo: 'shift; shift; shift; exec "$@"',
      security: 'exit 1',
      pkgutil: 'exit 1',
    });
    const r = runFile(inApp, { NS_TEST_ROOT: t.root, NS_TEST_BIN: bin, NS_TEST_USERS: t.me, HOME: t.me });
    expect(r.status).toBe(0);
    expect(r.out).toContain('Removed /Applications/NodeSpace.app');
    expect(existsSync(t.app)).toBe(false);
    expect(r.out).toContain('Your databases');
  });
});
