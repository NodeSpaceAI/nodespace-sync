// "Uninstall NodeSpace Sync" (ADR-084 section 6.1): scripts/uninstall-sync.sh. Run against a
// fixture root with shims for launchctl, security, pkgutil, sudo and id, so nothing real is
// stopped, removed or read: not the launchd job, not the keychain, not /Applications.
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { chmodSync, existsSync, lstatSync, mkdirSync, rmSync, symlinkSync, writeFileSync } from 'fs';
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
  forget?: 'fail' | 'noop'; // pkgutil --forget exits 1 / exits 0 but leaves the receipt
  noSystemDaemon?: boolean;
  noSystemPlist?: boolean;
  keychain?: 'stuck' | 'dumpfails'; // delete fails and the item stays / the listing fails
  noUserPieces?: boolean; // no per-user daemon binary or registration
  links?: boolean;        // the current layout: nodespaced is the launcher, nodespace a symlink into the bundle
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
    fakeMachO(join(app, 'Contents/MacOS/nodespace')); // the bundled CLI that earlier app versions copied into ~/.nodespace/bin
  }
  mkdirSync(join(root, 'usr/local/bin'), { recursive: true });
  // The uninstaller where the package installs it, outside the bundle.
  plainFile(join(root, 'Library/Application Support/NodeSpace/uninstall-sync.sh'), '#!/bin/bash\n', 0o755);
  if (o.links) {
    fakeMachO(join(app, 'Contents/MacOS/nodespaced'));
    plainFile(join(root, 'usr/local/bin/nodespaced'), read(join(SCRIPTS, 'pkg-resources/nodespaced-launcher')), 0o755);
    symlinkSync('../../../Applications/NodeSpace.app/Contents/MacOS/nodespace', join(root, 'usr/local/bin/nodespace'));
  } else {
    // An earlier layout: plain copies (or core's own CLI) in /usr/local/bin.
    if (!o.noSystemDaemon) fakeMachO(join(root, 'usr/local/bin/nodespaced'));
    fakeMachO(join(root, 'usr/local/bin/nodespace'));
  }
  if (appKind !== 'none') {
    // What the package adds beside the CLI: symlinks into the bundle, for `nodespace skill ...`.
    symlinkSync('../../../Applications/NodeSpace.app/Contents/MacOS/nodespace-skill-installer', join(root, 'usr/local/bin/nodespace-skill-installer'));
    symlinkSync('../../../Applications/NodeSpace.app/Contents/Resources/resources/skill', join(root, 'usr/local/bin/skill'));
  }
  if (!o.noSystemPlist) plainFile(join(root, 'Library/LaunchAgents/app.nodespace.daemon.plist'),
    '<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>/usr/local/bin/nodespaced</string></array></dict></plist>');
  const homes = [me, ...(o.otherUser ? [other] : [])];
  for (const h of homes) {
    if (!o.noUserPieces) plainFile(join(h, 'Library/LaunchAgents/app.nodespace.daemon.plist'),
      '<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>/usr/local/bin/nodespaced</string></array></dict></plist>');
    if (!o.noUserPieces) fakeMachO(join(h, '.nodespace/bin/nodespaced'));
    fakeMachO(join(h, '.nodespace/bin/nodespace')); // a copy an earlier app version made (current versions no longer do)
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
  dump-keychain) ${o.keychain === 'dumpfails' ? 'exit 1' : `cat "${kc}"`};;
  find-generic-password) svc="$3"; f="${root}/deleted.$svc"; n=0; [ -f "$f" ] && n=$(cat "$f")
    case "$svc" in nodespace.tenant_acme) max=2;; *) max=1;; esac
    if [ "$n" -ge "$max" ]; then exit 44; fi; exit 0;;
  delete-generic-password) ${o.keychain === 'stuck' ? 'exit 1' : ':'}; svc="$3"; f="${root}/deleted.$svc"; n=0; [ -f "$f" ] && n=$(cat "$f")
    case "$svc" in nodespace.tenant_acme) max=2;; *) max=1;; esac   # acme has two accounts, beta one
    if [ "$n" -ge "$max" ]; then exit 44; fi; echo $((n+1)) > "$f"; exit 0;;
esac`,
    pkgutil: `echo "pkgutil $*" >> "${log}"
case "$1" in
  --pkg-info) [ -f "${receipt}" ] && exit 0 || exit 1;;
  --forget) ${o.forget === 'fail' ? 'exit 1' : o.forget === 'noop' ? 'exit 0' : `rm -f "${receipt}"; exit 0`};;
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

  test('removes the skill symlinks the package added beside the CLI, and keeps the CLI', () => {
    const t = setup({ root: true });
    t.run();
    for (const n of ['nodespace-skill-installer', 'skill']) {
      const p = join(t.root, 'usr/local/bin', n);
      expect(() => lstatSync(p)).toThrow(); // gone, not merely dangling
    }
    expect(existsSync(join(t.root, 'usr/local/bin/nodespace'))).toBe(true);
  });

  test('the current layout: removes the daemon launcher and the CLI symlinks into the bundle, gone and not left dangling', () => {
    const t = setup({ root: true, links: true });
    const r = t.run();
    expect(r.status).toBe(0);
    for (const n of ['nodespaced', 'nodespace', 'nodespace-skill-installer', 'skill']) {
      expect(() => lstatSync(join(t.root, 'usr/local/bin', n))).toThrow();
    }
    expect(read(join(t.me, '.nodespace/database/nodespace.db'))).toBe('precious');
  });

  test('the current layout without administrator rights names the daemon launcher it left', () => {
    const t = setup({ links: true });
    const r = t.run();
    expect(r.status).toBe(1);
    expect(r.err).toContain('/usr/local/bin/nodespaced');
    expect(lstatSync(join(t.root, 'usr/local/bin/nodespace')).isSymbolicLink()).toBe(true);
  });

  test('never removes a real skill directory or installer that is not the package\'s symlink', () => {
    const t = setup({ root: true, app: 'none', receipt: true });
    for (const n of ['nodespace-skill-installer', 'skill']) rmSync(join(t.root, 'usr/local/bin', n), { force: true });
    fakeMachO(join(t.root, 'usr/local/bin/nodespace-skill-installer'));
    plainFile(join(t.root, 'usr/local/bin/skill/SKILL.md'), '# core install\n');
    t.run();
    expect(existsSync(join(t.root, 'usr/local/bin/nodespace-skill-installer'))).toBe(true);
    expect(existsSync(join(t.root, 'usr/local/bin/skill/SKILL.md'))).toBe(true);
  });

  test('never removes a symlink of that name that points somewhere else', () => {
    const t = setup({ root: true });
    for (const n of ['nodespace-skill-installer', 'skill']) {
      rmSync(join(t.root, 'usr/local/bin', n), { force: true });
      symlinkSync(`/opt/elsewhere/${n}`, join(t.root, 'usr/local/bin', n));
    }
    t.run();
    for (const n of ['nodespace-skill-installer', 'skill']) expect(lstatSync(join(t.root, 'usr/local/bin', n)).isSymbolicLink()).toBe(true);
  });

  test('keeps core\'s CLI and ALL data under ~/.nodespace', () => {
    const t = setup({ root: true });
    t.run();
    expect(existsSync(join(t.root, 'usr/local/bin/nodespace'))).toBe(true);
    expect(read(join(t.me, '.nodespace/database/nodespace.db'))).toBe('precious');
    expect(read(join(t.me, '.nodespace/databases.toml'))).toBe('registry');
    expect(read(join(t.me, '.nodespace/models/m.gguf'))).toBe('model');
  });

  test('removes the CLI copy an earlier app version made (identical to the bundled one) and keeps any other CLI in ~/.nodespace/bin', () => {
    const t = setup({ root: true, otherUser: true });
    writeFileSync(join(t.other, '.nodespace/bin/nodespace'), 'a different CLI version, not a copy this app made');
    t.run();
    expect(existsSync(join(t.me, '.nodespace/bin/nodespace'))).toBe(false);
    expect(existsSync(join(t.other, '.nodespace/bin/nodespace'))).toBe(true);
    expect(existsSync(join(t.root, 'usr/local/bin/nodespace'))).toBe(true); // core's own CLI is never touched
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
    const t = setup({ root: true, app: 'none', receipt: false, noSystemDaemon: true, noSystemPlist: true, noUserPieces: true });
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

  test('run from where the package installs it, it removes itself and its directory and finishes', () => {
    const t = setup({ root: true, links: true });
    const self = join(t.root, 'Library/Application Support/NodeSpace/uninstall-sync.sh');
    plainFile(self, read(SCRIPT), 0o755);
    plainFile(join(t.root, 'Library/Application Support/NodeSpace/install-stamp'), 'stamp\n');
    plainFile(join(t.root, 'Library/Application Support/NodeSpace/install-update.sh'), '#!/bin/bash\n', 0o755);
    const bin = shims({
      id: `case "$*" in "-u") echo 0;; "-un") echo me;; *) echo 501;; esac`,
      stat: 'echo me',
      launchctl: 'if [ "$1" = asuser ]; then shift 2; exec "$@"; fi; exit 0',
      sudo: 'shift; shift; shift; exec "$@"',
      security: 'case "$1" in dump-keychain) exit 0;; *) exit 44;; esac',
      pkgutil: 'exit 1',
    });
    const r = runFile(self, { NS_TEST_ROOT: t.root, NS_TEST_BIN: bin, NS_TEST_USERS: t.me, HOME: t.me });
    expect(r.status).toBe(0);
    expect(r.out).toContain('Removed /Applications/NodeSpace.app');
    expect(r.out).toContain('Removed /Library/Application Support/NodeSpace/uninstall-sync.sh');
    expect(existsSync(t.app)).toBe(false);
    expect(existsSync(join(t.root, 'Library/Application Support/NodeSpace'))).toBe(false);
    expect(r.out).toContain('Your databases');
  });

  test('without administrator rights it leaves itself in place', () => {
    const t = setup({ links: true });
    t.run();
    expect(existsSync(join(t.root, 'Library/Application Support/NodeSpace/uninstall-sync.sh'))).toBe(true);
  });

  test('never tells anyone to run a copy inside the bundle as root', () => {
    expect(read(SCRIPT)).not.toContain('sudo /Applications/');
    expect(read(SCRIPT)).toContain('sudo "/Library/Application Support/NodeSpace/uninstall-sync.sh"');
  });

  // --- failures and leftovers must never read as a removal (exit 1, the step named) ---

  /** Makes `dir` unwritable so that removing anything inside it fails; returns the undo. */
  function lock(dir: string): () => void {
    if (process.getuid?.() === 0) throw new Error('the failure tests need a non-root test run (root ignores directory permissions)');
    chmodSync(dir, 0o555);
    return () => chmodSync(dir, 0o755);
  }

  test('a failed removal of the app bundle exits 1 and names the step', () => {
    const t = setup({ root: true });
    const undo = lock(join(t.root, 'Applications'));
    try {
      const r = t.run();
      expect(r.status).toBe(1);
      expect(r.err).toContain('could not remove /Applications/NodeSpace.app');
      expect(r.err).toContain('left on this Mac');
      expect(r.err).toContain('NOT completely removed');
      expect(r.out).not.toContain('Removed /Applications/NodeSpace.app');
      expect(r.out).not.toContain('go back to the free NodeSpace');
      expect(existsSync(t.app)).toBe(true);
    } finally { undo(); }
  });

  test('a failed pkgutil --forget exits 1 and names the step', () => {
    const t = setup({ root: true, forget: 'fail' });
    const r = t.run();
    expect(r.status).toBe(1);
    expect(r.err).toContain('could not forget the package receipt com.nodespace.sync.pkg');
    expect(r.err).toContain('the package receipt');
    expect(existsSync(t.receipt)).toBe(true);
  });

  test('a forget that reports success but leaves the receipt still exits 1', () => {
    const t = setup({ root: true, forget: 'noop' });
    const r = t.run();
    expect(r.status).toBe(1);
    expect(r.err).toContain('could not forget the package receipt');
  });

  test('a failed removal of the system daemon binary or registration exits 1 and names it', () => {
    const t = setup({ root: true });
    const undo1 = lock(join(t.root, 'usr/local/bin'));
    const undo2 = lock(join(t.root, 'Library/LaunchAgents'));
    try {
      const r = t.run();
      expect(r.status).toBe(1);
      expect(r.err).toContain('could not remove /usr/local/bin/nodespaced');
      expect(r.err).toContain('could not remove /Library/LaunchAgents/app.nodespace.daemon.plist');
    } finally { undo1(); undo2(); }
  });

  test('a failed removal of a user\'s daemon binary or registration exits 1 and names it', () => {
    const t = setup({ root: true });
    const undo1 = lock(join(t.me, '.nodespace/bin'));
    const undo2 = lock(join(t.me, 'Library/LaunchAgents'));
    try {
      const r = t.run();
      expect(r.status).toBe(1);
      expect(r.err).toContain(`could not remove ${t.me}/.nodespace/bin/nodespaced`);
      expect(r.err).toContain(`could not remove ${t.me}/Library/LaunchAgents/app.nodespace.daemon.plist`);
    } finally { undo1(); undo2(); }
  });

  test('with the app moved to the Trash and the receipt forgotten, the leftover daemon and registration are removed, not "nothing to remove"', () => {
    const t = setup({ root: true, app: 'none', receipt: false });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(r.out).not.toContain('nothing was removed');
    expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(false);
    expect(existsSync(join(t.root, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    expect(existsSync(join(t.me, '.nodespace/bin/nodespaced'))).toBe(false);
    expect(existsSync(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    expect(existsSync(join(t.root, 'usr/local/bin/nodespace'))).toBe(true);
  });

  test('each lone leftover (system daemon, system registration, user daemon, user registration) is Sync and is removed', () => {
    const only = (keep: 'sd' | 'sp' | 'ud' | 'up') => setup({
      root: true, app: 'none', receipt: false,
      noSystemDaemon: keep !== 'sd', noSystemPlist: keep !== 'sp', noUserPieces: keep !== 'ud' && keep !== 'up',
    });
    for (const keep of ['sd', 'sp'] as const) {
      const t = only(keep);
      expect(t.run().status).toBe(0);
      expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(false);
      expect(existsSync(join(t.root, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    }
    for (const keep of ['ud', 'up'] as const) {
      const t = only(keep);
      expect(t.run().status).toBe(0);
      expect(existsSync(join(t.me, '.nodespace/bin/nodespaced'))).toBe(false);
      expect(existsSync(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(false);
    }
  });

  test('"nothing to remove" (exit 3) only when no app, receipt, daemon binary or registration exists', () => {
    const t = setup({ root: true, app: 'none', receipt: false, noSystemDaemon: true, noSystemPlist: true, noUserPieces: true });
    const r = t.run();
    expect(r.status).toBe(3);
    expect(r.out).toContain('nothing was removed');
  });

  test('a user registration that runs another program is not Sync: it neither counts nor is removed', () => {
    const t = setup({ root: true, app: 'none', receipt: false, noSystemDaemon: true, noSystemPlist: true, noUserPieces: true });
    plainFile(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'),
      '<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>/opt/other/tool</string></array></dict></plist>');
    expect(t.run().status).toBe(3);
    expect(existsSync(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(true);
  });

  test('without administrator rights, a leftover found only as the machine-wide daemon still exits 1 naming it', () => {
    const t = setup({ root: false, app: 'none', receipt: false, noSystemPlist: true });
    const r = t.run();
    expect(r.status).toBe(1);
    expect(r.err).toContain('/usr/local/bin/nodespaced');
    expect(r.err).toContain('not removed without administrator rights');
  });

  test('a clean run prints no failure lines', () => {
    const r = setup({ root: true }).run();
    expect(r.status).toBe(0);
    expect(r.err).not.toContain('could not');
    expect(r.err).not.toContain('NOT completely removed');
  });

  test('a stale Sync receipt over core\'s app only forgets the receipt: core\'s daemon, registration and runtime files stay', () => {
    const t = setup({ root: true, app: 'community', receipt: true });
    const r = t.run();
    expect(r.status).toBe(0);
    expect(t.log()).toContain('pkgutil --forget com.nodespace.sync.pkg');
    expect(existsSync(t.app)).toBe(true);
    expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(true);
    expect(existsSync(join(t.root, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(true);
    expect(existsSync(join(t.me, '.nodespace/bin/nodespaced'))).toBe(true);
    expect(existsSync(join(t.me, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(true);
    expect(existsSync(join(t.me, '.nodespace/daemon.sock'))).toBe(true);
    expect(t.log().some((c) => c.includes('bootout'))).toBe(false);
  });

  test('core\'s app with leftover daemon pieces and no receipt is exit 3 and untouched (also non-root)', () => {
    for (const root of [true, false]) {
      const t = setup({ root, app: 'community', receipt: false });
      expect(t.run().status).toBe(3);
      expect(existsSync(join(t.root, 'usr/local/bin/nodespaced'))).toBe(true);
      expect(existsSync(join(t.me, '.nodespace/bin/nodespaced'))).toBe(true);
      expect(t.log().some((c) => c.startsWith('security delete'))).toBe(false); // keychain untouched too
    }
  });

  test('a keychain item that cannot be deleted exits 1 and names the service', () => {
    const r = setup({ root: true, keychain: 'stuck' }).run();
    expect(r.status).toBe(1);
    expect(r.err).toContain('could not clear the saved sign-ins of nodespace.tenant_acme from the keychain');
  });

  test('a keychain listing that fails exits 1 and names the step', () => {
    const r = setup({ root: true, keychain: 'dumpfails' }).run();
    expect(r.status).toBe(1);
    expect(r.err).toContain('could not list the saved sign-ins in the keychain');
  });

  test('a registration that runs a program elsewhere (not Sync\'s daemon path) is not removed, as a user or system one', () => {
    const t = setup({ root: true });
    const other = '<?xml version="1.0"?><plist version="1.0"><dict><key>ProgramArguments</key><array><string>/opt/other/nodespaced</string></array></dict></plist>';
    plainFile(join(t.root, 'Library/LaunchAgents/app.nodespace.daemon.plist'), other);
    t.run();
    expect(existsSync(join(t.root, 'Library/LaunchAgents/app.nodespace.daemon.plist'))).toBe(true);
  });
});
