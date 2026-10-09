// The pre-install checks P1 to P4 (ADR-084 section 3.2) in scripts/pkg-resources/preinstall.
// The script runs as root before anything is written and must execute no installed binary, so
// these tests build a fixture "volume" whose app has executables that write a sentinel file if
// they are ever run, and shims for pgrep and launchctl (the real ones are never called).
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'fs';
import { join } from 'path';
import { RES, cleanupAll, lib, onMac, plainFile, read, runFile, shims, tmp, writeInfoPlist } from './pkg-test-helpers';

setDefaultTimeout(30_000);

// The pgrep pattern for P1 (an extended regular expression over the full command line).
const P1_PATTERN = '^/Applications/NodeSpace\\.app/Contents/MacOS/nodespace-(sync-)?app( |$)';
afterAll(cleanupAll);

const MSG = {
  p1: 'Quit NodeSpace, then run the installer again.',
  p2: 'Run `brew services stop nodespace-cli`, then run this installer again.',
  p3: 'NodeSpace was installed with Homebrew. Run `brew uninstall --cask nodespace` (without `--zap`), then run this installer again. Your databases stay on this Mac.',
};
const p4 = (base: string, installed: string) =>
  `This NodeSpace Sync is built on NodeSpace ${base}, and the NodeSpace on this Mac (${installed}) is newer. Install a NodeSpace Sync built on ${installed} or later.`;

interface Opts {
  app?: { product?: string | null; coreVersion?: string | null; version?: string } | false;
  running?: boolean;
  brewService?: boolean;
  cask?: boolean;
  base?: string;
}

function setup(o: Opts = {}) {
  const volume = tmp('vol-');
  const sentinel = join(volume, 'executable-was-run');
  if (o.app !== false) {
    const app = join(volume, 'Applications/NodeSpace.app');
    writeInfoPlist(app, o.app ?? { product: 'community', coreVersion: null, version: '0.3.4' });
    for (const n of ['NodeSpace', 'nodespaced']) {
      const f = join(app, 'Contents/MacOS', n);
      mkdirSync(join(app, 'Contents/MacOS'), { recursive: true });
      writeFileSync(f, `#!/bin/bash\ntouch "${sentinel}"\n`);
      chmodSync(f, 0o755);
    }
  }
  if (o.cask) plainFile(join(volume, 'opt/homebrew/Caskroom/nodespace/0.3.4/.metadata'), 'x');
  const log = join(volume, 'calls.log');
  plainFile(log, '');
  const bin = shims({
    pgrep: `echo "pgrep $*" >> "${log}"; ${o.running ? 'exit 0' : 'exit 1'}`,
    launchctl: `echo "launchctl $*" >> "${log}"; case "$1" in print) ${o.brewService ? 'exit 0' : 'exit 113'};; *) exit 0;; esac`,
    id: 'echo 501',
    stat: 'echo someuser',
  });
  const script = join(volume, 'preinstall');
  const r = lib(`ns_render_template "${join(RES, 'preinstall')}" "${script}" NODESPACE_CORE_VERSION=${o.base ?? '0.3.4'}`);
  expect(r.status).toBe(0);
  chmodSync(script, 0o755);
  const run = () => runFile(script, { NS_TEST_BIN: bin, NS_TEST_USER: 'someuser', USER: 'someuser' }, ['/tmp/pkg', '/', volume]);
  return { run, sentinel, calls: () => read(log).split('\n').filter(Boolean), volume };
}

describe.skipIf(!onMac)('preinstall', () => {
  test('passes over core when nothing is wrong, and stops the registered daemon before the swap', () => {
    const t = setup();
    const r = t.run();
    expect(r.status).toBe(0);
    expect(t.calls()).toContain('launchctl bootout gui/501/app.nodespace.daemon');
    expect(existsSync(t.sentinel)).toBe(false);
  });

  test('passes on a Mac without NodeSpace', () => {
    expect(setup({ app: false }).run().status).toBe(0);
  });

  test('P1: a running NodeSpace app stops the install, and the daemon is left alone', () => {
    const t = setup({ running: true });
    const r = t.run();
    expect(r.status).toBe(1);
    expect(r.err.trim()).toBe(MSG.p1);
    expect(t.calls().some((c) => c.includes('bootout'))).toBe(false);
  });

  test('P1 matches the app executable only (not the sidecar daemon)', () => {
    const t = setup({ running: true });
    t.run();
    expect(t.calls()[0]).toContain(`pgrep -f ${P1_PATTERN}`);
  });

  test('P1 pattern matches the real app executables of core and Sync, and nothing else in the bundle', () => {
    const re = new RegExp(P1_PATTERN);
    const syncBin = readFileSync(join(import.meta.dir, '..', 'app', 'Cargo.toml'), 'utf8').match(/\[\[bin\]\]\s*name\s*=\s*"([^"]+)"/)?.[1];
    expect(syncBin).toBe('nodespace-sync-app');
    const dir = '/Applications/NodeSpace.app/Contents/MacOS/';
    for (const exe of [syncBin!, 'nodespace-app']) {
      expect(re.test(`${dir}${exe}`)).toBe(true);
      expect(re.test(`${dir}${exe} --some-arg`)).toBe(true);
    }
    for (const side of ['nodespaced', 'nodespace', 'nodespace-skill-installer', 'NodeSpace', 'nodespace-app-helper']) {
      expect(re.test(`${dir}${side}`)).toBe(false);
    }
  });

  test('P2: the Homebrew formula service loaded for the user stops the install', () => {
    const t = setup({ brewService: true });
    const r = t.run();
    expect(r.status).toBe(1);
    expect(r.err.trim()).toBe(MSG.p2);
    expect(t.calls()).toContain('launchctl print gui/501/homebrew.mxcl.nodespace-cli');
    expect(t.calls().some((c) => c.includes('bootout'))).toBe(false);
  });

  test('P3: core\'s cask recorded by Homebrew stops the install', () => {
    const r = setup({ cask: true }).run();
    expect(r.status).toBe(1);
    expect(r.err.trim()).toBe(MSG.p3);
  });

  test('P3: an empty Caskroom directory does not', () => {
    const t = setup();
    mkdirSync(join(t.volume, 'opt/homebrew/Caskroom/nodespace'), { recursive: true });
    expect(t.run().status).toBe(0);
  });

  test('P4: a core newer than the base stops the install, with both versions in the message', () => {
    const r = setup({ app: { product: 'community', coreVersion: null, version: '0.3.5' }, base: '0.3.4' }).run();
    expect(r.status).toBe(1);
    expect(r.err.trim()).toBe(p4('0.3.4', '0.3.5'));
  });

  test('P4 compares numbers, not strings (0.10.0 is newer than 0.9.9)', () => {
    expect(setup({ app: { product: 'community', coreVersion: null, version: '0.10.0' }, base: '0.9.9' }).run().status).toBe(1);
    expect(setup({ app: { product: 'community', coreVersion: null, version: '0.9.9' }, base: '0.10.0' }).run().status).toBe(0);
  });

  test('P4: equal or older core passes', () => {
    expect(setup({ app: { product: 'community', coreVersion: null, version: '0.3.4' }, base: '0.3.4' }).run().status).toBe(0);
    expect(setup({ app: { product: 'community', coreVersion: null, version: '0.3.0' }, base: '0.3.4' }).run().status).toBe(0);
  });

  test('P4: an installed Sync app is compared by NodeSpaceCoreVersion, not its own version', () => {
    // A Sync 9.0.0 built on core 0.3.4 is not "newer core" than a package built on 0.3.4.
    const same = setup({ app: { product: 'sync', coreVersion: '0.3.4', version: '9.0.0' }, base: '0.3.4' }).run();
    expect(same.status).toBe(0);
    const newer = setup({ app: { product: 'sync', coreVersion: '0.4.0', version: '0.1.0' }, base: '0.3.4' }).run();
    expect(newer.status).toBe(1);
    expect(newer.err.trim()).toBe(p4('0.3.4', '0.4.0'));
  });

  test('P4: a version it cannot read is not compared (never blocks on an odd string)', () => {
    expect(setup({ app: { product: 'community', coreVersion: null, version: 'weird' } }).run().status).toBe(0);
  });

  test('executes nothing from the installed app (the sentinel executables never run)', () => {
    for (const o of [{}, { running: true }, { cask: true }, { app: { product: 'community', coreVersion: null, version: '9.9.9' } }] as Opts[]) {
      const t = setup(o);
      t.run();
      expect(existsSync(t.sentinel)).toBe(false);
    }
  });

  test('the base core version is a placeholder that the build fills, and a build with it left fails', () => {
    expect(read(join(RES, 'preinstall'))).toContain('__NODESPACE_CORE_VERSION__');
    const out = join(tmp(), 'preinstall');
    const r = lib(`ns_render_template "${join(RES, 'preinstall')}" "${out}" SOMETHING_ELSE=1`);
    expect(r.status).toBe(1);
    expect(r.err).toContain('__NODESPACE_CORE_VERSION__');
  });
});
