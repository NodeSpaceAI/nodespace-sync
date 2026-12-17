// scripts/build-sync-pkg.sh end to end, without Apple credentials: --dry-run assembles the
// payload and runs every check on a fixture bundle, and a signing-mode run uses shims for
// codesign (and strips productbuild's --sign) to prove every executable is signed and that an
// unsigned one fails the build. The fixture bundle's executables are a real tiny arm64 Mach-O
// that answers `--edition` with `sync` (needs the Xcode command line tools; otherwise skipped).
// Nothing is installed; the packages are only expanded into temporary directories.
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { chmodSync, existsSync, lstatSync, readFileSync, readdirSync, readlinkSync, realpathSync, statSync } from 'fs';
import { join } from 'path';
import { RES, SCRIPTS, REPO, SYNC_VERSION, cleanupAll, editionBinary, makeSyncApp, onMac, plainFile, read, runFile, shims, tmp, writeInfoPlist } from './pkg-test-helpers';

setDefaultTimeout(60_000);
afterAll(cleanupAll);

const BUILD = join(SCRIPTS, 'build-sync-pkg.sh');
const CONFIG = { SYNC_SUPABASE_URL: 'https://abcdef.supabase.co', SYNC_ANON_KEY: 'sb_publishable_test_key' };
const bin = onMac ? editionBinary() : null;
const can = onMac && bin !== null;

function build(args: string[], env: Record<string, string> = {}, appOpts = {}, withApp = true) {
  const root = tmp('bld-');
  const app = withApp ? makeSyncApp(root, bin!, appOpts) : join(root, 'missing', 'NodeSpace.app');
  const out = join(root, 'out');
  const r = runFile(
    BUILD,
    { SYNC_APP: app, PKG_BUILD_DIR: join(root, 'b'), PKG_OUTPUT_DIR: out, ...CONFIG, ...env },
    args,
  );
  const pkgs = existsSync(out) ? readdirSync(out).filter((f) => f.endsWith('.pkg')) : [];
  return { r, root, app, out, pkgs, pkg: pkgs[0] ? join(out, pkgs[0]) : '' };
}

const plutil = (file: string, key: string) =>
  Bun.spawnSync(['/usr/bin/plutil', '-extract', key, 'raw', '-o', '-', file]).stdout.toString().trim();

describe.skipIf(!can)('--dry-run', () => {
  const d = build(['--dry-run']);
  const dir = tmp('exp-');
  const expanded = join(dir, 'x');
  if (can && d.pkg) Bun.spawnSync(['/usr/sbin/pkgutil', '--expand-full', d.pkg, expanded]);
  const component = join(expanded, 'NodeSpace-Sync-component.pkg');

  test('succeeds without Apple credentials and names the result UNSIGNED', () => {
    expect(d.r.status).toBe(0);
    expect(d.pkgs).toEqual([`NodeSpace-Sync_${SYNC_VERSION}_aarch64-apple-darwin.UNSIGNED.pkg`]);
    expect(d.r.out).toContain('DRY RUN');
    expect(d.r.out).toContain('would be signed');
  });

  test('lists every executable it would sign, the Contents/MacOS sidecars included', () => {
    for (const p of ['/Contents/MacOS/nodespaced', '/Contents/MacOS/nodespace', '/Contents/MacOS/nodespace-sync-app', '/Contents/MacOS/nodespace-update-helper']) {
      expect(d.r.out).toContain(p);
    }
    // /usr/local/bin holds the launcher (a script) and symlinks: nothing of its own to sign.
    expect(d.r.out).not.toContain('/usr/local/bin/');
  });

  test('the package is not signed, and only the dry run produces that', () => {
    const sig = Bun.spawnSync(['/usr/sbin/pkgutil', '--check-signature', d.pkg]);
    expect(sig.stdout.toString() + sig.stderr.toString()).toContain('no signature');
  });

  test('the payload plist carries the three variables and the shared label', () => {
    const plist = join(component, 'Payload/Library/LaunchAgents/app.nodespace.daemon.plist');
    expect(plutil(plist, 'EnvironmentVariables.NODESPACED_SYNC_SUPABASE_URL')).toBe(CONFIG.SYNC_SUPABASE_URL);
    expect(plutil(plist, 'EnvironmentVariables.NODESPACED_SYNC_ANON_KEY')).toBe(CONFIG.SYNC_ANON_KEY);
    expect(plutil(plist, 'EnvironmentVariables.NODESPACED_SYNC_HOST')).toBe('sync.nodespace.ai');
    expect(plutil(plist, 'Label')).toBe('app.nodespace.daemon');
    // The program is the launcher script: the login item is attributed to the app.
    expect(plutil(plist, 'AssociatedBundleIdentifiers.0')).toBe('com.nodespace.desktop');
    expect(read(plist)).not.toMatch(/__[A-Z][A-Z0-9_]*__/);
  });

  test('the payload has the app, the launcher, the CLI link, and the uninstaller outside the bundle', () => {
    const p = join(component, 'Payload');
    for (const f of ['Applications/NodeSpace.app/Contents/Info.plist', 'usr/local/bin/nodespaced', 'usr/local/bin/nodespace', 'Library/Application Support/NodeSpace/uninstall-sync.sh']) {
      expect(existsSync(join(p, f))).toBe(true);
    }
    expect(statSync(join(p, 'Library/Application Support/NodeSpace/uninstall-sync.sh')).mode & 0o111).not.toBe(0);
    expect(read(join(p, 'Library/Application Support/NodeSpace/uninstall-sync.sh'))).toBe(read(join(REPO, 'scripts/uninstall-sync.sh')));
    // What the updater runs as root sits beside it, never in the bundle.
    // A dry run without a team builds in none, so its step installs nothing.
    const step = read(join(p, 'Library/Application Support/NodeSpace/install-update.sh'));
    expect(step).toBe(read(join(REPO, 'scripts/pkg-resources/install-update')).replace("TEAM='__NODESPACE_TEAM_ID__'", "TEAM=''"));
    expect(existsSync(join(p, 'Applications/NodeSpace.app/Contents/Resources/install-update.sh'))).toBe(false);
    // Nothing the app runs as administrator is in the bundle the person will own.
    expect(existsSync(join(p, 'Applications/NodeSpace.app/Contents/Resources/uninstall-sync.sh'))).toBe(false);
    expect(plutil(join(p, 'Applications/NodeSpace.app/Contents/Info.plist'), 'NodeSpaceProduct')).toBe('sync');
  });

  test('the payload stamps everything the package puts outside the bundle: the scripts, and each entry with its mode, owner and content', () => {
    const p = join(component, 'Payload');
    const stamp = read(join(p, 'Library/Application Support/NodeSpace/install-stamp'));
    const lines = stamp.trimEnd().split('\n');
    expect([...lines].sort()).toEqual(lines);
    const scripts = join(component, 'Scripts');
    const sha = (f: string) => Bun.spawnSync(['/usr/bin/shasum', '-a', '256', f]).stdout.toString().split(' ')[0];
    expect(lines.filter((l) => l.startsWith('script\t'))).toEqual(
      ['postinstall', 'preinstall'].map((n) => `script\t${n}\t${sha(join(scripts, n))}`),
    );
    // Every entry of the package's own bill of materials outside the app, and nothing else.
    const bom = Bun.spawnSync(['/usr/bin/lsbom', '-p', 'fmugl', join(component, 'Bom')]).stdout.toString();
    const want = bom
      .split('\n')
      .filter(Boolean)
      .map((l) => l.split('\t'))
      .map(([f, m, u, g, link]) => [f.replace(/^\.\//, ''), m, u, g, link] as const)
      .filter(([f]) => !/(^|\/)\._/.test(f))
      .filter(([f]) => f !== '.' && f !== 'Applications/NodeSpace.app' && !f.startsWith('Applications/NodeSpace.app/') && f !== 'Library/Application Support/NodeSpace/install-stamp')
      .map(([f, m, u, g, link]) => {
        const content = m.startsWith('4') ? 'dir' : m.startsWith('12') ? `link:${link}` : `sha256:${sha(join(p, f))}`;
        return `entry\t${f}\t${m}\t${u}\t${g}\t${content}`;
      })
      .sort();
    expect(lines.filter((l) => l.startsWith('entry\t'))).toEqual(want);
    for (const f of ['usr/local/bin/nodespaced', 'usr/local/bin/nodespace', 'Library/LaunchAgents/app.nodespace.daemon.plist', 'Library/Application Support/NodeSpace/uninstall-sync.sh', 'Library/Application Support/NodeSpace/install-update.sh', 'Library/Application Support/NodeSpace']) {
      expect(lines.some((l) => l.startsWith(`entry\t${f}\t`))).toBe(true);
    }
    expect(lines.find((l) => l.startsWith('entry\tusr/local/bin/nodespaced\t'))).toBe(
      `entry\tusr/local/bin/nodespaced\t100755\t0\t0\tsha256:${sha(join(REPO, 'scripts/pkg-resources/nodespaced-launcher'))}`,
    );
    expect(lines.find((l) => l.startsWith('entry\tusr/local/bin/nodespace\t'))).toBe(
      'entry\tusr/local/bin/nodespace\t120755\t0\t0\tlink:../../../Applications/NodeSpace.app/Contents/MacOS/nodespace',
    );
    // The working copies the stamp was made from are gone.
    expect(readdirSync(join(d.root, 'b')).filter((f) => f.startsWith('outside'))).toEqual([]);
  });

  test('a release with another configuration has another stamp: only the rendered plist differs', () => {
    const other = build(['--dry-run'], { SYNC_HOST: 'sync.example.org' });
    expect(other.r.status).toBe(0);
    const x = join(tmp('exp2-'), 'x');
    Bun.spawnSync(['/usr/sbin/pkgutil', '--expand-full', other.pkg, x]);
    const stampOf = (c: string) => read(join(c, 'Payload/Library/Application Support/NodeSpace/install-stamp')).trimEnd().split('\n');
    const a = stampOf(component);
    const b = stampOf(join(x, 'NodeSpace-Sync-component.pkg'));
    const changed = a.filter((l) => !b.includes(l)).map((l) => l.split('\t')[1]);
    expect(changed).toEqual(['Library/LaunchAgents/app.nodespace.daemon.plist']);
  });

  test('the package installs the launcher and the uninstaller root-owned and writable by root only', () => {
    // What Installer writes: the owners and modes recorded in the package's bill of materials.
    const bom = Bun.spawnSync(['/usr/bin/lsbom', '-p', 'fMUG', join(component, 'Bom')]).stdout.toString();
    // Each line: path, mode, owner, group (tab-separated; lsbom pads the mode).
    const entry = (path: string) => bom.split('\n').map((l) => l.split('\t').map((f) => f.trim())).find((f) => f[0] === `./${path}`)?.slice(1);
    for (const path of ['usr/local/bin/nodespaced', 'Library/Application Support/NodeSpace/uninstall-sync.sh', 'Library/Application Support/NodeSpace/install-update.sh']) {
      expect(entry(path)).toEqual(['-rwxr-xr-x', 'root', 'wheel']);
    }
    for (const dir of ['Library', 'Library/Application Support', 'Library/Application Support/NodeSpace']) {
      const [mode, owner] = entry(dir) ?? [];
      expect([mode, owner]).toEqual(['drwxr-xr-x', 'root']);
    }
  });

  test('/usr/local/bin holds the daemon launcher, the CLI and the skill tools as symlinks into the bundle, and nothing else', () => {
    const p = join(component, 'Payload');
    const binDir = join(p, 'usr/local/bin');
    const app = join(p, 'Applications/NodeSpace.app');
    expect(readdirSync(binDir).sort()).toEqual(['nodespace', 'nodespace-skill-installer', 'nodespaced', 'skill']);
    // The daemon: the launcher, the same bytes in every release, not a link a bundle owner controls.
    expect(lstatSync(join(binDir, 'nodespaced')).isFile()).toBe(true);
    expect(read(join(binDir, 'nodespaced'))).toBe(read(join(REPO, 'scripts/pkg-resources/nodespaced-launcher')));
    expect(statSync(join(binDir, 'nodespaced')).mode & 0o777).toBe(0o755);
    for (const [name, target] of [
      ['nodespace', 'Contents/MacOS/nodespace'],
      ['nodespace-skill-installer', 'Contents/MacOS/nodespace-skill-installer'],
      ['skill', 'Contents/Resources/resources/skill'],
    ]) {
      expect(lstatSync(join(binDir, name)).isSymbolicLink()).toBe(true);
      // Relative, so it resolves under any install root and never names a build machine.
      expect(readlinkSync(join(binDir, name))).toBe(`../../../Applications/NodeSpace.app/${target}`);
      expect(realpathSync(join(binDir, name))).toBe(realpathSync(join(app, target)));
    }
    // What core's CLI checks: the sidecar exists, and skill/SKILL.md exists, both beside the CLI.
    expect(existsSync(join(binDir, 'nodespace-skill-installer'))).toBe(true);
    expect(existsSync(join(binDir, 'skill', 'SKILL.md'))).toBe(true);
  });

  test('nothing is added to Contents/MacOS of the signed app for it', () => {
    const macos = join(component, 'Payload/Applications/NodeSpace.app/Contents/MacOS');
    expect(readdirSync(macos).sort()).toEqual(['nodespace', 'nodespace-skill-installer', 'nodespace-sync-app', 'nodespace-update-helper', 'nodespaced']);
    for (const f of readdirSync(macos)) expect(lstatSync(join(macos, f)).isSymbolicLink()).toBe(false);
  });

  test('the install scripts are in the package, with the core version filled in and no placeholder left', () => {
    const pre = read(join(component, 'Scripts/preinstall'));
    expect(pre).toContain('BASE_CORE_VERSION="0.3.4"');
    expect(pre).not.toMatch(/__[A-Z][A-Z0-9_]*__/);
    expect(read(join(component, 'Scripts/postinstall'))).toContain('EXPECTED_PRODUCT="sync"');
    for (const s of ['preinstall', 'postinstall']) expect(statSync(join(component, 'Scripts', s)).mode & 0o100).not.toBe(0);
  });

  test('the component declares BundleIsRelocatable=false and BundleIsVersionChecked=false, and the identifier', () => {
    const info = read(join(component, 'PackageInfo'));
    expect(info).toContain('identifier="com.nodespace.sync.pkg"');
    expect(info).toContain(`version="${SYNC_VERSION}"`);
    const comp = read(join(RES, 'component.plist'));
    expect(comp).toMatch(/<key>BundleIsRelocatable<\/key>\s*<false\/>/);
    expect(comp).toMatch(/<key>BundleIsVersionChecked<\/key>\s*<false\/>/);
    expect(info).toContain('relocatable="false"');
  });

  test('the distribution is Apple-Silicon-only and carries the installation check with the core version', () => {
    const dist = read(join(expanded, 'Distribution'));
    expect(dist).toMatch(/<options [^>]*hostArchitectures="arm64"/);
    expect(dist).toContain("var baseCore = '0.3.4';");
    expect(dist).toContain(`NodeSpace Sync ${SYNC_VERSION}`);
    expect(dist).not.toMatch(/__[A-Z][A-Z0-9_]*__/);
  });
});

describe.skipIf(!can)('failures before anything is built', () => {
  test('a missing SYNC_SUPABASE_URL or SYNC_ANON_KEY fails with a clear message and no package', () => {
    for (const [name, env] of [
      ['SYNC_SUPABASE_URL', { SYNC_SUPABASE_URL: '' }],
      ['SYNC_ANON_KEY', { SYNC_ANON_KEY: '' }],
    ] as const) {
      const b = build(['--dry-run'], env);
      expect(b.r.status).toBe(1);
      expect(b.r.err).toContain(`${name} is not set`);
      expect(b.pkgs).toEqual([]);
    }
  });

  test('an http host or an http Supabase URL fails the build', () => {
    expect(build(['--dry-run'], { SYNC_HOST: 'http://sync.nodespace.ai' }).r.err).toContain('SYNC_HOST must not be an http host');
    expect(build(['--dry-run'], { SYNC_SUPABASE_URL: 'http://abcdef.supabase.co' }).r.err).toContain('must use https');
  });

  test('a bundle that is not the Sync app fails the build', () => {
    expect(build(['--dry-run'], {}, { product: 'community' }).r.err).toContain("expected 'sync'");
    expect(build(['--dry-run'], {}, { product: null }).r.err).toContain("expected 'sync'");
    expect(build(['--dry-run'], {}, { identifier: 'com.example.other' }).r.err).toContain('com.nodespace.desktop');
    expect(build(['--dry-run'], {}, { coreVersion: null }).r.err).toContain('NodeSpaceCoreVersion');
    expect(build(['--dry-run'], {}, { version: '9.9.9' }).r.err).toContain(`the package is ${SYNC_VERSION}`);
  });

  test('an app without the update helper fails the build, and no package is left', () => {
    const b = build(['--dry-run'], {}, { updateHelper: false });
    expect(b.r.status).not.toBe(0);
    expect(b.r.err).toContain('nodespace-update-helper');
    expect(b.pkgs).toEqual([]);
  });

  test('a missing app bundle fails the build', () => {
    expect(build(['--dry-run'], {}, {}, false).r.err).toContain('app bundle not found');
  });

  test('an app without the skill installer or its resources fails the build, and no package is left', () => {
    const b = build(['--dry-run'], {}, { skill: false });
    expect(b.r.status).not.toBe(0);
    expect(b.r.err).toContain('nodespace-skill-installer');
    expect(b.pkgs).toEqual([]);
    const noResources = build(['--dry-run'], {}, { skill: 'installer-only' });
    expect(noResources.r.status).not.toBe(0);
    expect(noResources.r.err).toContain('resources/skill/SKILL.md');
    expect(noResources.pkgs).toEqual([]);
  });

  test('a stale core daemon in the bundle (one that does not report sync) fails the build', () => {
    const root = tmp('bld-');
    const app = makeSyncApp(root, bin!);
    // A real arm64 binary that reports `community`, in the bundle's daemon slot.
    const cc = join(root, 'c.c');
    plainFile(cc, '#include <stdio.h>\nint main(){puts("community");return 0;}\n');
    Bun.spawnSync(['cc', '-arch', 'arm64', '-o', join(app, 'Contents/MacOS/nodespaced'), cc]);
    const r = runFile(BUILD, { SYNC_APP: app, PKG_BUILD_DIR: join(root, 'b'), PKG_OUTPUT_DIR: join(root, 'o'), ...CONFIG }, ['--dry-run']);
    expect(r.status).toBe(1);
    expect(r.err).toContain("reports product 'community', expected 'sync'");
  });

  test('without --dry-run it refuses to build with no signing identity (never an unsigned distributable)', () => {
    const b = build([], { APPLE_SIGNING_IDENTITY: '', APPLE_INSTALLER_IDENTITY: '' });
    expect(b.r.status).not.toBe(0);
    expect(b.r.err).toContain('APPLE_SIGNING_IDENTITY must be set');
    expect(b.pkgs).toEqual([]);
  });

  test('an unknown argument is refused', () => {
    expect(build(['--sign-everything']).r.status).toBe(2);
  });
});

describe.skipIf(!can)('signing mode (codesign and productbuild --sign shimmed)', () => {
  const CODESIGN = `echo "$*" >> "$SHIM_LOG"
case "$1" in
  --verify) for a in "$@"; do last="$a"; done
    if [ -n "\${SHIM_UNSIGNED:-}" ] && [[ "$last" == *"$SHIM_UNSIGNED"* ]]; then exit 1; fi; exit 0;;
  -d) echo "CodeDirectory flags=0x10000(runtime)" >&2; exit 0;;
esac
exit 0`;
  // productbuild --sign needs a certificate; drop the signing flags and build unsigned.
  const PRODUCTBUILD = `args=(); skip=0
for a in "$@"; do
  if [ "$skip" = 1 ]; then skip=0; continue; fi
  case "$a" in --sign) skip=1;; --timestamp) ;; *) args+=("$a");; esac
done
exec /usr/bin/productbuild "\${args[@]}"`;

  function signed(extra: Record<string, string> = {}) {
    const log = join(tmp(), 'codesign.log');
    plainFile(log, '');
    const shim = shims({ codesign: CODESIGN, productbuild: PRODUCTBUILD });
    const b = build([], {
      PATH: `${shim}:/usr/bin:/bin:/usr/sbin:/sbin`,
      SHIM_LOG: log,
      APPLE_SIGNING_IDENTITY: 'Developer ID Application: Test (ABCDE12345)',
      APPLE_INSTALLER_IDENTITY: 'Developer ID Installer: Test (ABCDE12345)',
      SKIP_NOTARIZATION: '1',
      ...extra,
    });
    return { b, calls: read(log).split('\n').filter(Boolean) };
  }

  test('refuses an identity of the wrong kind or a team that is not the notarization team, before assembling', () => {
    for (const [extra, msg] of [
      [{ APPLE_SIGNING_IDENTITY: 'Developer ID Installer: Test (ABCDE12345)' }, 'APPLE_SIGNING_IDENTITY must look like'],
      [{ APPLE_INSTALLER_IDENTITY: 'Developer ID Application: Test (ABCDE12345)' }, 'APPLE_INSTALLER_IDENTITY must look like'],
      [{ APPLE_SIGNING_IDENTITY: 'Test (ABCDE12345)' }, 'APPLE_SIGNING_IDENTITY must look like'],
      [{ APPLE_TEAM_ID: 'ZZZZZ99999' }, 'names a team that is not APPLE_TEAM_ID'],
    ] as [Record<string, string>, string][]) {
      const { b } = signed({ APPLE_ID: 'a@b.c', APPLE_PASSWORD: 'x', APPLE_TEAM_ID: 'ABCDE12345', ...extra });
      expect(b.r.status).not.toBe(0);
      expect(b.r.err).toContain(msg);
      expect(b.pkgs).toEqual([]);
    }
  });

  test('signs every executable in the payload, including the Contents/MacOS sidecars, then the app', () => {
    const { b, calls } = signed();
    expect(b.r.status).toBe(0);
    expect(b.pkgs).toEqual([`NodeSpace-Sync_${SYNC_VERSION}_aarch64-apple-darwin.pkg`]);
    const signs = calls.filter((c) => c.startsWith('--force')).map((c) => c.split(' ').pop()!);
    for (const p of ['Contents/MacOS/nodespaced', 'Contents/MacOS/nodespace', 'Contents/MacOS/nodespace-sync-app', 'Contents/MacOS/nodespace-update-helper']) {
      expect(signs.some((s) => s.endsWith(`/Applications/NodeSpace.app/${p}`))).toBe(true);
    }
    expect(signs.some((s) => s.includes('/usr/local/bin/'))).toBe(false);
    expect(signs.some((s) => s.endsWith('/Applications/NodeSpace.app'))).toBe(true);
    expect(calls.every((c) => !c.startsWith('--force') || (c.includes('--options runtime') && c.includes('--timestamp')))).toBe(true);
    expect(b.r.out).toContain('Asserting nothing executable in the payload is unsigned');
    expect(b.r.out).toContain('NOT notarized');
  });

  test('builds the signing identity\'s team into the updater\'s root step', () => {
    const { b } = signed({ APPLE_INSTALLER_IDENTITY: 'Developer ID Installer: Test (ABCDE12345)' });
    expect(b.r.status).toBe(0);
    const x = join(tmp('exp-'), 'x');
    Bun.spawnSync(['/usr/sbin/pkgutil', '--expand-full', b.pkg, x]);
    const step = read(join(x, 'NodeSpace-Sync-component.pkg/Payload/Library/Application Support/NodeSpace/install-update.sh'));
    expect(step).toContain("\nTEAM='ABCDE12345'\n");
    expect(step).not.toContain('__NODESPACE_TEAM_ID__');
  });

  test('a bundle whose updater was built for another team than the package is signed by fails the build', () => {
    // The signing identity and APPLE_TEAM_ID agree (ABCDE12345); the bundle's updater does not.
    for (const releaseTeam of ['ZZZZZ99999', null]) {
      const log = join(tmp(), 'codesign.log');
      plainFile(log, '');
      const shim = shims({ codesign: CODESIGN, productbuild: PRODUCTBUILD });
      const b = build([], {
        PATH: `${shim}:/usr/bin:/bin:/usr/sbin:/sbin`,
        SHIM_LOG: log,
        APPLE_SIGNING_IDENTITY: 'Developer ID Application: Test (ABCDE12345)',
        APPLE_INSTALLER_IDENTITY: 'Developer ID Installer: Test (ABCDE12345)',
        APPLE_TEAM_ID: 'ABCDE12345',
        APPLE_ID: 'a@b.c',
        APPLE_PASSWORD: 'x',
        SKIP_NOTARIZATION: '1',
      }, { releaseTeam });
      expect(b.r.status).not.toBe(0);
      expect(b.r.err).toContain(releaseTeam ? `updates only from team '${releaseTeam}', but the package is signed by team 'ABCDE12345'` : 'declares no NodeSpaceReleaseTeam');
      expect(b.pkgs).toEqual([]);
      // Before anything is signed.
      expect(read(log)).toBe('');
    }
    // A dry run with a team compares it as well.
    const d = build(['--dry-run'], { APPLE_TEAM_ID: 'ZYXWV54321' }, { releaseTeam: 'ABCDE12345' });
    expect(d.r.status).not.toBe(0);
    expect(d.r.err).toContain("updates only from team 'ABCDE12345'");
  });

  test('the app build records its updater team in the bundle, from the team it compiled in, for release only', () => {
    const script = read(join(SCRIPTS, 'build-sync-app.sh'));
    const stamp = /if \[ "\$PROFILE" = release \]; then\n\s*\/usr\/bin\/plutil -replace NodeSpaceReleaseTeam -string "\$NODESPACE_RELEASE_TEAM_ID" "\$APP\/Contents\/Info.plist"\nfi/;
    expect(script).toMatch(stamp);
    // After the bundle is built, so tauri's own plist does not replace it.
    expect(script.indexOf('NodeSpaceReleaseTeam')).toBeGreaterThan(script.indexOf('tauri" build'));
  });

  test('a dry run builds in APPLE_TEAM_ID when given one, and refuses one that is not a team', () => {
    const ok = build(['--dry-run'], { APPLE_TEAM_ID: 'ZYXWV54321' }, { releaseTeam: 'ZYXWV54321' });
    expect(ok.r.status).toBe(0);
    const x = join(tmp('exp-'), 'x');
    Bun.spawnSync(['/usr/sbin/pkgutil', '--expand-full', ok.pkg, x]);
    expect(read(join(x, 'NodeSpace-Sync-component.pkg/Payload/Library/Application Support/NodeSpace/install-update.sh'))).toContain("\nTEAM='ZYXWV54321'\n");
    const bad = build(['--dry-run'], { APPLE_TEAM_ID: "X' ; id ; '" });
    expect(bad.r.status).not.toBe(0);
    expect(bad.r.err).toContain('APPLE_TEAM_ID must be a 10-character Developer ID team');
    expect(bad.pkgs).toEqual([]);
  });

  test('signs the copy in the payload, never the build output', () => {
    const { b, calls } = signed();
    expect(b.r.status).toBe(0);
    const signs = calls.filter((c) => c.startsWith('--force')).map((c) => c.split(' ').pop()!);
    expect(signs.some((s) => s.startsWith(b.app))).toBe(false);
  });

  test('an executable left unsigned fails the build, and no package is left to upload', () => {
    const { b } = signed({ SHIM_UNSIGNED: 'Contents/MacOS/nodespaced' });
    expect(b.r.status).toBe(1);
    expect(b.r.err).toContain('not signed');
    expect(b.r.err).toContain('Contents/MacOS/nodespaced');
    expect(b.pkgs).toEqual([]);
  });

  test('notarization credentials are required unless it is skipped explicitly', () => {
    const { b } = signed({ SKIP_NOTARIZATION: '0', APPLE_ID: '', APPLE_PASSWORD: '', APPLE_TEAM_ID: '' });
    expect(b.r.status).not.toBe(0);
    expect(b.r.err).toContain('APPLE_ID must be set');
  });
});

describe('what the scripts and the build refer to', () => {
  const files = ['scripts/build-sync-pkg.sh', 'scripts/build-sync-app.sh', 'scripts/pkg-lib.sh', 'scripts/uninstall-sync.sh', 'scripts/pkg-resources/app.nodespace.daemon.plist', 'scripts/pkg-resources/component.plist', 'scripts/pkg-resources/distribution.xml.in', 'scripts/pkg-resources/preinstall', 'scripts/pkg-resources/postinstall', 'scripts/pkg-resources/nodespaced-launcher', '.github/workflows/release.yml'];

  test('no retired host, route or build path appears in the packaging scripts or the workflow', () => {
    const banned = [/pro\.nodespace\.ai/, /\/pro\/latest-version/, /cloud-worker\.nodespace\.ai/, /NODESPACE_PRO_/, /tauri\.pro\.conf/, /universal-apple-darwin/, /com\.nodespace\.daemon/, /daemon-pro/, /\.pro\b/];
    const hits: string[] = [];
    for (const f of files) {
      read(join(REPO, f)).split('\n').forEach((line, i) => {
        for (const re of banned) if (re.test(line)) hits.push(`${f}:${i + 1}: ${line.trim()}`);
      });
    }
    expect(hits).toEqual([]);
  });

  test('the retired per-tenant image workflow and the universal dmg script are gone', () => {
    expect(existsSync(join(REPO, '.github/workflows/build-tenant-image.yml'))).toBe(false);
    expect(existsSync(join(REPO, 'scripts/build-sync-dmg.sh'))).toBe(false);
  });

  test('scripts that run as root drop their test seams when run as root', () => {
    for (const f of ['scripts/uninstall-sync.sh', 'scripts/pkg-resources/preinstall', 'scripts/pkg-resources/postinstall']) {
      expect(read(join(REPO, f))).toMatch(/if \[\[ "\$\{EUID\}" -eq 0 \]\]; then\n\s+unset NS_TEST_BIN/);
    }
  });

  test('tenant-binding-check.sh isolates HOME before it boots a daemon', () => {
    const text = read(join(REPO, 'scripts/tenant-binding-check.sh'));
    const home = text.indexOf('export HOME=');
    const nodespaceHome = text.indexOf('export NODESPACE_HOME=');
    const firstBoot = text.indexOf('boot tenant_demo');
    expect(home).toBeGreaterThan(0);
    expect(nodespaceHome).toBeGreaterThan(0);
    expect(home).toBeLessThan(firstBoot);
    expect(nodespaceHome).toBeLessThan(firstBoot);
    expect(text).toMatch(/export HOME="\$TMP\//);
  });
});

describe.skipIf(!can)('the embedding model', () => {
  test('a bundle with the model builds', () => {
    expect(build(['--dry-run']).r.status).toBe(0);
  });

  test('a bundle with no model is refused', () => {
    const b = build(['--dry-run'], {}, { model: false });
    expect(b.r.status).not.toBe(0);
    expect(b.r.err).toContain('has no embedding model');
    expect(b.pkgs).toEqual([]);
  });

  test('a bundle with only the placeholder-sized model is refused', () => {
    const b = build(['--dry-run'], {}, { model: 'placeholder' });
    expect(b.r.status).not.toBe(0);
    expect(b.r.err).toContain('too small to be the embedding model');
    expect(b.pkgs).toEqual([]);
  });
});

// ns_install_stamp on a small payload: what changes the stamp, and what it refuses.
describe.skipIf(!onMac)('the install stamp', () => {
  function stampOf(edit?: (root: string) => void, editAfterBom?: (root: string) => void) {
    const dir = tmp('stamp-');
    const root = join(dir, 'root');
    const scripts = join(dir, 'Scripts');
    plainFile(join(scripts, 'postinstall'), '#!/bin/bash\nexit 0\n');
    plainFile(join(root, 'usr/local/bin/nodespaced'), '#!/bin/bash\necho launcher\n');
    chmodSync(join(root, 'usr/local/bin/nodespaced'), 0o755);
    plainFile(join(root, 'Library/LaunchAgents/app.nodespace.daemon.plist'), '<plist/>\n');
    plainFile(join(root, 'Applications/NodeSpace.app/Contents/Info.plist'), '<plist/>\n');
    Bun.spawnSync(['/bin/ln', '-s', '../../../Applications/NodeSpace.app/Contents/MacOS/nodespace', join(root, 'usr/local/bin/nodespace')]);
    edit?.(root);
    const pkg = join(dir, 'p.pkg');
    expect(Bun.spawnSync(['/usr/bin/pkgbuild', '--quiet', '--root', root, '--identifier', 't.stamp', '--version', '1', '--install-location', '/', pkg]).exitCode).toBe(0);
    expect(Bun.spawnSync(['/usr/sbin/pkgutil', '--expand', pkg, join(dir, 'x')]).exitCode).toBe(0);
    editAfterBom?.(root);
    const r = Bun.spawnSync(['/bin/bash', '-c', `source "${join(SCRIPTS, 'pkg-lib.sh')}" && ns_install_stamp "$1" "$2" "$3"`, '_', scripts, root, join(dir, 'x/Bom')]);
    return { ok: r.exitCode === 0, out: r.stdout.toString(), err: r.stderr.toString() };
  }

  test('a changed launcher, a changed mode, a new file or a changed link target each change it; the bundle does not', () => {
    const base = stampOf();
    expect(base.ok).toBe(true);
    expect(base.out).toContain('entry\tusr/local/bin/nodespaced\t100755\t0\t0\tsha256:');
    expect(base.out.split('\n').filter((l) => l.split('\t')[1]?.startsWith('Applications/NodeSpace.app'))).toEqual([]);
    expect(stampOf().out).toBe(base.out);
    const changes = [
      (r: string) => plainFile(join(r, 'usr/local/bin/nodespaced'), '#!/bin/bash\necho fixed launcher\n', 0o755),
      (r: string) => chmodSync(join(r, 'usr/local/bin/nodespaced'), 0o775),
      (r: string) => plainFile(join(r, 'Library/Application Support/NodeSpace/uninstall-sync.sh'), 'x\n'),
      (r: string) => {
        Bun.spawnSync(['/bin/rm', join(r, 'usr/local/bin/nodespace')]);
        Bun.spawnSync(['/bin/ln', '-s', '../../../Applications/NodeSpace.app/Contents/MacOS/other', join(r, 'usr/local/bin/nodespace')]);
      },
    ];
    for (const change of changes) {
      const s = stampOf(change);
      expect(s.ok).toBe(true);
      expect(s.out).not.toBe(base.out);
    }
    const bundleOnly = stampOf((r) => plainFile(join(r, 'Applications/NodeSpace.app/Contents/Other'), 'y\n'));
    expect(bundleOnly.out).toBe(base.out);
  });

  test('a payload that no longer matches its bill of materials is refused', () => {
    const swapped = stampOf(undefined, (r) => {
      Bun.spawnSync(['/bin/rm', join(r, 'usr/local/bin/nodespace')]);
      plainFile(join(r, 'usr/local/bin/nodespace'), 'not a link\n');
    });
    expect(swapped.ok).toBe(false);
    expect(swapped.err).toContain('usr/local/bin/nodespace');
  });
});
