// Code signing of the Sync payload (installer-distribution, issue: sidecars land in
// Contents/MacOS, not Resources/binaries). The logic is pure shell functions in pkg-lib.sh, so
// these tests give it fake bundles and a `codesign` that records what it is asked to do. No
// Apple credential is involved and nothing is signed.
import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { join } from 'path';
import { cleanupAll, fakeMachO, lib, plainFile, read, shims, tmp } from './pkg-test-helpers';

setDefaultTimeout(30_000);
afterAll(cleanupAll);

/** A Tauri-shaped bundle: a main exe, sidecars in Contents/MacOS, resources, a library, scripts. */
function bundle(): string {
  const app = join(tmp(), 'NodeSpace.app');
  fakeMachO(join(app, 'Contents/MacOS/nodespace-sync-app'));
  fakeMachO(join(app, 'Contents/MacOS/nodespaced'));
  fakeMachO(join(app, 'Contents/MacOS/nodespace'));
  fakeMachO(join(app, 'Contents/Resources/binaries/nodespace-skill-installer-aarch64-apple-darwin'));
  fakeMachO(join(app, 'Contents/Frameworks/libsomething.dylib'));
  plainFile(join(app, 'Contents/Info.plist'), '<plist/>');
  plainFile(join(app, 'Contents/Resources/uninstall-sync.sh'), '#!/bin/bash\necho hi\n', 0o755); // a script: sealed, not signed
  plainFile(join(app, 'Contents/Resources/icon.icns'), 'icon');
  return app;
}
const rel = (app: string, lines: string) => lines.split('\n').filter(Boolean).map((l) => l.slice(app.length + 1));

// codesign shim: logs every call; env switches choose what verify/inspect report.
//   SHIM_UNSIGNED=<substring>   `--verify` fails for paths containing it
//   SHIM_NO_RUNTIME=<substring> `-d` output lacks the runtime flag for those paths
//   SHIM_FAIL_SIGN=<substring>  signing those paths fails
const CODESIGN = `
echo "$*" >> "$SHIM_LOG"
case "$1" in
  --verify) shift; for a in "$@"; do last="$a"; done
    if [ -n "\${SHIM_UNSIGNED:-}" ] && [[ "$last" == *"$SHIM_UNSIGNED"* ]]; then echo "$last: code object is not signed at all" >&2; exit 1; fi
    exit 0 ;;
  -d) shift; for a in "$@"; do last="$a"; done
    if [ -n "\${SHIM_NO_RUNTIME:-}" ] && [[ "$last" == *"$SHIM_NO_RUNTIME"* ]]; then echo "CodeDirectory v=20500 flags=0x0(none)" >&2; else echo "CodeDirectory v=20500 flags=0x10000(runtime)" >&2; fi
    exit 0 ;;
  --force) for a in "$@"; do last="$a"; done
    if [ -n "\${SHIM_FAIL_SIGN:-}" ] && [[ "$last" == *"$SHIM_FAIL_SIGN"* ]]; then exit 1; fi
    exit 0 ;;
esac
exit 0`;

function run(call: string, extra: Record<string, string> = {}) {
  const log = join(tmp(), 'codesign.log');
  plainFile(log, '');
  const bin = shims({ codesign: CODESIGN });
  const r = lib(call, { PATH: `${bin}:/usr/bin:/bin`, SHIM_LOG: log, ...extra });
  return { r, calls: read(log).split('\n').filter(Boolean) };
}

describe('finding the executables to sign', () => {
  test('finds every Mach-O wherever it lands, deepest first, and no script or resource', () => {
    const app = bundle();
    const r = lib(`ns_list_macho "${app}"`);
    expect(r.status).toBe(0);
    const found = rel(app, r.out);
    expect(found.sort()).toEqual(
      [
        'Contents/Frameworks/libsomething.dylib',
        'Contents/MacOS/nodespace',
        'Contents/MacOS/nodespace-sync-app',
        'Contents/MacOS/nodespaced',
        'Contents/Resources/binaries/nodespace-skill-installer-aarch64-apple-darwin',
      ].sort(),
    );
    // order: the deepest paths first
    const depth = rel(app, r.out).map((p) => p.split('/').length);
    expect([...depth].sort((a, b) => b - a)).toEqual(depth);
  });

  test('detects a universal (fat) binary', () => {
    const app = join(tmp(), 'NodeSpace.app');
    plainFile(join(app, 'Contents/MacOS/fat'), 'x');
    Bun.write(join(app, 'Contents/MacOS/fat'), Buffer.from([0xca, 0xfe, 0xba, 0xbe, 0, 0, 0, 2]));
    expect(rel(app, lib(`ns_list_macho "${app}"`).out)).toEqual(['Contents/MacOS/fat']);
  });
});

describe('signing', () => {
  test('signs EVERY Mach-O (the Contents/MacOS sidecars included), then the bundle last, with the hardened runtime and a timestamp', () => {
    const app = bundle();
    const { r, calls } = run(`ns_sign_bundle "${app}" "Developer ID Application: Test (TEAM)"`);
    expect(r.status).toBe(0);
    const signed = calls.map((c) => c.split(' ').pop()!);
    for (const p of [
      'Contents/MacOS/nodespace-sync-app',
      'Contents/MacOS/nodespaced',
      'Contents/MacOS/nodespace',
      'Contents/Resources/binaries/nodespace-skill-installer-aarch64-apple-darwin',
      'Contents/Frameworks/libsomething.dylib',
    ]) {
      expect(signed).toContain(join(app, p));
    }
    expect(signed[signed.length - 1]).toBe(app); // the seal comes last
    for (const c of calls) {
      expect(c).toContain('--force');
      expect(c).toContain('--options runtime');
      expect(c).toContain('--timestamp');
      expect(c).toContain('--sign Developer ID Application: Test (TEAM)');
      expect(c).not.toContain('--deep'); // --deep does not apply the options to nested code
    }
    // scripts and plain resources are never passed to codesign
    expect(signed.some((p) => p.endsWith('uninstall-sync.sh') || p.endsWith('icon.icns'))).toBe(false);
  });

  test('signs a directory of standalone binaries without sealing the directory', () => {
    const dir = join(tmp(), 'bin');
    fakeMachO(join(dir, 'nodespaced'));
    fakeMachO(join(dir, 'nodespace'));
    const { r, calls } = run(`ns_sign_bundle "${dir}" ID`);
    expect(r.status).toBe(0);
    expect(calls.map((c) => c.split(' ').pop()).sort()).toEqual([join(dir, 'nodespace'), join(dir, 'nodespaced')]);
  });

  test('a signing failure stops the build and names the file', () => {
    const app = bundle();
    const { r } = run(`ns_sign_bundle "${app}" ID`, { SHIM_FAIL_SIGN: 'Contents/MacOS/nodespaced' });
    expect(r.status).toBe(1);
    expect(r.err).toContain('signing failed');
    expect(r.err).toContain('nodespaced');
  });
});

describe('asserting nothing is left unsigned', () => {
  test('passes when every executable verifies with the hardened runtime', () => {
    const app = bundle();
    const { r } = run(`ns_assert_all_signed "${app}"`);
    expect(r.status).toBe(0);
  });

  test('fails and names an unsigned sidecar in Contents/MacOS', () => {
    const app = bundle();
    const { r } = run(`ns_assert_all_signed "${app}"`, { SHIM_UNSIGNED: 'Contents/MacOS/nodespaced' });
    expect(r.status).toBe(1);
    expect(r.err).toContain('not signed');
    expect(r.err).toContain('Contents/MacOS/nodespaced');
  });

  test('fails when an executable is signed without the hardened runtime', () => {
    const app = bundle();
    const { r } = run(`ns_assert_all_signed "${app}"`, { SHIM_NO_RUNTIME: 'libsomething.dylib' });
    expect(r.status).toBe(1);
    expect(r.err).toContain('hardened runtime');
    expect(r.err).toContain('libsomething.dylib');
  });

  test('reports every offender, not just the first', () => {
    const app = bundle();
    const { r } = run(`ns_assert_all_signed "${app}"`, { SHIM_UNSIGNED: 'Contents/' });
    expect(r.status).toBe(1);
    expect((r.err.match(/not signed/g) ?? []).length).toBeGreaterThanOrEqual(5);
  });

  test('a bundle with no executable at all fails (a wrong path must not pass)', () => {
    const empty = tmp();
    const { r } = run(`ns_assert_all_signed "${empty}"`);
    expect(r.status).toBe(1);
    expect(r.err).toContain('no executable');
  });

  test('verifies the sealed bundle as a whole', () => {
    const app = bundle();
    const { calls } = run(`ns_assert_all_signed "${app}"`);
    expect(calls.some((c) => c.startsWith('--verify --deep --strict') && c.endsWith(app))).toBe(true);
  });
});

describe('Apple Silicon only', () => {
  const lipo = (archs: string) => shims({ lipo: `case "$2" in *intel*) echo "${archs}";; *) echo arm64;; esac` });
  test('fails when a binary carries an x86_64 slice, and names it', () => {
    const app = join(tmp(), 'NodeSpace.app');
    fakeMachO(join(app, 'Contents/MacOS/intel'));
    fakeMachO(join(app, 'Contents/MacOS/arm'));
    const r = lib(`ns_assert_arm64_only "${app}"`, { PATH: `${lipo('x86_64 arm64')}:/usr/bin:/bin` });
    expect(r.status).toBe(1);
    expect(r.err).toContain('intel');
  });

  test('passes an arm64-only bundle', () => {
    const app = join(tmp(), 'NodeSpace.app');
    fakeMachO(join(app, 'Contents/MacOS/arm'));
    expect(lib(`ns_assert_arm64_only "${app}"`, { PATH: `${lipo('arm64')}:/usr/bin:/bin` }).status).toBe(0);
  });
});
