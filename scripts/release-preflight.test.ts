// scripts/release-preflight.ts: each check is a pure function, so each is given a good input and
// the broken inputs that must fail. Nothing here calls gh, git or the network.
import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';
import {
  DEFAULT_RELEASES_REPO, OPTIONAL_SECRETS, OPTIONAL_VARS, REPO, REQUIRED_SECRETS, REQUIRED_VARS,
  checkAnonKey, checkConfig, checkDevWorker, checkCoreRelease, checkIdentities, checkNames, checkNonEmpty, checkP12,
  checkReleaseConfig, checkReleasesRepoInfo, checkReleasesRepoName, checkScripts, checkWorkflow, loadSources, parseTags, type Finding,
} from './release-preflight';

const src = loadSources();
const levels = (f: Finding[]) => f.map((x) => x.level);
const failed = (f: Finding[]) => f.filter((x) => x.level === 'fail').map((x) => x.id);
const b64 = (n: number, first = 0x30) => Buffer.from([first, ...new Array(n).fill(7)]).toString('base64');
const jwt = (role: string) => `h.${Buffer.from(JSON.stringify({ role })).toString('base64url')}.s`;

describe('the repository as committed passes every offline invariant', () => {
  const cfg = checkConfig(src);
  test('config, workflow and scripts', () => {
    expect(failed(cfg.findings)).toEqual([]);
    expect(failed(checkWorkflow(src.workflow, cfg.minMacos))).toEqual([]);
    expect(failed(checkScripts(src))).toEqual([]);
  });
});

describe('names', () => {
  test('all present is ok; a missing required name fails and names it; a missing optional name only warns', () => {
    const all = new Set([...REQUIRED_SECRETS, ...OPTIONAL_SECRETS]);
    expect(failed(checkNames('secret', all))).toEqual([]);
    const missing = new Set(all);
    missing.delete('APPLE_ID');
    missing.delete('CORE_REPO_PAT');
    const f = checkNames('secret', missing);
    expect(failed(f)).toEqual(['secret.APPLE_ID']);
    expect(f.find((x) => x.id === 'secret.CORE_REPO_PAT')?.level).toBe('warn');
  });
  test('required variables are the two release values; the others are optional', () => {
    expect(failed(checkNames('variable', new Set()))).toEqual(['variable.SYNC_SUPABASE_URL', 'variable.SYNC_ANON_KEY', 'variable.CLOUDFLARE_DEV_ACCOUNT_ID', 'variable.DEV_WORKER_HOST']);
    expect(failed(checkNames('variable', new Set(REQUIRED_VARS)))).toEqual([]);
    expect(OPTIONAL_VARS).toEqual(['SYNC_HOST', 'RELEASES_REPO', 'APPLE_SIGNING_IDENTITY', 'APPLE_INSTALLER_IDENTITY', 'CLOUDFLARE_ACCOUNT_ID']);
    // both Cloudflare tokens are required, by name
    expect(failed(checkNames('secret', new Set(REQUIRED_SECRETS.filter((n) => !n.startsWith('CLOUDFLARE_')))))).toEqual(['secret.CLOUDFLARE_API_TOKEN', 'secret.CLOUDFLARE_DEV_API_TOKEN']);
    // the publishing token is required, by name
    expect(failed(checkNames('secret', new Set(REQUIRED_SECRETS.filter((n) => n !== 'RELEASES_REPO_PAT'))))).toEqual(['secret.RELEASES_REPO_PAT']);
  });
  test('an unreadable listing is a warning, not a pass and not a failure', () => {
    expect(levels(checkNames('secret', null))).toEqual(['warn']);
  });
});

describe('values (shape only)', () => {
  test('the dev Worker\'s account and host', () => {
    const good = { CLOUDFLARE_DEV_ACCOUNT_ID: '0123456789abcdef0123456789abcdef', DEV_WORKER_HOST: 'cloud-worker-dev.someone.workers.dev' };
    expect(failed(checkDevWorker(good))).toEqual([]);
    expect(failed(checkDevWorker({ ...good, CLOUDFLARE_DEV_ACCOUNT_ID: 'X123' }))).toEqual(['dev-worker.account']);
    expect(failed(checkDevWorker({ ...good, DEV_WORKER_HOST: 'https://cloud-worker-dev.someone.workers.dev' }))).toEqual(['dev-worker.host']);
    expect(failed(checkDevWorker({ ...good, DEV_WORKER_HOST: 'sync.nodespace.ai' }))).toEqual(['dev-worker.host']);
    expect(failed(checkDevWorker({}))).toEqual(['dev-worker.account', 'dev-worker.host']);
  });
  test('a .p12 secret must be base64 of an ASN.1 file of plausible size', () => {
    expect(checkP12('X', b64(900)).level).toBe('ok');
    expect(checkP12('X', undefined).level).toBe('fail');
    expect(checkP12('X', b64(10)).level).toBe('fail'); // too small
    expect(checkP12('X', b64(900, 0x20)).level).toBe('fail'); // not a DER sequence
    expect(checkP12('X', 'not base64 !!').level).toBe('fail');
  });
  test('an empty value fails, whitespace included', () => {
    expect(checkNonEmpty('N', 'x').level).toBe('ok');
    expect(checkNonEmpty('N', '').level).toBe('fail');
    expect(checkNonEmpty('N', '  \n').level).toBe('fail');
  });
  test('the anon key must not be a service-role JWT or a secret key', () => {
    expect(checkAnonKey(jwt('anon')).level).toBe('ok');
    expect(checkAnonKey('sb_publishable_abc').level).toBe('ok');
    expect(checkAnonKey(jwt('service_role')).level).toBe('fail');
    expect(checkAnonKey('sb_secret_abc').level).toBe('fail');
    expect(checkAnonKey('a.!!!.c').level).toBe('fail');
    expect(checkAnonKey('').level).toBe('fail');
    expect(checkAnonKey('opaque').level).toBe('warn');
  });
  test('a failing key message never contains the key', () => {
    const k = jwt('service_role');
    expect(checkAnonKey(k).message).not.toContain(k);
    expect(checkAnonKey('sb_secret_topsecret').message).not.toContain('topsecret');
  });
  test('identities: right kind, the shape, and the notarization team', () => {
    const good = { APPLE_SIGNING_IDENTITY: 'Developer ID Application: N (ABCDE12345)', APPLE_INSTALLER_IDENTITY: 'Developer ID Installer: N (ABCDE12345)', APPLE_TEAM_ID: 'ABCDE12345' };
    expect(failed(checkIdentities(good))).toEqual([]);
    expect(failed(checkIdentities({ ...good, APPLE_TEAM_ID: 'ZZZZZ99999' }))).toEqual(['identity.APPLE_SIGNING_IDENTITY', 'identity.APPLE_INSTALLER_IDENTITY']);
    expect(failed(checkIdentities({ ...good, APPLE_SIGNING_IDENTITY: good.APPLE_INSTALLER_IDENTITY }))).toEqual(['identity.APPLE_SIGNING_IDENTITY']);
    expect(failed(checkIdentities({ ...good, APPLE_SIGNING_IDENTITY: good.APPLE_SIGNING_IDENTITY + ' ' }))).toEqual(['identity.APPLE_SIGNING_IDENTITY']);
    expect(failed(checkIdentities({ ...good, APPLE_INSTALLER_IDENTITY: '' }))).toEqual(['identity.APPLE_INSTALLER_IDENTITY']);
    expect(failed(checkIdentities({ ...good, APPLE_SIGNING_IDENTITY: 'Developer ID Application: N' }))).toEqual(['identity.APPLE_SIGNING_IDENTITY']);
  });
  test('the release configuration goes through the build\'s own validation', () => {
    const good = { SYNC_SUPABASE_URL: 'https://abcdef.supabase.co', SYNC_ANON_KEY: 'sb_publishable_x' };
    expect(failed(checkReleaseConfig(good))).toEqual([]);
    expect(checkReleaseConfig({ ...good, SYNC_SUPABASE_URL: 'http://x.co' }).some((f) => f.level === 'fail')).toBe(true);
    expect(checkReleaseConfig({ ...good, SYNC_ANON_KEY: '' }).some((f) => f.level === 'fail')).toBe(true);
    expect(checkReleaseConfig({ ...good, SYNC_HOST: 'https://sync.nodespace.ai' }).some((f) => f.level === 'fail')).toBe(true);
  });
});

describe('the public releases repository', () => {
  test('the name defaults, and only a GitHub owner/name passes', () => {
    expect(DEFAULT_RELEASES_REPO).toBe('NodeSpaceAI/nodespace-sync-releases');
    expect(checkReleasesRepoName(undefined).level).toBe('ok');
    expect(checkReleasesRepoName('  ').level).toBe('ok');
    expect(checkReleasesRepoName('acme/my--repo.v2').level).toBe('ok');
    for (const bad of ['owner', 'https://evil.example/x', 'a/b/c', 'a b/c', '-a/b', 'a--b/c', 'a-/b', 'a/..', 'a/b?x']) {
      expect(checkReleasesRepoName(bad).level).toBe('fail');
    }
  });
  test('the repository must exist, be public and (with the token) be writable', () => {
    const r = 'a/b';
    expect(failed(checkReleasesRepoInfo(r, { private: false, permissions: { push: true } }, true))).toEqual([]);
    expect(failed(checkReleasesRepoInfo(r, { private: false }, false))).toEqual([]);
    expect(failed(checkReleasesRepoInfo(r, { private: true, permissions: { push: true } }, true))).toEqual(['releases-repo.public']);
    expect(failed(checkReleasesRepoInfo(r, { private: false, permissions: { push: false } }, true))).toEqual(['releases-repo.push']);
    expect(failed(checkReleasesRepoInfo(r, { permissions: { push: true } }, true))).toEqual(['releases-repo.public']);
    expect(failed(checkReleasesRepoInfo(r, 'missing', true))).toEqual(['releases-repo.exists']);
    expect(levels(checkReleasesRepoInfo(r, null, true))).toEqual(['warn']);
  });
});

describe('the core release at the pin', () => {
  const pin = '4f29efea3cd84df3628a1daae4707dddb16a0e1f';
  const lsRemote = [
    `a1c0783b4000000000000000000000000000000a\trefs/tags/v0.3.4`,
    `1111111111111111111111111111111111111111\trefs/tags/v0.3.5`,
    `${pin}\trefs/tags/v0.3.5^{}`, // annotated: the peeled commit wins
    `2222222222222222222222222222222222222222\trefs/tags/models-v2`,
  ].join('\n');
  test('parses tags, preferring the peeled commit, ignoring non-release tags', () => {
    const t = parseTags(lsRemote);
    expect(t.get('v0.3.5')).toBe(pin);
    expect(t.has('models-v2')).toBe(false);
  });
  test('ok when a release tag is the pin', () => {
    expect(checkCoreRelease(pin, parseTags(lsRemote)).level).toBe('ok');
  });
  test('fails, naming the newest tag, when no tag is the pin', () => {
    const f = checkCoreRelease(pin, parseTags(`a1c0783b4000000000000000000000000000000a\trefs/tags/v0.3.4\n`));
    expect(f.level).toBe('fail');
    expect(f.message).toContain('v0.3.4');
    expect(f.message).toContain('pin bump');
  });
  test('the newest tag is compared numerically (v0.3.10 is newer than v0.3.9)', () => {
    const f = checkCoreRelease(pin, parseTags(`bbbb${'0'.repeat(36)}\trefs/tags/v0.3.10\naaaa${'0'.repeat(36)}\trefs/tags/v0.3.9\n`));
    expect(f.message).toContain('newest tag: v0.3.10');
  });
});

describe('workflow invariants break when the workflow does', () => {
  const wf = src.workflow;
  const cfg = checkConfig(src);
  const ids = (t: string) => failed(checkWorkflow(t, cfg.minMacos));
  // the core checkout's fetch-tags line (the sync checkout has one too)
  const CORE_TAGS = /(repository: NodeSpaceAI\/nodespace-core[\s\S]*?fetch-tags: )true/;
  const mutate = (from: string | RegExp, to: string) => {
    const t = wf.replace(from, to);
    expect(t).not.toBe(wf); // the mutation must apply
    return t;
  };
  test('a hardcoded signing identity', () => {
    expect(ids(mutate(/APPLE_SIGNING_IDENTITY: .*/, 'APPLE_SIGNING_IDENTITY: "Developer ID Application: X (ABCDE12345)"'))).toEqual(['workflow.APPLE_SIGNING_IDENTITY']);
    expect(ids(mutate(/APPLE_INSTALLER_IDENTITY: .*/, 'APPLE_INSTALLER_IDENTITY: "Developer ID Installer: X (ABCDE12345)"'))).toEqual(['workflow.APPLE_INSTALLER_IDENTITY']);
  });
  test('a deployment target that differs from the bundle minimum, or none', () => {
    expect(ids(mutate('MACOSX_DEPLOYMENT_TARGET: "14.0"', 'MACOSX_DEPLOYMENT_TARGET: "15.0"'))).toEqual(['workflow.deployment-target']);
    expect(ids(mutate(/\s+MACOSX_DEPLOYMENT_TARGET: "14.0"/, ''))).toEqual(['workflow.deployment-target']);
  });
  test('a core checkout without tags', () => {
    expect(ids(mutate(CORE_TAGS, '$1false'))).toEqual(['workflow.core-tags']);
  });
  test('a floating Rust toolchain', () => {
    expect(ids(mutate('toolchain: ${{ steps.toolchain.outputs.channel }}', 'toolchain: stable'))).toEqual(['workflow.toolchain']);
  });
  test('a model bundled without the checksum', () => {
    expect(ids(mutate('bun run scripts/download-models.ts --bundle --verify-only', 'true'))).toEqual(['workflow.model-sha']);
  });
  test('a check is not satisfied by a comment', () => {
    expect(ids(mutate('bun run scripts/download-models.ts --bundle --verify-only', 'true') + '\n# download-models.ts --bundle --verify-only\n')).toEqual(['workflow.model-sha']);
    expect(ids(mutate(CORE_TAGS, '$1false').replace('jobs:', '# fetch-tags: true\njobs:'))).toEqual(['workflow.core-tags']);
  });
  test('a trigger other than manual dispatch', () => {
    expect(ids(mutate('  workflow_dispatch:', '  workflow_dispatch:\n  push:\n    branches: [main]')).includes('workflow.trigger')).toBe(true);
  });
  test('an unknown secret or variable reference, and a required one that is dropped', () => {
    expect(ids(mutate(/secrets\.APPLE_ID\b/g, 'secrets.APPLE_IDD'))).toContain('workflow.names');
    expect(ids(mutate(/secrets\.APPLE_ID\b/g, 'secrets.APPLE_IDD'))).toContain('workflow.unused');
    expect(ids(mutate(/vars\.SYNC_ANON_KEY/g, 'vars.NOPE'))).toContain('workflow.unused');
  });
  test('the previous-release gate and the tag job: present, before signing, strict, in the notes', () => {
    expect(ids(mutate('bun run check:previous-release --table-out', 'true # '))).toEqual(['workflow.previous-release-gate']);
    expect(ids(mutate('bun run check:previous-release --table-out', 'bun run check:previous-release --allow-untagged --table-out'))).toEqual(['workflow.previous-release-gate']);
    expect(ids(mutate('--notes-file "$out/notes.md"', '--notes "x"'))).toEqual(['workflow.previous-release-gate']);
    // the gate after the certificate import is too late
    const gateAt = wf.indexOf('      - name: Previous-release gate');
    const versionAt = wf.indexOf('      - name: Read the Sync version');
    const certAt = wf.indexOf('      - name: Import the Apple Developer certificates');
    const gate = wf.slice(gateAt, versionAt);
    const late = (wf.slice(0, gateAt) + wf.slice(versionAt)).replace('      - name: Build the Sync app', gate + '      - name: Build the Sync app');
    expect(certAt).toBeGreaterThan(versionAt);
    expect(ids(late)).toEqual(['workflow.previous-release-gate']);
    expect(ids(mutate('git/refs', 'git/tags'))).toEqual(['workflow.tag-release']);
    expect(ids(mutate('    permissions:\n      contents: write\n', ''))).toEqual(['workflow.tag-release']);
    expect(ids(mutate('  tag-release:', '  tag-it:'))).toEqual(['workflow.tag-release', 'workflow.gate-not-defeated']);
  });
  test('nothing may defeat the gate or the tag job', () => {
    const G = ['workflow.gate-not-defeated'];
    const gateName = "      - name: Previous-release gate (what the previous release does with this build's data)\n";
    const tagName = '      - name: Previous release is tagged (fail before any build)\n';
    expect(ids(mutate('    timeout-minutes: 150\n    outputs:', '    timeout-minutes: 150\n    continue-on-error: true\n    outputs:'))).toEqual(G);
    expect(ids(mutate(gateName, gateName + '        if: ${{ false }}\n'))).toEqual(G);
    expect(ids(mutate(tagName, tagName + '        if: ${{ inputs.skip_notarization }}\n'))).toEqual(G);
    for (const n of ['Import the Apple Developer certificates', 'Build the Sync app (release)', 'Dry-run the package (every step except signing and notarization)', 'Build, sign and notarize the .pkg', 'Publish the installer to the releases repository']) {
      expect(ids(mutate(`      - name: ${n}\n`, `      - name: ${n}\n        if: ${'${{ inputs.skip_notarization }}'}\n`))).toEqual(G);
    }
    // the tag job's own condition (the update-workers job above it has the same line)
    const TAG_IF = /(\n  tag-release:[\s\S]*?)    if: \$\{\{ !inputs\.skip_notarization \}\}\n/;
    expect(ids(mutate(TAG_IF, '$1    if: ${{ always() }}\n'))).toEqual(G);
    expect(ids(mutate(TAG_IF, '$1'))).toEqual(G);
    expect(ids(mutate(TAG_IF, '$1    if: ${{ !inputs.skip_notarization }}\n    continue-on-error: true\n'))).toEqual(G);
  });
  test('the banner job: after the build, never for a test build, release checked, production then dev', () => {
    const U = ['workflow.update-workers'];
    const UPD_IF = /(\n  update-workers:[\s\S]*?)    if: \$\{\{ !inputs\.skip_notarization \}\}\n/;
    expect(ids(mutate(UPD_IF, '$1'))).toEqual(U);
    expect(ids(mutate(UPD_IF, '$1    if: ${{ true }}\n'))).toEqual(U);
    expect(ids(mutate('  update-workers:\n    name: Offer the release in the update banner\n    needs: build-sync-pkg-macos\n', '  update-workers:\n    name: Offer the release in the update banner\n    needs: tag-release\n'))).toEqual(U);
    expect(ids(mutate('set-worker-latest-version.ts verify-release', 'set-worker-latest-version.ts --help'))).toEqual(U);
    // a dry run (no --execute) changes nothing
    expect(ids(mutate('--script cloud-worker --origin https://sync.nodespace.ai --version "$VERSION" --sha256 "$SHA256" --execute', '--script cloud-worker --origin https://sync.nodespace.ai --version "$VERSION" --sha256 "$SHA256"'))).toEqual(U);
    // the production token on the dev Worker, or the other way round
    expect(ids(mutate('CLOUDFLARE_API_TOKEN: ${{ secrets.CLOUDFLARE_DEV_API_TOKEN }}', 'CLOUDFLARE_API_TOKEN: ${{ secrets.CLOUDFLARE_API_TOKEN }}'))).toEqual(U);
    // production before dev: the never-run settings change would reach production first
    const devStart = wf.indexOf('      - name: Set the version on the dev Worker');
    const prodStart = wf.indexOf('      - name: Set the version on the production Worker');
    const jobEnd = wf.indexOf('  # Tags the commit this run built');
    expect(0 < devStart && devStart < prodStart && prodStart < jobEnd).toBe(true);
    const swapped = wf.slice(0, devStart) + wf.slice(prodStart, jobEnd).trimEnd() + '\n\n' + wf.slice(devStart, prodStart).trimEnd() + '\n\n' + wf.slice(jobEnd);
    expect(ids(swapped)).toEqual(U);
    // the checksum must be the one the publish step wrote
    expect(ids(mutate('sha256: ${{ steps.publish.outputs.sha256 }}', 'sha256: ${{ steps.version.outputs.version }}'))).toEqual(U);
    // the job removed entirely
    const at = wf.indexOf('  # Points the update banner');
    const end = wf.indexOf('  # Tags the commit this run built');
    expect(at).toBeGreaterThan(0);
    expect(ids(wf.slice(0, at) + wf.slice(end))).toEqual(['workflow.update-workers']);
  });
  test('the tagged check comes before the core checkout', () => {
    const at = wf.indexOf('      - name: Previous release is tagged');
    const end = wf.indexOf('      - name: Pick the pinned core revision');
    const step = wf.slice(at, end);
    const moved = (wf.slice(0, at) + wf.slice(end)).replace('      - name: Install Rust', step + '      - name: Install Rust');
    expect(ids(moved)).toEqual(['workflow.gate-not-defeated']);
  });
  test('the publish step: present, after the signing run, with the token, published as latest', () => {
    const real = 'run: bash scripts/build-sync-pkg.sh\n';
    // the release notes (the gate's table) are part of the create command, so both fail
    expect(ids(mutate('gh release create', 'gh release view'))).toEqual(['workflow.publish', 'workflow.previous-release-gate']);
    expect(ids(mutate('GH_TOKEN: ${{ secrets.RELEASES_REPO_PAT }}\n          NOTARIZATION_NOTE', 'GH_TOKEN: ${{ secrets.CORE_REPO_PAT }}\n          NOTARIZATION_NOTE'))).toEqual(['workflow.publish']);
    expect(ids(mutate('--repo "$RELEASES_REPO" --title', '--repo "NodeSpaceAI/nodespace-sync" --title'))).toEqual(['workflow.publish']);
    expect(ids(mutate('--latest', '--draft'))).toEqual(['workflow.publish']);
    expect(ids(mutate('--latest', '--prerelease --latest'))).toEqual(['workflow.publish']);
    expect(ids(mutate('"$out/NodeSpace-Sync.pkg" "$out/NodeSpace-Sync.pkg.sha256"', '"$out/NodeSpace-Sync.pkg"'))).toEqual(['workflow.publish']);
    // a mention in a comment is not a publish step
    expect(ids(mutate('gh release create', 'gh release view') + '\n# gh release create --latest\n')).toEqual(['workflow.publish', 'workflow.previous-release-gate']);
    expect(wf).toContain(real);
    // published before the package is built and signed
    const at = wf.indexOf('      - name: Publish the installer');
    const publishStep = wf.slice(at);
    const moved = wf.slice(0, at).replace('      - name: Build, sign and notarize', publishStep + '\n      - name: Build, sign and notarize');
    expect(moved).not.toBe(wf);
    expect(ids(moved)).toEqual(['workflow.publish']);
  });
  test('the preflight after the certificates, the dry run after the signing run, an Intel runner', () => {
    expect(ids(mutate('bun scripts/release-preflight.ts --env', 'true'))).toEqual(['workflow.preflight-first']);
    expect(ids(mutate('build-sync-pkg.sh --dry-run', 'true'))).toEqual(['workflow.dry-run-first']);
    expect(ids(mutate('runs-on: macos-latest', 'runs-on: ubuntu-latest'))).toEqual(['workflow.runner']);
    expect(ids(mutate('runs-on: macos-latest', 'runs-on: macos-14-large'))).toEqual(['workflow.runner']);
    expect(ids(mutate('runs-on: macos-latest', 'runs-on: macos-15-intel'))).toEqual(['workflow.runner']);
  });
});

describe('script invariants break when the scripts do', () => {
  const ids = (o: Partial<typeof src>) => failed(checkScripts({ ...src, ...o }));
  const mutate = (text: string, from: string | RegExp, to: string) => {
    const t = text.replace(from, to);
    expect(t).not.toBe(text);
    return t;
  };
  test('signing without the hardened runtime or the timestamp', () => {
    expect(ids({ pkgLib: mutate(src.pkgLib, /--options runtime --timestamp --sign/g, '--sign') })).toEqual(['scripts.hardened-runtime']);
    // one call of three is enough to leave a binary unhardened
    expect(ids({ pkgLib: mutate(src.pkgLib, /--options runtime --timestamp --sign/, '--timestamp --sign') })).toEqual(['scripts.hardened-runtime']);
    expect(ids({ pkgLib: mutate(src.pkgLib, /--options runtime --timestamp --sign/, '--options runtime --sign') })).toEqual(['scripts.hardened-runtime']);
  });
  test('a package signed without the installer identity or without a timestamp', () => {
    expect(ids({ buildPkg: mutate(src.buildPkg, '--sign "$APPLE_INSTALLER_IDENTITY" --timestamp', '--timestamp') })).toEqual(['scripts.productbuild']);
    expect(ids({ buildPkg: mutate(src.buildPkg, '--sign "$APPLE_INSTALLER_IDENTITY" --timestamp', '--sign "$APPLE_INSTALLER_IDENTITY"') })).toEqual(['scripts.productbuild']);
  });
  test('notarization without waiting, stapling or the Gatekeeper check', () => {
    for (const piece of ['--wait', 'xcrun stapler staple', 'spctl --assess --type install']) {
      expect(ids({ buildPkg: src.buildPkg.split(piece).join('x') })).toEqual(['scripts.notarize']);
    }
  });
  test('a hardcoded certificate identity in a script', () => {
    expect(ids({ buildPkg: src.buildPkg + '\nIDENT="Developer ID Application: Someone (ABCDE12345)"\n' })).toEqual(['scripts.no-identity-literal']);
    // a comment may show the shape
    expect(ids({ buildPkg: src.buildPkg + '\n# e.g. "Developer ID Application: Someone (ABCDE12345)"\n' })).toEqual([]);
  });
  test('an app build that does not unset the signing environment', () => {
    expect(ids({ buildApp: mutate(src.buildApp, /^unset .*APPLE_SIGNING_IDENTITY.*$/m, ':') })).toEqual(['scripts.app-unsigned']);
  });
});

describe('tauri configuration invariants', () => {
  const conf = JSON.parse(src.tauriConf);
  const run = (c: unknown, extra: Partial<typeof src> = {}) => failed(checkConfig({ ...src, tauriConf: JSON.stringify(c), ...extra }).findings);
  const clone = () => JSON.parse(JSON.stringify(conf));
  test('the identifier, sidecars, resources, version and pin', () => {
    expect(run({ ...clone(), identifier: 'com.nodespace.sync' })).toEqual(['tauri.identifier']);
    const noBin = clone();
    noBin.bundle.externalBin = ['binaries/nodespaced'];
    expect(run(noBin)).toEqual(['tauri.external-bin']);
    const noRes = clone();
    noRes.bundle.resources = ['resources/skill/**/*'];
    expect(run(noRes)).toEqual(['tauri.resources']);
    expect(run({ ...clone(), version: '9.9.9' })).toEqual(['version']);
    const noMin = clone();
    delete noMin.bundle.macOS.minimumSystemVersion;
    expect(run(noMin)).toEqual(['tauri.min-macos']);
    const split = src.manifests.map((m, i) => (i === 0 ? { ...m, text: m.text.replace(/rev = "[0-9a-f]{40}"/, 'rev = "' + '0'.repeat(40) + '"') } : m));
    expect(run(clone(), { manifests: split })).toEqual(['pin']);
  });
  test('an entitlements path that does not exist', () => {
    const c = clone();
    c.bundle.macOS.entitlements = 'Entitlements.plist';
    expect(run(c, { appFileExists: () => false })).toEqual(['tauri.entitlements']);
    expect(run(c, { appFileExists: () => true })).toEqual([]);
  });
});

test('the workflow is valid YAML with the steps in the order the invariants assume', () => {
  const y: any = (Bun as any).YAML.parse(src.workflow);
  const names: string[] = y.jobs['build-sync-pkg-macos'].steps.map((s: any) => s.name);
  expect(names.length).toBeGreaterThan(10);
  expect(typeof y.jobs['build-sync-pkg-macos'].env.APPLE_SIGNING_IDENTITY).toBe('string');
  expect(() => (Bun as any).YAML.parse(src.workflow.replace(/APPLE_SIGNING_IDENTITY: "(.*)"/, 'APPLE_SIGNING_IDENTITY: $1'))).toThrow();
});

test('the checked-in files are the ones loadSources reads', () => {
  expect(src.workflow).toBe(readFileSync(join(REPO, '.github/workflows/release.yml'), 'utf8'));
});
