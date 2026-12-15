#!/usr/bin/env bun
/**
 * Release preflight for the Sync installer (.github/workflows/release.yml): answers "will the
 * first signed run get past its configuration?" without running it, signing anything or
 * printing a value.
 *
 *   bun scripts/release-preflight.ts            names of the repository/organization secrets and
 *                                               variables via `gh api` (needs `gh auth`), the
 *                                               repo's configuration invariants, and the core
 *                                               release at the pin (git ls-remote)
 *   bun scripts/release-preflight.ts --env      the same invariants, but the secret and variable
 *                                               VALUES are read from the environment (this is how
 *                                               the workflow runs it); values are checked for
 *                                               shape and never printed
 *   bun scripts/release-preflight.ts --offline  skip the two network checks (gh, ls-remote)
 *
 * Exit 0 when nothing FAILed (warnings are listed), 1 otherwise. Every check is a pure
 * function over text or a set of names, so scripts/release-preflight.test.ts exercises each with
 * a good input and a broken one.
 */
import { existsSync, readFileSync } from 'fs';
import { dirname, join } from 'path';
import { pinnedRev } from './gen-sync-tauri-conf';

export const REPO = dirname(import.meta.dir);
export const SLUG = 'NodeSpaceAI/nodespace-sync';
export const CORE_GIT = 'https://github.com/NodeSpaceAI/nodespace-core.git';

/** Secrets the workflow cannot run without. */
export const REQUIRED_SECRETS = [
  'APPLE_CERTIFICATE',
  'APPLE_CERTIFICATE_PASSWORD',
  'APPLE_INSTALLER_CERTIFICATE',
  'APPLE_INSTALLER_CERTIFICATE_PASSWORD',
  'APPLE_ID',
  'APPLE_PASSWORD',
  'APPLE_TEAM_ID',
  'RELEASES_REPO_PAT',
  'CLOUDFLARE_API_TOKEN',
  'CLOUDFLARE_DEV_API_TOKEN',
];
/** Secrets with a working fallback (core is public today). */
export const OPTIONAL_SECRETS = ['CORE_REPO_PAT'];
export const REQUIRED_VARS = ['SYNC_SUPABASE_URL', 'SYNC_ANON_KEY', 'CLOUDFLARE_DEV_ACCOUNT_ID', 'DEV_WORKER_HOST'];
/** Variables with a default in the workflow or the scripts. */
export const OPTIONAL_VARS = ['SYNC_HOST', 'RELEASES_REPO', 'APPLE_SIGNING_IDENTITY', 'APPLE_INSTALLER_IDENTITY', 'CLOUDFLARE_ACCOUNT_ID'];
/** The public repository the installer is published to when the RELEASES_REPO variable is unset. */
export const DEFAULT_RELEASES_REPO = 'NodeSpaceAI/nodespace-sync-releases';

export type Level = 'ok' | 'warn' | 'fail';
export interface Finding {
  level: Level;
  id: string;
  message: string;
}
const ok = (id: string, message: string): Finding => ({ level: 'ok', id, message });
const warn = (id: string, message: string): Finding => ({ level: 'warn', id, message });
const fail = (id: string, message: string): Finding => ({ level: 'fail', id, message });

// ── Names (what exists, never what it holds) ───────────────────────────────────────────────

/** `present` is null when the listing could not be read (no gh login, no permission). */
export function checkNames(kind: 'secret' | 'variable', present: Set<string> | null): Finding[] {
  const required = kind === 'secret' ? REQUIRED_SECRETS : REQUIRED_VARS;
  const optional = kind === 'secret' ? OPTIONAL_SECRETS : OPTIONAL_VARS;
  if (present === null) {
    return [warn(`names.${kind}`, `could not list the ${kind}s (gh api failed); run with a token that can read them, or use --env inside the workflow`)];
  }
  const out: Finding[] = [];
  for (const n of required) out.push(present.has(n) ? ok(`${kind}.${n}`, `${kind} ${n} exists`) : fail(`${kind}.${n}`, `${kind} ${n} is missing`));
  for (const n of optional) out.push(present.has(n) ? ok(`${kind}.${n}`, `${kind} ${n} exists`) : warn(`${kind}.${n}`, `${kind} ${n} is not set (optional; the workflow has a fallback)`));
  return out;
}

// ── Values (shape only; nothing is printed) ─────────────────────────────────────────────────

/** A base64 PKCS#12 file: decodes to something big enough, starting with an ASN.1 sequence. */
export function checkP12(name: string, value: string | undefined): Finding {
  if (!value) return fail(`env.${name}`, `${name} is empty or unset`);
  let bytes: Buffer;
  try {
    bytes = Buffer.from(value.trim(), 'base64');
  } catch {
    return fail(`env.${name}`, `${name} is not base64`);
  }
  if (bytes.length < 500 || bytes[0] !== 0x30) {
    return fail(`env.${name}`, `${name} does not decode to a .p12 file (store it with: base64 -i cert.p12 | pbcopy)`);
  }
  return ok(`env.${name}`, `${name} decodes to a .p12-shaped file`);
}

/** The dev Worker's account and host, which the workflow cannot default. */
export function checkDevWorker(env: Record<string, string | undefined>): Finding[] {
  const account = env.CLOUDFLARE_DEV_ACCOUNT_ID ?? '';
  const host = env.DEV_WORKER_HOST ?? '';
  return [
    /^[0-9a-f]{32}$/.test(account) ? ok('dev-worker.account', 'CLOUDFLARE_DEV_ACCOUNT_ID is a Cloudflare account id') : fail('dev-worker.account', 'CLOUDFLARE_DEV_ACCOUNT_ID must be a 32-character lowercase hex Cloudflare account id'),
    /^[a-z0-9-]+\.[a-z0-9-]+\.workers\.dev$/.test(host) ? ok('dev-worker.host', 'DEV_WORKER_HOST is a workers.dev host') : fail('dev-worker.host', 'DEV_WORKER_HOST must be the dev Worker\'s host, <name>.<subdomain>.workers.dev (no scheme, no path)'),
  ];
}

export function checkNonEmpty(name: string, value: string | undefined): Finding {
  return value && value.trim() ? ok(`env.${name}`, `${name} is set`) : fail(`env.${name}`, `${name} is empty or unset`);
}

/** Refuses a service-role or secret key in the public SYNC_ANON_KEY variable. */
export function checkAnonKey(key: string | undefined): Finding {
  if (!key) return fail('anon-key', 'SYNC_ANON_KEY is empty or unset');
  if (key.startsWith('sb_secret_')) return fail('anon-key', 'SYNC_ANON_KEY holds a secret key (sb_secret_...); it is baked into the installer in plain text. Use the publishable key');
  const parts = key.split('.');
  if (parts.length === 3) {
    try {
      const role = JSON.parse(Buffer.from(parts[1], 'base64url').toString()).role;
      if (role !== 'anon') return fail('anon-key', `SYNC_ANON_KEY is a JWT whose role is not 'anon' (a service-role key must never be baked into the installer)`);
      return ok('anon-key', 'SYNC_ANON_KEY is a JWT with role anon');
    } catch {
      return fail('anon-key', 'SYNC_ANON_KEY looks like a JWT but its payload cannot be read');
    }
  }
  if (key.startsWith('sb_publishable_')) return ok('anon-key', 'SYNC_ANON_KEY is a publishable key');
  return warn('anon-key', 'SYNC_ANON_KEY is neither a JWT nor an sb_publishable_ key; confirm it is the project\'s publishable key');
}

/** The identities are certificate names; the team in parentheses must be the notarization team. */
export function checkIdentities(env: Record<string, string | undefined>): Finding[] {
  const out: Finding[] = [];
  const specs: [string, string][] = [
    ['APPLE_SIGNING_IDENTITY', 'Developer ID Application: '],
    ['APPLE_INSTALLER_IDENTITY', 'Developer ID Installer: '],
  ];
  const team = env.APPLE_TEAM_ID;
  for (const [name, prefix] of specs) {
    const v = env[name];
    if (!v || v !== v.trim()) {
      out.push(fail(`identity.${name}`, `${name} is empty, unset or has leading/trailing whitespace`));
      continue;
    }
    const m = v.match(/^(Developer ID (?:Application|Installer)): .+ \(([A-Z0-9]{10})\)$/);
    if (!m || !v.startsWith(prefix)) {
      out.push(fail(`identity.${name}`, `${name} must look like "${prefix}Name (TEAMID)"`));
    } else if (team && m[2] !== team) {
      out.push(fail(`identity.${name}`, `${name} names a team that is not APPLE_TEAM_ID; notarization would reject the signature`));
    } else {
      out.push(ok(`identity.${name}`, `${name} has the shape "${prefix}Name (TEAMID)"${team ? ' and the notarization team' : ''}`));
    }
  }
  return out;
}

/** The release configuration, through the same function the build runs (scripts/pkg-lib.sh). */
export function checkReleaseConfig(env: Record<string, string | undefined>): Finding[] {
  const p = Bun.spawnSync(['/bin/bash', '-c', `source "${join(REPO, 'scripts/pkg-lib.sh')}"; ns_resolve_release_config`], {
    env: { PATH: '/usr/bin:/bin', SYNC_SUPABASE_URL: env.SYNC_SUPABASE_URL ?? '', SYNC_ANON_KEY: env.SYNC_ANON_KEY ?? '', SYNC_HOST: env.SYNC_HOST ?? '' },
  });
  if (p.exitCode === 0) return [ok('release-config', 'SYNC_SUPABASE_URL, SYNC_ANON_KEY and SYNC_HOST pass the build\'s own validation')];
  // The messages name variables, never values.
  return p.stderr
    .toString()
    .split('\n')
    .filter((l) => l.startsWith('error:'))
    .map((l) => fail('release-config', l.replace(/^error: /, '')));
}

// ── The public releases repository (where the installer is published) ─────────────────────────

/** A GitHub `owner/name`; the same shape the Worker accepts for its RELEASES_REPO. */
export const RELEASES_REPO_RE = /^(?!-)(?![^/]*--)[A-Za-z0-9-]{1,39}(?<!-)\/(?!\.{1,2}$)[A-Za-z0-9._-]{1,100}$/;

export function checkReleasesRepoName(value: string | undefined): Finding {
  const repo = value && value.trim() ? value : DEFAULT_RELEASES_REPO;
  return RELEASES_REPO_RE.test(repo)
    ? ok('releases-repo.name', `the releases repository is ${repo}`)
    : fail('releases-repo.name', 'RELEASES_REPO must be a GitHub owner/name');
}

/** What `gh api repos/<repo>` answered: null when it could not be read at all, 'missing' for a 404. */
export type RepoInfo = { private?: boolean; permissions?: { push?: boolean } } | 'missing' | null;

/**
 * The repository must exist and be public (the installer is downloaded by anyone through the
 * Worker's redirect). `canPush` is only checked when the answer came from the publishing token.
 */
export function checkReleasesRepoInfo(repo: string, info: RepoInfo, withToken: boolean): Finding[] {
  if (info === null) return [warn('releases-repo.exists', `could not read ${repo} (gh api failed); check the name and your gh login`)];
  if (info === 'missing') return [fail('releases-repo.exists', `${repo} does not exist (or the token cannot see it): create the public repository first`)];
  const out: Finding[] = [info.private === false ? ok('releases-repo.public', `${repo} exists and is public`) : fail('releases-repo.public', `${repo} is not public: the installer would not be downloadable`)];
  if (withToken) out.push(info.permissions?.push === true ? ok('releases-repo.push', 'RELEASES_REPO_PAT can write to the releases repository') : fail('releases-repo.push', 'RELEASES_REPO_PAT cannot write to the releases repository (needs Contents: read and write on it)'));
  return out;
}

function ghRepoInfo(repo: string, token?: string): RepoInfo {
  const env = token ? { ...process.env, GH_TOKEN: token } : process.env;
  const p = Bun.spawnSync(['gh', 'api', `repos/${repo}`, '--jq', '{private: .private, permissions: .permissions}'], { stdout: 'pipe', stderr: 'pipe', env });
  if (p.exitCode === 0) {
    try {
      return JSON.parse(p.stdout.toString());
    } catch {
      return null;
    }
  }
  return /HTTP 404|Not Found/.test(p.stderr.toString()) ? 'missing' : null;
}

// ── Core release at the pin ────────────────────────────────────────────────────────────────

/** `git ls-remote --tags` output to tag -> commit (the peeled commit for an annotated tag). */
export function parseTags(lsRemote: string): Map<string, string> {
  const out = new Map<string, string>();
  for (const line of lsRemote.split('\n')) {
    const m = line.match(/^([0-9a-f]{40})\trefs\/tags\/(v\d+\.\d+\.\d+)(\^\{\})?$/);
    if (!m) continue;
    if (m[3] || !out.has(m[2])) out.set(m[2], m[1]);
  }
  return out;
}

const semver = (t: string) => t.slice(1).split('.').map(Number);
const newest = (tags: string[]) =>
  [...tags].sort((a, b) => {
    const x = semver(a), y = semver(b);
    return x[0] - y[0] || x[1] - y[1] || x[2] - y[2];
  }).pop();

/**
 * PROFILE=release takes core's CLI and skill installer from the release TAG whose commit is the
 * pin (scripts/fetch-core-artifacts.ts), so a release build needs a core tag AT the pin.
 */
export function checkCoreRelease(pin: string, tags: Map<string, string>): Finding {
  for (const [tag, sha] of tags) {
    if (sha === pin) return ok('core-release', `core tag ${tag} is the pinned commit ${pin.slice(0, 9)}`);
  }
  const latest = newest([...tags.keys()]);
  return fail(
    'core-release',
    `no core release tag points at the pin ${pin.slice(0, 9)} (newest tag: ${latest ?? 'none'} at ${(latest && tags.get(latest))?.slice(0, 9) ?? 'n/a'}); ` +
      'the release profile refuses. Needed: a core release whose commit contains the fix the pin carries, then a pin bump to that tagged commit (bun run bump:core-rev <rev>)',
  );
}

// ── Repository invariants (text in, findings out) ──────────────────────────────────────────

export interface Sources {
  workflow: string;
  pkgLib: string;
  buildPkg: string;
  buildApp: string;
  tauriConf: string;
  appCargo: string;
  manifests: { path: string; text: string }[];
  /** Does a file exist relative to app/ (for an entitlements path). */
  appFileExists: (rel: string) => boolean;
}

export function loadSources(): Sources {
  const rd = (p: string) => readFileSync(join(REPO, p), 'utf8');
  return {
    workflow: rd('.github/workflows/release.yml'),
    pkgLib: rd('scripts/pkg-lib.sh'),
    buildPkg: rd('scripts/build-sync-pkg.sh'),
    buildApp: rd('scripts/build-sync-app.sh'),
    tauriConf: rd('app/tauri.conf.json'),
    appCargo: rd('app/Cargo.toml'),
    manifests: ['Cargo.toml', 'nodespaced-sync/Cargo.toml', 'app/Cargo.toml'].map((path) => ({ path, text: rd(path) })),
    appFileExists: (rel) => existsSync(join(REPO, 'app', rel)),
  };
}

const refs = (text: string, kind: 'secrets' | 'vars') => new Set([...text.matchAll(new RegExp(`\\b${kind}\\.([A-Z][A-Z0-9_]*)`, 'g'))].map((m) => m[1]));

export function checkWorkflow(wfRaw: string, tauriMinMacos: string): Finding[] {
  // Comments never count: a check satisfied by prose would be a false pass.
  const wf = wfRaw.split('\n').filter((l) => !/^\s*#/.test(l)).join('\n');
  const out: Finding[] = [];
  const knownSecrets = new Set([...REQUIRED_SECRETS, ...OPTIONAL_SECRETS]);
  const knownVars = new Set([...REQUIRED_VARS, ...OPTIONAL_VARS]);
  const secretRefs = refs(wf, 'secrets');
  const varRefs = refs(wf, 'vars');
  const unknown = [...secretRefs].filter((n) => !knownSecrets.has(n)).map((n) => `secrets.${n}`).concat([...varRefs].filter((n) => !knownVars.has(n)).map((n) => `vars.${n}`));
  out.push(unknown.length ? fail('workflow.names', `the workflow references names the preflight does not know: ${unknown.join(', ')}`) : ok('workflow.names', 'every secret/variable the workflow references is one the preflight checks'));
  const unused = [...REQUIRED_SECRETS].filter((n) => !secretRefs.has(n)).map((n) => `secrets.${n}`).concat(REQUIRED_VARS.filter((n) => !varRefs.has(n)).map((n) => `vars.${n}`));
  out.push(unused.length ? fail('workflow.unused', `required names the workflow never uses: ${unused.join(', ')}`) : ok('workflow.unused', 'every required name is used by the workflow'));

  for (const name of ['APPLE_SIGNING_IDENTITY', 'APPLE_INSTALLER_IDENTITY']) {
    const line = wf.split('\n').find((l) => new RegExp(`^\\s+${name}:`).test(l));
    out.push(line && line.includes(`vars.${name}`) ? ok(`workflow.${name}`, `${name} comes from the repository variable`) : fail(`workflow.${name}`, `${name} must be taken from vars.${name} (a hardcoded identity ties the workflow to one certificate)`));
  }

  const target = wf.match(/^\s+MACOSX_DEPLOYMENT_TARGET:\s*"?([0-9.]+)"?\s*$/m)?.[1];
  out.push(target === tauriMinMacos ? ok('workflow.deployment-target', `MACOSX_DEPLOYMENT_TARGET ${target} equals the bundle's minimum macOS`) : fail('workflow.deployment-target', `MACOSX_DEPLOYMENT_TARGET is ${target ?? 'unset'} but the bundle's minimumSystemVersion is ${tauriMinMacos}`));
  out.push(/repository:\s*NodeSpaceAI\/nodespace-core(?:(?!\n\s*- name:)[\s\S])*?fetch-depth:\s*0(?:(?!\n\s*- name:)[\s\S])*?fetch-tags:\s*true/.test(wf) ? ok('workflow.core-tags', 'the core checkout fetches tags (the release profile needs the tag at the pin)') : fail('workflow.core-tags', 'the core checkout must set fetch-depth: 0 and fetch-tags: true; without tags `git describe --exact-match` finds none'));
  out.push(/toolchain:\s*\$\{\{\s*steps\.toolchain\.outputs\.channel\s*\}\}/.test(wf) && wf.includes('.core/rust-toolchain.toml') ? ok('workflow.toolchain', "the Rust toolchain is core's pinned channel") : fail('workflow.toolchain', "the Rust toolchain must come from .core/rust-toolchain.toml (core's pin), not 'stable'"));
  out.push(wf.includes('download-models.ts --bundle --verify-only') ? ok('workflow.model-sha', "the staged model is verified with core's pinned SHA-256") : fail('workflow.model-sha', 'the embedding model is bundled without core\'s SHA-256 verification (download-models.ts --bundle --verify-only)'));
  out.push(/^on:\s*\n\s+workflow_dispatch:\s*$/m.test(wf) && !/^\s+(push|pull_request|pull_request_target|schedule|release):/m.test(wf) ? ok('workflow.trigger', 'the workflow runs on manual dispatch only') : fail('workflow.trigger', 'the workflow holds signing certificates and must only run on workflow_dispatch'));
  out.push(/^\s+runs-on:\s*macos-(1[4-9]|latest)\s*(#.*)?$/m.test(wf) ? ok('workflow.runner', 'runs on an Apple-Silicon macOS runner') : fail('workflow.runner', 'must run on macos-14 or newer (Apple Silicon)'));
  const pre = wf.search(/run:\s*bun scripts\/release-preflight\.ts/);
  const certs = wf.indexOf('security create-keychain');
  out.push(pre >= 0 && certs >= 0 && pre < certs ? ok('workflow.preflight-first', 'the preflight runs before the certificates are imported') : fail('workflow.preflight-first', 'the preflight step must run before the certificate import'));
  const dry = wf.search(/run:\s*bash scripts\/build-sync-pkg\.sh --dry-run\s*$/m);
  const real = wf.search(/run:\s*bash scripts\/build-sync-pkg\.sh\s*$/m);
  out.push(dry >= 0 && real >= 0 && dry < real ? ok('workflow.dry-run-first', 'the package dry run precedes the signing run') : fail('workflow.dry-run-first', 'a `build-sync-pkg.sh --dry-run` step must precede the signing run, so assembly problems surface before notarization'));
  // Publication: after the signing run, to the public releases repository, with the publishing token,
  // as a published (non-draft, non-prerelease) release so that releases/latest finds it.
  const publish = wf.search(/gh release create/);
  // The create command to the end of its job: a later job's text is not part of the publish step.
  let create = publish >= 0 ? wf.slice(publish) : '';
  const createEnd = create.search(/\n  [a-z][a-z0-9-]*:\s*\n/);
  if (createEnd >= 0) create = create.slice(0, createEnd);
  const publishOk = publish > real && real >= 0 && /GH_TOKEN:\s*\$\{\{\s*secrets\.RELEASES_REPO_PAT\s*\}\}/.test(wf) && /--repo "\$RELEASES_REPO"/.test(create) && /--latest/.test(create) && !/--draft|--prerelease/.test(create) && /"\$out\/NodeSpace-Sync\.pkg\.sha256"/.test(create);
  out.push(publishOk ? ok('workflow.publish', 'the signed package and its SHA-256 are published to the releases repository after the signing run') : fail('workflow.publish', 'a `gh release create` step must follow the signing run, use RELEASES_REPO_PAT and --repo "$RELEASES_REPO", publish NodeSpace-Sync.pkg and its .sha256 with --latest, and not be a draft or prerelease'));
  // The previous-release gate runs before anything is signed, may not guess the previous commit,
  // and its table reaches the notes; the built commit is tagged afterwards.
  const gate = wf.search(/bun run check:previous-release --table-out/);
  const gateLine = wf.split('\n').filter((l) => l.includes('check:previous-release') && !l.includes('--check-tagged')).join('\n');
  const gateOk = gate >= 0 && certs >= 0 && gate < certs && !gateLine.includes('--allow-untagged') && gateLine.includes('--table-out') && /fetch-depth:\s*0/.test(wf.slice(0, gate)) && /--notes-file/.test(create) && /previous-release-table/.test(wf) && !/--notes\s/.test(create);
  out.push(gateOk ? ok('workflow.previous-release-gate', 'the previous-release gate runs before signing, needs the previous release tagged, and its table goes into the release notes') : fail('workflow.previous-release-gate', 'a `bun run check:previous-release --table-out <file>` step must run before the certificate import (without --allow-untagged, on a full-history checkout), and the release notes must be built from its table (--notes-file)'));
  // The banner: the release is checked and offered by a job after the build, never for a test build,
  // the dev Worker before the production one (the canary for the settings change), each with its own token.
  const upd = wf.search(/\n  update-workers:/);
  let updJob = upd >= 0 ? wf.slice(upd + 1) : '';
  const nextJob = updJob.search(/\n  [a-z][a-z0-9-]*:\s*\n/);
  if (nextJob >= 0) updJob = updJob.slice(0, nextJob);
  updJob = '\n' + updJob;
  const verifyAt = updJob.indexOf('set-worker-latest-version.ts verify-release');
  const prodAt = updJob.search(/secrets\.CLOUDFLARE_API_TOKEN(?:(?!- name:)[\s\S])*?set-worker-latest-version\.ts set [^\n]*--script cloud-worker [^\n]*--execute/);
  const devAt = updJob.search(/secrets\.CLOUDFLARE_DEV_API_TOKEN(?:(?!- name:)[\s\S])*?set-worker-latest-version\.ts set [^\n]*--script cloud-worker-dev [^\n]*--execute/);
  const updOk = upd >= 0 && /\n    needs: build-sync-pkg-macos\n/.test(updJob) && /\n    if: \$\{\{ !inputs\.skip_notarization \}\}\n/.test(updJob) && verifyAt >= 0 && devAt > verifyAt && prodAt > devAt && /sha256:\s*\$\{\{\s*steps\.publish\.outputs\.sha256\s*\}\}/.test(wf);
  out.push(updOk ? ok('workflow.update-workers', 'an update-workers job checks the published release, then sets the version on the dev and then the production Worker; never for a test build') : fail('workflow.update-workers', 'an update-workers job (needs the build job, if !inputs.skip_notarization) must run verify-release, then set --execute on cloud-worker-dev with CLOUDFLARE_DEV_API_TOKEN, then on cloud-worker with CLOUDFLARE_API_TOKEN, from the published SHA-256'));
  out.push(/\n\s+tag-release:[\s\S]*needs:\s*build-sync-pkg-macos[\s\S]*contents:\s*write[\s\S]*git\/refs/.test(wf) ? ok('workflow.tag-release', 'a final job tags the built commit v<version> after the release is published') : fail('workflow.tag-release', 'a tag-release job (needs the build job, contents: write) must create the v<version> tag on the built commit through git/refs'));
  // Nothing may defeat the gate: no continue-on-error anywhere, no condition on the two checks,
  // and the only condition on the tag job is the one that keeps test builds untagged.
  const stepOf = (name: string) => {
    const at = wf.indexOf(name);
    if (at < 0) return '';
    const rest = wf.slice(at + name.length);
    const end = rest.search(/\n\s+- name:|\n  \S/);
    return end < 0 ? rest : rest.slice(0, end);
  };
  const guarded = ['Previous release is tagged', 'Previous-release gate', 'Import the Apple Developer certificates', 'Build the Sync app (release)', 'Dry-run the package', 'Build, sign and notarize the .pkg', 'Publish the installer to the releases repository'].filter((n) => !stepOf(`- name: ${n}`) || /^\s+if:/m.test(stepOf(`- name: ${n}`)));
  const tagAt = wf.search(/\n  tag-release:/);
  const tagIfs = (tagAt >= 0 ? wf.slice(tagAt) : '').split('\n').filter((l) => /^\s+if:/.test(l)).map((l) => l.trim());
  const tagCheck = wf.search(/check:previous-release --check-tagged/);
  const defeated = [
    ...(/continue-on-error/.test(wf) ? ['continue-on-error is set'] : []),
    ...guarded.map((n) => `"${n}" is missing or has an if: condition`),
    ...(tagIfs.length === 1 && tagIfs[0] === 'if: ${{ !inputs.skip_notarization }}' ? [] : ['tag-release must have exactly the condition `if: ${{ !inputs.skip_notarization }}`']),
    ...(/always\(\)|failure\(\)|cancelled\(\)/.test(wf) ? ['always()/failure()/cancelled() is used'] : []),
    ...(tagCheck >= 0 && tagCheck < wf.search(/repository:\s*NodeSpaceAI\/nodespace-core/) ? [] : ['the tagged check must run before the core checkout']),
  ];
  out.push(defeated.length ? fail('workflow.gate-not-defeated', defeated.join('; ')) : ok('workflow.gate-not-defeated', 'nothing defeats the gate or the tag job; test builds are not tagged'));
  return out;
}

export function checkScripts(raw: Pick<Sources, 'pkgLib' | 'buildPkg' | 'buildApp'>): Finding[] {
  const out: Finding[] = [];
  const strip = (t: string) => t.split('\n').filter((l) => !/^\s*#/.test(l)).join('\n');
  const s = { pkgLib: strip(raw.pkgLib), buildPkg: strip(raw.buildPkg), buildApp: strip(raw.buildApp) };
  const sign = s.pkgLib.slice(s.pkgLib.indexOf('ns_sign_bundle()'));
  const calls = sign.split('\n').filter((l) => /\bcodesign --force\b/.test(l));
  const allHardened = calls.length >= 3 && calls.every((l) => l.includes('--options runtime') && l.includes('--timestamp'));
  out.push(allHardened ? ok('scripts.hardened-runtime', 'every codesign call uses the hardened runtime and a secure timestamp') : fail('scripts.hardened-runtime', 'ns_sign_bundle must sign with --options runtime --timestamp (notarization requires both)'));
  out.push(/productbuild[\s\S]*--sign "\$APPLE_INSTALLER_IDENTITY" --timestamp/.test(s.buildPkg) ? ok('scripts.productbuild', 'the package is signed with the installer identity and a timestamp') : fail('scripts.productbuild', 'productbuild must sign with --sign "$APPLE_INSTALLER_IDENTITY" --timestamp'));
  const notary = ['notarytool submit', '--wait', 'xcrun stapler staple', 'spctl --assess --type install'].filter((t) => !s.buildPkg.includes(t));
  out.push(notary.length ? fail('scripts.notarize', `build-sync-pkg.sh lacks: ${notary.join(', ')}`) : ok('scripts.notarize', 'notarize, wait, staple and the Gatekeeper assessment are all present'));
  const IDENTITY = /Developer ID (Application|Installer): [^"']*\([A-Z0-9]{10}\)/; // a full name with a team id
  const literal = [['pkg-lib.sh', s.pkgLib], ['build-sync-pkg.sh', s.buildPkg], ['build-sync-app.sh', s.buildApp]].filter(([, t]) =>
    t.split('\n').some((l) => IDENTITY.test(l) && !/^\s*#/.test(l)),
  );
  out.push(literal.length ? fail('scripts.no-identity-literal', `a certificate identity is hardcoded in ${literal.map(([n]) => n).join(', ')}`) : ok('scripts.no-identity-literal', 'no certificate identity is hardcoded in the scripts'));
  out.push(/unset .*APPLE_SIGNING_IDENTITY/.test(s.buildApp) ? ok('scripts.app-unsigned', 'the app build unsets the signing environment (the pkg step signs)') : fail('scripts.app-unsigned', 'build-sync-app.sh must unset the Apple signing variables so tauri build does not sign or notarize'));
  return out;
}

export function checkConfig(s: Pick<Sources, 'tauriConf' | 'appCargo' | 'manifests' | 'appFileExists'>): { findings: Finding[]; minMacos: string; pin: string | null } {
  const out: Finding[] = [];
  let conf: any = {};
  try {
    conf = JSON.parse(s.tauriConf);
  } catch {
    out.push(fail('tauri.parse', 'app/tauri.conf.json is not valid JSON'));
  }
  const bundle = conf.bundle ?? {};
  const minMacos: string = bundle.macOS?.minimumSystemVersion ?? '';
  out.push(minMacos ? ok('tauri.min-macos', `minimum macOS ${minMacos}`) : fail('tauri.min-macos', 'bundle.macOS.minimumSystemVersion is unset'));
  out.push(conf.identifier === 'com.nodespace.desktop' ? ok('tauri.identifier', 'bundle identifier is com.nodespace.desktop (replaces core\'s app in place)') : fail('tauri.identifier', `bundle identifier is '${conf.identifier}', expected com.nodespace.desktop`));
  const bins: string[] = bundle.externalBin ?? [];
  const want = ['binaries/nodespaced', 'binaries/nodespace', 'binaries/nodespace-skill-installer', 'binaries/nodespace-update-helper'];
  const missingBins = want.filter((b) => !bins.includes(b));
  out.push(missingBins.length ? fail('tauri.external-bin', `externalBin lacks ${missingBins.join(', ')}`) : ok('tauri.external-bin', 'the daemon, CLI, skill installer and update helper sidecars are bundled'));
  const res: string[] = bundle.resources ?? [];
  out.push(res.some((r) => r.startsWith('resources/models')) && res.some((r) => r.startsWith('resources/skill')) ? ok('tauri.resources', 'the model and skill resources are bundled') : fail('tauri.resources', 'bundle.resources must include resources/models and resources/skill'));
  const ent: string | undefined = bundle.macOS?.entitlements;
  out.push(!ent || s.appFileExists(ent) ? ok('tauri.entitlements', ent ? `entitlements file ${ent} exists` : "no entitlements configured (core ships none either; hardened runtime is applied by the pkg script)") : fail('tauri.entitlements', `bundle.macOS.entitlements names ${ent}, which does not exist`));
  const version = s.appCargo.split(/^\[/m).find((x) => x.startsWith('package]'))?.match(/^version\s*=\s*"([^"]+)"/m)?.[1];
  out.push(version && conf.version === version ? ok('version', `the bundle version equals app/Cargo.toml (${version})`) : fail('version', `app/tauri.conf.json version '${conf.version}' differs from app/Cargo.toml '${version}' (bun scripts/gen-sync-tauri-conf.ts)`));
  let pin: string | null = null;
  try {
    pin = pinnedRev(s.manifests);
    out.push(ok('pin', `one core pin in all manifests (${pin.slice(0, 9)})`));
  } catch (e) {
    out.push(fail('pin', (e as Error).message));
  }
  return { findings: out, minMacos, pin };
}

// ── Orchestration ───────────────────────────────────────────────────────────────────────────

function ghNames(path: string, key: 'secrets' | 'variables'): Set<string> | null {
  const p = Bun.spawnSync(['gh', 'api', '--paginate', path, '-q', `.${key}[].name`], { stdout: 'pipe', stderr: 'pipe' });
  if (p.exitCode !== 0) return null;
  return new Set(p.stdout.toString().split('\n').map((l) => l.trim()).filter(Boolean));
}

function listNames(kind: 'secret' | 'variable'): Set<string> | null {
  const key = kind === 'secret' ? 'secrets' : 'variables';
  const repo = ghNames(`repos/${SLUG}/actions/${key}`, key);
  const org = ghNames(`repos/${SLUG}/actions/organization-${key}`, key);
  if (repo === null && org === null) return null;
  return new Set([...(repo ?? []), ...(org ?? [])]);
}

export function run(argv: string[], env: Record<string, string | undefined> = process.env): Finding[] {
  const envMode = argv.includes('--env');
  const offline = argv.includes('--offline');
  const src = loadSources();
  const findings: Finding[] = [];
  const cfg = checkConfig(src);
  findings.push(...cfg.findings, ...checkWorkflow(src.workflow, cfg.minMacos), ...checkScripts(src));

  if (envMode) {
    findings.push(checkP12('APPLE_CERTIFICATE', env.APPLE_CERTIFICATE), checkNonEmpty('APPLE_CERTIFICATE_PASSWORD', env.APPLE_CERTIFICATE_PASSWORD));
    findings.push(checkP12('APPLE_INSTALLER_CERTIFICATE', env.APPLE_INSTALLER_CERTIFICATE), checkNonEmpty('APPLE_INSTALLER_CERTIFICATE_PASSWORD', env.APPLE_INSTALLER_CERTIFICATE_PASSWORD));
    for (const n of ['APPLE_ID', 'APPLE_PASSWORD', 'APPLE_TEAM_ID', 'RELEASES_REPO_PAT', 'CLOUDFLARE_API_TOKEN', 'CLOUDFLARE_DEV_API_TOKEN']) findings.push(checkNonEmpty(n, env[n]));
    findings.push(...checkDevWorker(env));
    findings.push(...checkIdentities(env), checkAnonKey(env.SYNC_ANON_KEY), ...checkReleaseConfig(env));
  } else if (!offline) {
    findings.push(...checkNames('secret', listNames('secret')), ...checkNames('variable', listNames('variable')));
  }

  const repoName = checkReleasesRepoName(env.RELEASES_REPO);
  findings.push(repoName);
  if (!offline && repoName.level === 'ok') {
    const repo = env.RELEASES_REPO?.trim() || DEFAULT_RELEASES_REPO;
    // Read-only: one GET of the repository, with the publishing token inside the workflow.
    findings.push(...checkReleasesRepoInfo(repo, ghRepoInfo(repo, envMode ? env.RELEASES_REPO_PAT : undefined), envMode));
  }

  if (!offline && cfg.pin) {
    const p = Bun.spawnSync(['git', 'ls-remote', '--tags', CORE_GIT], { stdout: 'pipe', stderr: 'pipe' });
    findings.push(p.exitCode === 0 ? checkCoreRelease(cfg.pin, parseTags(p.stdout.toString())) : warn('core-release', 'could not list core tags (git ls-remote failed)'));
  }
  return findings;
}

if (import.meta.main) {
  const findings = run(process.argv.slice(2));
  for (const f of findings) console.log(`[${f.level === 'ok' ? ' ok ' : f.level === 'warn' ? 'warn' : 'FAIL'}] ${f.message}`);
  const failed = findings.filter((f) => f.level === 'fail').length;
  const warned = findings.filter((f) => f.level === 'warn').length;
  console.log(`\n${findings.length} checks: ${failed} failed, ${warned} warnings`);
  process.exit(failed ? 1 : 0);
}
