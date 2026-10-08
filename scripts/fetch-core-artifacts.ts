#!/usr/bin/env bun
/**
 * Fetches the core artifacts the Sync app bundles but does not build: core's `nodespace` CLI,
 * the skill installer and the skill installer's resources, as published on core's release
 * (ADR-082 section 6; "the CLI is core's CLI from the same core release"). No second core
 * build, and no source dependency on core's CLI or skill packages.
 *
 *   bun scripts/fetch-core-artifacts.ts [--release <tag>] [--target <triple>] [--core-dir <dir>]
 *
 * It stages, under app/ (git-ignored, as Tauri's externalBin/resources expect):
 *   binaries/nodespace-<triple>                 the CLI
 *   binaries/nodespace-skill-installer-<triple> the skill installer
 *   resources/skill/                            the installer's resources (SKILL.md, plugins, ...)
 * and verifies each download against the release's SHA256SUMS before using it.
 *
 * The release is the tag of the pinned core checkout. A pin that is not at a release tag
 * (core main, as the canary and local builds use) is refused unless `--release` names the
 * release to take the artifacts from; that is a local-build convenience and prints a warning,
 * since the artifacts are then not those of the pin. A release build uses the tag.
 *
 * `--allow-other-release` is required for that (the build script passes it for debug builds
 * only). The checksums come from the same release page as the files: they catch a corrupt or
 * truncated download, not a tampered release.
 */
import { createHash } from 'crypto';
import { chmodSync, existsSync, mkdirSync, renameSync, rmSync, writeFileSync } from 'fs';
import { dirname, join, resolve } from 'path';

export const CORE_RELEASES = 'https://github.com/NodeSpaceAI/nodespace-core/releases/download';
const REPO = dirname(import.meta.dir);

/** The release assets for `triple`, and where each lands under app/. */
export function assets(triple: string): { asset: string; kind: 'binary' | 'resources'; dest: string }[] {
  return [
    { asset: `nodespace-${triple}`, kind: 'binary', dest: `binaries/nodespace-${triple}` },
    { asset: `nodespace-skill-installer-${triple}`, kind: 'binary', dest: `binaries/nodespace-skill-installer-${triple}` },
    { asset: `nodespace-skill-installer-resources-${triple}.tar.gz`, kind: 'resources', dest: 'resources/skill' },
  ];
}

/** `<sha256>  <name>` lines to a map. */
export function parseSums(text: string): Map<string, string> {
  const out = new Map<string, string>();
  for (const line of text.split('\n')) {
    const m = line.trim().match(/^([0-9a-f]{64})\s+\*?(\S+)$/);
    if (m) out.set(m[2], m[1]);
  }
  return out;
}

export function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

/** Throws unless `bytes` is the file `name` the sums list. */
export function verify(name: string, bytes: Uint8Array, sums: Map<string, string>): void {
  const expected = sums.get(name);
  if (!expected) throw new Error(`SHA256SUMS does not list ${name}`);
  const actual = sha256(bytes);
  if (actual !== expected) throw new Error(`${name}: sha256 ${actual} does not match the release's ${expected}`);
}

const RELEASE_TAG = /^v\d+\.\d+\.\d+$/;

/** The release to fetch from: the explicit one, else the pin's own tag. */
export function chooseRelease(explicit: string | undefined, tagAtPin: string | null): { tag: string; atPin: boolean } {
  if (explicit) {
    if (!RELEASE_TAG.test(explicit)) throw new Error(`--release must be a tag like v0.3.4, got '${explicit}'`);
    return { tag: explicit, atPin: tagAtPin === explicit };
  }
  if (tagAtPin && RELEASE_TAG.test(tagAtPin)) return { tag: tagAtPin, atPin: true };
  throw new Error(
    'the pinned core checkout is not at a release tag, so there is no release whose artifacts match it; ' +
      'pass --release <tag> for a local build (the CLI and skill installer then come from that release)',
  );
}

function hostTriple(): string {
  const p = Bun.spawnSync(['rustc', '-vV'], { stdout: 'pipe' });
  const m = p.stdout.toString().match(/^host: (.+)$/m);
  if (!m) throw new Error('could not read the host triple from rustc -vV');
  return m[1];
}

function tagAtHead(core: string): string | null {
  const p = Bun.spawnSync(['git', '-C', core, 'describe', '--tags', '--exact-match', 'HEAD'], { stdout: 'pipe', stderr: 'pipe' });
  return p.exitCode === 0 ? p.stdout.toString().trim() : null;
}

async function download(url: string): Promise<Uint8Array> {
  const response = await fetch(url, { redirect: 'follow', signal: AbortSignal.timeout(300_000) });
  if (!response.ok) throw new Error(`GET ${url}: ${response.status} ${response.statusText}`);
  return new Uint8Array(await response.arrayBuffer());
}

function flag(args: string[], name: string): string | undefined {
  const i = args.indexOf(name);
  if (i === -1) return undefined;
  const v = args[i + 1];
  if (!v || v.startsWith('--')) throw new Error(`${name} needs a value`);
  return v;
}

if (import.meta.main) {
  try {
    const args = process.argv.slice(2);
    const core = resolve(flag(args, '--core-dir') ?? join(REPO, '.core'));
    const triple = flag(args, '--target') ?? hostTriple();
    const { tag, atPin } = chooseRelease(flag(args, '--release'), tagAtHead(core));
    if (!atPin) {
      if (!args.includes('--allow-other-release')) {
        throw new Error(`${tag} is not the pinned core revision; pass --allow-other-release for a local build`);
      }
      console.warn(`warning: taking the CLI and skill installer from ${tag}, which is not the pinned core revision; fine for a local build, never for a release`);
    }
    const base = `${CORE_RELEASES}/${tag}`;
    const sums = parseSums(new TextDecoder().decode(await download(`${base}/SHA256SUMS`)));
    const app = join(REPO, 'app');
    for (const { asset, kind, dest } of assets(triple)) {
      const bytes = await download(`${base}/${asset}`);
      verify(asset, bytes, sums);
      if (kind === 'binary') {
        mkdirSync(join(app, 'binaries'), { recursive: true });
        const tmp = join(app, `${dest}.part`);
        writeFileSync(tmp, bytes);
        chmodSync(tmp, 0o755);
        renameSync(tmp, join(app, dest));
      } else {
        // Replace the staged skill wholesale so a file dropped from the release does not linger.
        const out = join(app, dest);
        rmSync(out, { recursive: true, force: true });
        mkdirSync(out, { recursive: true });
        const tarball = join(app, 'resources', `${asset}.part`);
        writeFileSync(tarball, bytes);
        const untar = Bun.spawnSync(['tar', '-xzf', tarball, '-C', out], { stderr: 'pipe' });
        rmSync(tarball, { force: true });
        if (untar.exitCode !== 0) throw new Error(`could not unpack ${asset}: ${untar.stderr.toString().trim()}`);
      }
      console.log(`staged ${asset} (${bytes.length} bytes) -> app/${dest}`);
    }
    if (!existsSync(join(app, 'resources/skill/SKILL.md'))) throw new Error('the skill resources did not contain SKILL.md');
  } catch (e) {
    console.error(`error: ${(e as Error).message}`);
    process.exit(1);
  }
}
