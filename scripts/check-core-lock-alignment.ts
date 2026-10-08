#!/usr/bin/env bun
/**
 * The Sync app must resolve the same Tauri-family and tonic versions as core's Cargo.lock at
 * the pin (ADR-082 section 4.6), so the app is never built on a release of either that core
 * has not run. Two lockfiles resolve independently, and a newer compatible release appears in
 * Sync's the day it is published: this check compares them.
 *
 *   bun scripts/check-core-lock-alignment.ts [<core-checkout>] [--fix]
 *
 * The checkout defaults to <repo>/.core. The family is `tauri*`, `wry`, `tao`, `muda`,
 * `tray-icon` and `tonic`. A crate only Sync uses (the Sync plugin) is not compared. Exit 1
 * and the `cargo update --precise` commands that align them when they differ; with `--fix`
 * the script runs those commands itself (bun run bump:core-rev does so after a bump).
 */
import { readFileSync } from 'fs';
import { dirname, join, resolve } from 'path';

export const FAMILY = /^(tauri|wry$|tao$|muda$|tray-icon$|tonic$)/;

export type Versions = Map<string, Set<string>>;

export function lockVersions(lockText: string): Versions {
  const out: Versions = new Map();
  for (const block of lockText.split('[[package]]').slice(1)) {
    const name = block.match(/^name = "(.+)"/m)?.[1];
    const version = block.match(/^version = "(.+)"/m)?.[1];
    if (name && version && FAMILY.test(name)) (out.get(name) ?? out.set(name, new Set()).get(name)!).add(version);
  }
  return out;
}

export interface Mismatch {
  name: string;
  /** The versions Sync resolves that core's lock does not have. */
  extra: string[];
  coreVersions: string[];
}

export function findMismatches(ours: Versions, theirs: Versions): Mismatch[] {
  const out: Mismatch[] = [];
  for (const [name, versions] of ours) {
    const core = theirs.get(name);
    if (!core) continue; // a crate core does not use
    const extra = [...versions].filter((v) => !core.has(v));
    if (extra.length) out.push({ name, extra, coreVersions: [...core] });
  }
  return out.sort((a, b) => a.name.localeCompare(b.name));
}

/** Whether `a` and `b` are semver-compatible: the same major, or for 0.x the same minor. */
export function compatible(a: string, b: string): boolean {
  const [a0, a1] = a.split('.');
  const [b0, b1] = b.split('.');
  return a0 === b0 && (a0 !== '0' || a1 === b1);
}

/**
 * The cargo commands that align each mismatch. Core's lock may hold several versions of a
 * crate (two `tao`s); the one semver-compatible with Sync's is the target. Null where that is
 * not exactly one version.
 */
export function fixCommands(mismatches: Mismatch[]): (string[] | null)[] {
  return mismatches.flatMap((m) =>
    m.extra.map((v) => {
      const targets = m.coreVersions.filter((c) => compatible(c, v));
      return targets.length === 1 ? ['cargo', 'update', '-p', `${m.name}@${v}`, '--precise', targets[0]] : null;
    }),
  );
}

export function describe(m: Mismatch): string {
  return `${m.name}: sync resolves ${m.extra.join(', ')}, core's lock has ${m.coreVersions.join(', ')}`;
}

/** Compares the two lockfiles; returns the mismatches and how many crates were compared. */
export function compareLocks(syncLock: string, coreLock: string): { mismatches: Mismatch[]; compared: number } {
  const ours = lockVersions(syncLock);
  const theirs = lockVersions(coreLock);
  return { mismatches: findMismatches(ours, theirs), compared: [...ours.keys()].filter((n) => theirs.has(n)).length };
}

if (import.meta.main) {
  const repo = dirname(import.meta.dir);
  const args = process.argv.slice(2);
  const fix = args.includes('--fix');
  const core = resolve(args.find((a) => !a.startsWith('--')) ?? join(repo, '.core'));
  const read = () => compareLocks(readFileSync(join(repo, 'Cargo.lock'), 'utf8'), readFileSync(join(core, 'Cargo.lock'), 'utf8'));
  let { mismatches, compared } = read();
  if (mismatches.length && fix) {
    // An update can fail until another has run (a crate pins its siblings), so repeat the
    // passes while they make progress.
    for (let pass = 0; pass < 5 && mismatches.length; pass++) {
      const before = mismatches.length;
      for (const cmd of fixCommands(mismatches)) {
        if (!cmd) continue;
        console.log(`+ ${cmd.join(' ')}`);
        Bun.spawnSync(cmd, { cwd: repo, stdout: 'inherit', stderr: 'inherit' });
      }
      ({ mismatches, compared } = read());
      if (mismatches.length >= before) break;
    }
  }
  if (mismatches.length === 0) {
    console.log(`tauri family and tonic match core's Cargo.lock (${compared} crates compared)`);
    process.exit(0);
  }
  console.error(`${mismatches.length} crate(s) differ from core's Cargo.lock at the pin:`);
  for (const m of mismatches) console.error(`  ${describe(m)}`);
  const cmds = fixCommands(mismatches);
  console.error('to align them (or run this script with --fix):');
  for (const c of cmds) console.error(c ? `  ${c.join(' ')}` : '  (no single compatible version in the core lock: align by hand)');
  process.exit(1);
}
