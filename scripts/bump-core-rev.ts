#!/usr/bin/env bun
/**
 * NodeSpace Sync — bump the pinned nodespace-core git revision.
 *
 * The sync crates depend on nodespace-core (and its sibling crates
 * nodespace-daemon / nodespace-agent / nodespace-nlp-engine / nodespace-proto / nodespace-app-lib /
 * nodespace-app-build) by an EXACT git revision, pinned in eight places across three
 * manifests: Cargo.toml, nodespaced-sync/Cargo.toml and app/Cargo.toml. Bumping them by
 * hand is an error-prone find-and-replace ritual — miss one line and the workspace silently
 * builds two copies of core at different revisions. This script advances all eight pins
 * atomically and refreshes the (tracked) lockfile so the transitive graph is captured.
 *
 * The app needs two more steps that depend on a checkout of core AT THE NEW PIN (<repo>/.core;
 * see scripts/build-sync-app.sh). When that checkout exists the script moves it to the new rev
 * and runs them; when it does not, it prints them:
 *   - align the Tauri-family and tonic versions in Cargo.lock to core's
 *     (scripts/check-core-lock-alignment.ts --fix),
 *   - regenerate app/tauri.conf.json and app/Info.sync.plist (scripts/gen-sync-tauri-conf.ts).
 *
 * Usage:
 *   bun run bump:core-rev                 # bump to the current tip of core's main
 *   bun run bump:core-rev <rev> --pins-only   # pins and Cargo.lock only (the canary's mode)
 *   bun run bump:core-rev <rev|ref>       # bump to an explicit 40-hex rev, or a
 *                                         #   branch/tag name (resolved via ls-remote)
 *
 * The pin is an exact revision on purpose — more reproducible than a moving tag.
 * After the bump, review `git diff`, run `cargo test`, then commit both manifests
 * and Cargo.lock together.
 */

import { $ } from 'bun';
import { existsSync, readFileSync, writeFileSync, renameSync } from 'fs';
import { dirname, join } from 'path';

const CORE_GIT = 'https://github.com/NodeSpaceAI/nodespace-core.git';
const REPO_ROOT = dirname(import.meta.dir);
const MANIFESTS = [
  join(REPO_ROOT, 'Cargo.toml'),
  join(REPO_ROOT, 'nodespaced-sync', 'Cargo.toml'),
  join(REPO_ROOT, 'app', 'Cargo.toml'),
];
const CORE_CHECKOUT = join(REPO_ROOT, '.core');

const rawArgs = process.argv.slice(2);
// `--pins-only` moves the pins and the lockfile and nothing else. The canary uses it: it runs
// the app steps itself, as checks, and they must not have rewritten the generated files first.
const pinsOnly = rawArgs.includes('--pins-only');
const args = rawArgs.filter((a) => a !== '--pins-only');

if (args.includes('--help') || args.includes('-h')) {
  console.log(
    [
      'Bump the pinned nodespace-core git revision across all eight pins.',
      '',
      'Usage:',
      '  bun run bump:core-rev              bump to the current tip of core\'s main',
      '  bun run bump:core-rev <rev|ref>    bump to an explicit 40-hex rev, or a',
      '                                     branch/tag name (resolved via ls-remote)',
    ].join('\n'),
  );
  process.exit(0);
}

// Resolve the target revision to a full 40-hex commit sha.
const target = args[0] ?? 'main';
let newRev: string;
if (/^[0-9a-f]{40}$/.test(target)) {
  newRev = target;
} else {
  console.log(`Resolving '${target}' on ${CORE_GIT} ...`);
  const lsRemote = await $`git ls-remote ${CORE_GIT} ${target}`.text();
  newRev = lsRemote.split('\n')[0]?.split(/\s+/)[0] ?? '';
  if (!newRev) {
    console.error(`error: could not resolve ref '${target}' on core`);
    process.exit(1);
  }
}

// Every core pin currently shares one revision; capture it for the summary.
const pinPattern = /nodespace-core\.git", rev = "([0-9a-f]{40})"/;
let oldRev = '';
for (const manifest of MANIFESTS) {
  const match = readFileSync(manifest, 'utf8').match(pinPattern);
  if (match) {
    oldRev = match[1];
    break;
  }
}

if (oldRev === newRev) {
  console.log(`core already pinned at ${newRev} — nothing to bump.`);
  process.exit(0);
}

// Rewrite only lines that pin the core repo by rev, in place. Matching the full
// 'nodespace-core.git", rev = "<40hex>"' pattern avoids touching any unrelated
// git dependency.
const rewritePattern = /(nodespace-core\.git", rev = ")[0-9a-f]{40}(")/g;
for (const manifest of MANIFESTS) {
  const contents = readFileSync(manifest, 'utf8');
  // Write to a sibling temp file and rename, so a mid-write interruption cannot
  // truncate the manifest — the rename is atomic on the same filesystem.
  const tmp = `${manifest}.tmp`;
  writeFileSync(tmp, contents.replace(rewritePattern, `$1${newRev}$2`));
  renameSync(tmp, manifest);
}

// Refresh the tracked lockfile so the transitive graph matches the new pins.
console.log('Updating lockfile ...');
await $`cargo update -p nodespace-core -p nodespace-daemon -p nodespace-agent -p nodespace-nlp-engine -p nodespace-app-lib -p nodespace-app-build -p nodespace-proto`.cwd(
  REPO_ROOT,
);

// The app's generated files and lock alignment need core at the new pin.
const appSteps = [
  'bun scripts/check-core-lock-alignment.ts --fix',
  'bun scripts/gen-sync-tauri-conf.ts',
];
if (!pinsOnly) {
  if (existsSync(join(CORE_CHECKOUT, '.git'))) {
    console.log('Moving .core to the new pin ...');
    await $`git -C ${CORE_CHECKOUT} fetch -q origin ${newRev}`;
    await $`git -C ${CORE_CHECKOUT} -c core.hooksPath=/dev/null checkout -q --detach ${newRev}`;
    for (const step of appSteps) {
      console.log(`+ ${step}`);
      await $`bun ${step.split(' ').slice(1)}`.cwd(REPO_ROOT);
    }
  } else {
    console.log();
    console.log('No core checkout at .core. To finish the app part of the bump, clone core there,');
    console.log(`check out ${newRev}, and run:`);
    for (const step of appSteps) console.log(`  ${step}`);
  }
}

console.log();
console.log('Bumped core pin:');
console.log(`  ${oldRev} -> ${newRev}`);
console.log(
  "Review 'git diff', run 'cargo test', then commit the manifests, Cargo.lock and the generated app files.",
);
