#!/usr/bin/env bun
/**
 * NodeSpace Sync — bump the pinned nodespace-core git revision.
 *
 * The sync crate depends on nodespace-core (and its sibling crates
 * nodespace-daemon / nodespace-agent / nodespace-nlp-engine) by an EXACT git
 * revision, pinned in five places across two manifests: Cargo.toml and
 * nodespaced-sync/Cargo.toml. Bumping them by hand is an error-prone find-and-
 * replace ritual — miss one line and the workspace silently builds two copies of
 * core at different revisions. This script advances all five pins atomically and
 * refreshes the (tracked) lockfile so the transitive graph is captured.
 *
 * Usage:
 *   bun run bump:core-rev                 # bump to the current tip of core's main
 *   bun run bump:core-rev <rev|ref>       # bump to an explicit 40-hex rev, or a
 *                                         #   branch/tag name (resolved via ls-remote)
 *
 * The pin is an exact revision on purpose — more reproducible than a moving tag.
 * After the bump, review `git diff`, run `cargo test`, then commit both manifests
 * and Cargo.lock together.
 */

import { $ } from 'bun';
import { readFileSync, writeFileSync, renameSync } from 'fs';
import { dirname, join } from 'path';

const CORE_GIT = 'https://github.com/NodeSpaceAI/nodespace-core.git';
const REPO_ROOT = dirname(import.meta.dir);
const MANIFESTS = [
  join(REPO_ROOT, 'Cargo.toml'),
  join(REPO_ROOT, 'nodespaced-sync', 'Cargo.toml'),
];

const args = process.argv.slice(2);

if (args.includes('--help') || args.includes('-h')) {
  console.log(
    [
      'Bump the pinned nodespace-core git revision across all five pins.',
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
await $`cargo update -p nodespace-core -p nodespace-daemon -p nodespace-agent -p nodespace-nlp-engine`.cwd(
  REPO_ROOT,
);

console.log();
console.log('Bumped core pin:');
console.log(`  ${oldRev} -> ${newRev}`);
console.log(
  "Review 'git diff', run 'cargo test', then commit the manifests and Cargo.lock.",
);
