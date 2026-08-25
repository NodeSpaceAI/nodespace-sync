#!/usr/bin/env bun

/**
 * Points git at this repo's tracked hook directory.
 *
 * The hooks themselves are tracked files (`.githooks/`), so they travel with
 * every checkout and every `git worktree add`. The one thing git will not take
 * from tracked content is the instruction to look there — `core.hooksPath` has
 * to be set in local config, which is what this script does. It runs from
 * `bun install` via the `prepare` lifecycle script, and can be re-run by hand
 * with `bun run hooks:install`.
 *
 * Local config is shared by every linked worktree of a clone, so setting it once
 * in any tree wires the gate for all of that clone's worktrees, including ones
 * created later.
 *
 * The script is idempotent and verifies what it wired, failing loudly if the
 * hook is missing or not executable rather than leaving a clone that believes it
 * is gated when it is not.
 */

import { $ } from "bun";
import { existsSync, rmSync, statSync } from "node:fs";
import { join } from "node:path";

const HOOKS_DIR = ".githooks";
const PRE_PUSH = join(HOOKS_DIR, "pre-push");

// Husky used to generate this wrapper directory and point `core.hooksPath` at
// it. Being generated and self-ignored, it was absent from every fresh worktree,
// which is what left worktree pushes ungated.
const GENERATED_HUSKY_WRAPPER = join(".husky", "_");

function fail(message: string, ...detail: string[]): never {
  console.error(`\n✗ git hooks: ${message}`);
  for (const line of detail) {
    console.error(`  ${line}`);
  }
  console.error("");
  process.exit(1);
}

const repoRoot = (await $`git rev-parse --show-toplevel`.nothrow().quiet()).stdout
  .toString()
  .trim();

if (!repoRoot) {
  // A source tarball or a vendored copy is not a git checkout; there is nothing
  // to wire and nothing is wrong. Do not fail the install.
  console.log("git hooks: not a git checkout — skipping hook wiring.");
  process.exit(0);
}

process.chdir(repoRoot);

if (!existsSync(PRE_PUSH)) {
  fail(
    `${PRE_PUSH} is missing.`,
    "The pre-push test gate is a tracked file; a checkout without it is incomplete.",
  );
}

// Git silently ignores a hook it cannot execute, which is the exact failure mode
// this wiring exists to eliminate. Git tracks the executable bit, so a checkout
// should always have it — check anyway rather than assume. Windows checkouts
// carry no POSIX permission bits and Git for Windows does not need them, so the
// check would only ever be a false alarm there.
if (process.platform !== "win32" && (statSync(PRE_PUSH).mode & 0o111) === 0) {
  fail(
    `${PRE_PUSH} is not executable — git would ignore it.`,
    `Restore it with: chmod +x ${PRE_PUSH} && git update-index --chmod=+x ${PRE_PUSH}`,
  );
}

// Read the effective value rather than the local one: a worktree-scoped setting
// would shadow local config, and reporting success while git consults a
// different directory is the kind of quiet wrongness this whole change is about.
async function effectiveHooksPath(): Promise<string> {
  return (await $`git config --get core.hooksPath`.nothrow().quiet()).stdout.toString().trim();
}

const before = await effectiveHooksPath();

if (before !== HOOKS_DIR) {
  const result = await $`git config --local core.hooksPath ${HOOKS_DIR}`.nothrow().quiet();
  if (result.exitCode !== 0) {
    fail(
      `could not set core.hooksPath to ${HOOKS_DIR}.`,
      result.stderr.toString().trim(),
      `Set it by hand with: git config --local core.hooksPath ${HOOKS_DIR}`,
    );
  }
}

const after = await effectiveHooksPath();

if (after !== HOOKS_DIR) {
  fail(
    `core.hooksPath is '${after}', not '${HOOKS_DIR}' — the gate would not run.`,
    "Something outside local config is overriding it — check `git config --show-origin --get-all core.hooksPath`",
    "and any worktree-scoped or global setting.",
  );
}

console.log(
  before === after
    ? `git hooks: core.hooksPath already ${HOOKS_DIR} (pre-push test gate active).`
    : `git hooks: core.hooksPath ${before || "(unset)"} → ${HOOKS_DIR} (pre-push test gate active).`,
);

if (existsSync(join(GENERATED_HUSKY_WRAPPER, "h"))) {
  rmSync(GENERATED_HUSKY_WRAPPER, { recursive: true, force: true });
  console.log(`git hooks: removed the stale generated ${GENERATED_HUSKY_WRAPPER} wrapper.`);
}
