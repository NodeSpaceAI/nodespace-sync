#!/usr/bin/env bun

/**
 * Local pre-push test gate (mirrors nodespace-core's ADR-047 gate).
 *
 * Runs the Sync frontend import-boundary check (a fast script), then the Rust test suite and clippy (`-D warnings`, all targets) before code leaves the machine (the app crate only when core's
 * frontend checkout `.core/` is present; see test-gate-plan.ts). This repo has NO CI
 * runner for tests — this hook is the only gate. Sync defects live in
 * reconnect/replay/convergence paths where a regression doesn't crash, it
 * quietly drops, duplicates, or fails to converge a write, so "we'd notice
 * immediately" does not hold here; a pre-push gate is where that protection
 * pays for itself.
 *
 * Invoked by `.githooks/pre-push`, which is a tracked file in a tracked
 * directory: it is present in every checkout and in every tree made by
 * `git worktree add`, with no install or generation step in between.
 * `core.hooksPath` points at that directory and is inherited by every linked
 * worktree of a clone; `scripts/install-git-hooks.ts` sets it, and `bun install`
 * runs that script. It is still a local gate rather than a server-side backstop
 * — a clone that has never had its hooks wired is not gated — but every hook
 * path that does run says so, loudly, one way or the other.
 *
 * Bypass: git push --no-verify. Reserved for WIP Handoff Commits (see
 * CLAUDE.md) — multi-session work, approaching context limits, a natural
 * breakpoint, or before a risky change. Not a general-purpose escape hatch for
 * "the suite is slow right now."
 */

import { $ } from "bun";
import { fileURLToPath } from "url";
import { IMPORT_CHECK_ARGS, gateEnv, missingPrerequisites, planGate } from "./test-gate-plan";

async function run(label: string, cmd: () => Promise<unknown>) {
  console.log(`\n▶ ${label}`);
  try {
    await cmd();
  } catch {
    console.error(`\n✗ ${label} failed — push blocked.`);
    console.error("  Fix the failure, or if this is a WIP Handoff Commit (see CLAUDE.md),");
    console.error("  bypass with: git push --no-verify\n");
    process.exit(1);
  }
}

// `--workspace` covers the `nodespaced-sync` daemon, the app crate and the app plugin, for the tests and for clippy. The app
// crate needs core's built frontend in `.core/` to compile (see test-gate-plan.ts); without it
// it is excluded, loudly, and the canary covers it.
// Every child below runs with the gate's environment (CPU-only embedding model).
const env = gateEnv(process.env);
const plan = planGate(missingPrerequisites(fileURLToPath(new URL("..", import.meta.url))));
if (plan.notice) console.warn(`\n⚠ ${plan.notice}`);
await run(`bun ${IMPORT_CHECK_ARGS.join(" ")}`, () => $`bun ${IMPORT_CHECK_ARGS}`.env(env));
await run(`cargo ${plan.args.join(" ")}`, () => $`cargo ${plan.args}`.env(env));
await run(`cargo ${plan.clippyArgs.join(" ")}`, () => $`cargo ${plan.clippyArgs}`.env(env));
if (plan.notice) console.warn(`\n⚠ ${plan.notice}`);
