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
import { IMPORT_CHECK_ARGS, gateEnv, missingPrerequisites, planGate, standaloneCheckArgs } from "./test-gate-plan";
import { acquireGateLock, DISABLE_ENV_VAR, formatBusyRefusal, isPidAlive, MACHINE_LOCK_PATH, MACHINE_SLOT_WHAT, registerLockRelease } from "./gate-lock";

/**
 * How long the gate waits for the machine slot before refusing the push. Core's merge gate holds
 * the slot for up to about an hour and queues ahead of this gate, so the wait is long; past it the
 * push is refused rather than run beside another heavy run (which is what the slot prevents).
 */
const MACHINE_SLOT_WAIT_CAP_MS = 2 * 60 * 60 * 1000;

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

// The Rust suite runs a daemon per test with the embedding model and uses every core, as core's
// merge gate and `test:changed` do, so it takes the machine slot they share (gate-lock.ts): heavy
// runs on this machine queue instead of running beside one another and timing each other out.
const machineSlot = await acquireGateLock({
  lockPath: MACHINE_LOCK_PATH,
  what: MACHINE_SLOT_WHAT,
  kind: "nodespace-sync pre-push gate",
  shared: true,
  maxWaitMs: MACHINE_SLOT_WAIT_CAP_MS,
  quietTimeout: true,
});
if (!machineSlot.held && !process.env[DISABLE_ENV_VAR]) {
  const holder = machineSlot.lastHolder;
  console.error(formatBusyRefusal("machine slot", holder, "push again", Date.now(), holder !== null && !isPidAlive(holder.pid)));
  console.error("  Push blocked — the test suite did NOT run.\n");
  process.exit(1);
}
registerLockRelease(machineSlot);

// `--workspace` covers the `nodespaced-sync` daemon, the app crate and the app plugin, for the tests and for clippy. The app
// crate needs core's built frontend in `.core/` to compile (see test-gate-plan.ts); without it
// it is excluded, loudly, and the canary covers it.
// Every child below runs with the gate's environment (CPU-only embedding model).
const env = gateEnv(process.env);
const plan = planGate(missingPrerequisites(fileURLToPath(new URL("..", import.meta.url))));
if (plan.notice) console.warn(`\n⚠ ${plan.notice}`);
await run(`bun ${IMPORT_CHECK_ARGS.join(" ")}`, () => $`bun ${IMPORT_CHECK_ARGS}`.env(env));
// Each package the release builds on its own is checked on its own: the workspace runs below
// unify cargo features and would hide a feature a crate uses but does not declare.
for (const args of standaloneCheckArgs()) {
  await run(`cargo ${args.join(" ")}`, () => $`cargo ${args}`.env(env));
}
await run(`cargo ${plan.args.join(" ")}`, () => $`cargo ${plan.args}`.env(env));
await run(`cargo ${plan.clippyArgs.join(" ")}`, () => $`cargo ${plan.clippyArgs}`.env(env));
if (plan.notice) console.warn(`\n⚠ ${plan.notice}`);
