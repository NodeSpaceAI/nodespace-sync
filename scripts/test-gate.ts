#!/usr/bin/env bun

/**
 * Local pre-push test gate (mirrors nodespace-core's ADR-047 gate).
 *
 * Runs the Rust test suite before code leaves the machine. This repo has NO CI
 * runner for tests — this hook is the only gate. Sync defects live in
 * reconnect/replay/convergence paths where a regression doesn't crash, it
 * quietly drops, duplicates, or fails to converge a write, so "we'd notice
 * immediately" does not hold here; a pre-push gate is where that protection
 * pays for itself.
 *
 * This gate only activates once Husky has wired it in via the `prepare` script
 * (i.e. after `bun install`). It is a local convenience, not a server-side
 * enforcement backstop — a push from a machine that never ran `bun install` is
 * not gated.
 *
 * Bypass: git push --no-verify. Reserved for WIP Handoff Commits (see
 * CLAUDE.md) — multi-session work, approaching context limits, a natural
 * breakpoint, or before a risky change. Not a general-purpose escape hatch for
 * "the suite is slow right now."
 */

import { $ } from "bun";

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

// `--workspace` covers both the `nodespace-sync` root crate and `nodespaced-pro`.
await run("cargo test --workspace", () => $`cargo test --workspace`);
