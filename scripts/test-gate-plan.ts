/**
 * Decides what the pre-push gate's `cargo test` covers (scripts/test-gate.ts).
 *
 * The app crate (`nodespace-sync-app`) expands `tauri::generate_context!()`, which reads the
 * icons and the built frontend out of the git-ignored `.core/` checkout of core. Without them
 * the crate does not compile, so `cargo test --workspace` fails in a fresh worktree or a clone
 * that never built `.core/`. The app crate's tests and the frontend checks run in the canary,
 * which has `.core/`; the gate covers everything else and says what it left out.
 */

import { existsSync } from "fs";
import { join } from "path";

/** The package whose build needs core's frontend and icons. */
export const APP_PACKAGE = "nodespace-sync-app";

/** Paths (relative to the repo root) the app crate's build reads from `.core/`. */
export const APP_PREREQUISITES = [
  ".core/packages/desktop-app/build",
  ".core/packages/desktop-app/src-tauri/icons/32x32.png",
  ".core/packages/desktop-app/src-tauri/icons/128x128.png",
  ".core/packages/desktop-app/src-tauri/icons/128x128@2x.png",
  ".core/packages/desktop-app/src-tauri/icons/icon.icns",
  ".core/packages/desktop-app/src-tauri/icons/icon.ico",
];
// scripts/test-gate-plan.test.ts fails when this list drifts from app/tauri.conf.json
// (`build.frontendDist` and every `bundle.icon`).

export interface GatePlan {
  /** Arguments after `cargo`. */
  args: string[];
  /** One-line notice for the output, or null when nothing is skipped. */
  notice: string | null;
}

/** Pure: `missing` lists the app prerequisites that do not exist. */
export function planGate(missing: string[]): GatePlan {
  if (missing.length === 0) return { args: ["test", "--workspace"], notice: null };
  return {
    args: ["test", "--workspace", "--exclude", APP_PACKAGE],
    notice:
      `SKIPPED ${APP_PACKAGE} tests: ${missing.join(", ")} not found (core checkout .core/ ` +
      `with its frontend built). They run in the canary (bun run canary); to run them ` +
      `here, set up .core/ as described in CLAUDE.md.`,
  };
}

export function missingPrerequisites(root: string, exists: (p: string) => boolean = existsSync): string[] {
  return APP_PREREQUISITES.filter((p) => !exists(join(root, p)));
}
