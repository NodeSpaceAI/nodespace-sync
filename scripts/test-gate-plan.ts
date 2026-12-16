/**
 * Decides what the pre-push gate's `cargo test` and `cargo clippy` cover (scripts/test-gate.ts).
 *
 * The app crate (`nodespace-sync-app`) expands `tauri::generate_context!()`, which reads the
 * icons and the built frontend out of the git-ignored `.core/` checkout of core. Without them
 * the crate does not compile, so `cargo test --workspace` fails in a fresh worktree or a clone
 * that never built `.core/`. The app crate's tests and the frontend checks run in the canary,
 * which has `.core/`; the gate covers everything else and says what it left out.
 *
 * Clippy covers the same set with `--all-targets -- -D warnings`, so test code is linted too. The
 * daemon and the plugin crate (`tauri-plugin-nodespace-sync`) do not read `.core/`, so they are
 * linted in every tree; only the app crate waits for `.core/`. (The canary runs `cargo check`,
 * not clippy, so nothing else would catch a lint in the plugin.)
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

/** Arguments after `bun` for the Sync frontend import-boundary check, the first step of the gate. */
export const IMPORT_CHECK_ARGS = ["scripts/check-sync-frontend-imports.ts"];

/**
 * The packages scripts/build-sync-app.sh builds one at a time (`cargo build -p <name>`), so each is
 * compiled with only its own manifest's features. `cargo test --workspace` and clippy compile the
 * whole workspace at once, where cargo unifies features across crates: a feature one crate forgot
 * to ask for (a tokio `macros` the update crate used without declaring) is switched on by another
 * and the gap stays hidden until the release builds the crate alone. Checked separately, never
 * with several `-p` in one call (that unifies them again), and without `--all-targets` so
 * dev-dependency features do not leak in. Keep in step with the `cargo build ... -p` lines of the
 * build script (scripts/test-gate-plan.test.ts compares them).
 */
export const RELEASE_BUILT_PACKAGES = ["nodespaced-sync", "nodespace-sync-update"];

/** Arguments after `cargo` for each standalone check, one per release-built package. */
export function standaloneCheckArgs(): string[][] {
  return RELEASE_BUILT_PACKAGES.map((p) => ["check", "-p", p]);
}

export interface GatePlan {
  /** Arguments after `cargo` for the tests. */
  args: string[];
  /** Arguments after `cargo` for the lint run: warnings are errors, test code included. */
  clippyArgs: string[];
  /** One-line notice for the output, or null when nothing is skipped. */
  notice: string | null;
}

/** Pure: `missing` lists the app prerequisites that do not exist. */
export function planGate(missing: string[]): GatePlan {
  const lint = ["--all-targets", "--", "-D", "warnings"];
  if (missing.length === 0) {
    return { args: ["test", "--workspace"], clippyArgs: ["clippy", "--workspace", ...lint], notice: null };
  }
  return {
    args: ["test", "--workspace", "--exclude", APP_PACKAGE],
    clippyArgs: ["clippy", "--workspace", "--exclude", APP_PACKAGE, ...lint],
    notice:
      `SKIPPED ${APP_PACKAGE} tests and clippy: ${missing.join(", ")} not found (core checkout .core/ ` +
      `with its frontend built). They run in the canary (bun run canary); to run them ` +
      `here, set up .core/ as described in CLAUDE.md.`,
  };
}

export function missingPrerequisites(root: string, exists: (p: string) => boolean = existsSync): string[] {
  return APP_PREREQUISITES.filter((p) => !exists(join(root, p)));
}

/**
 * Environment the gate adds to every child process it starts. Core's switch makes the embedding
 * model load with an empty device list, so daemon tests never offload it to the GPU. Set
 * unconditionally: a caller that forgets to export it, or exports another value, still gets CPU.
 */
export const GATE_ENV = { NODESPACE_FORCE_CPU: "1" } as const;

/** Pure: `base` with the gate's variables laid over it; nothing else is touched. */
export function gateEnv(base: Record<string, string | undefined>): Record<string, string | undefined> {
  return { ...base, ...GATE_ENV };
}
