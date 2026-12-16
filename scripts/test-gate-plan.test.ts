import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, normalize } from "path";
import { describe, expect, test } from "bun:test";
import { spawnSync } from "child_process";
import { $ } from "bun";
import { IMPORT_CHECK_ARGS, APP_PACKAGE, RELEASE_BUILT_PACKAGES, standaloneCheckArgs, gateEnv, APP_PREREQUISITES, missingPrerequisites, planGate } from "./test-gate-plan";

describe("planGate", () => {
  test("runs the whole workspace when nothing is missing", () => {
    expect(planGate([])).toEqual({
      args: ["test", "--workspace"],
      clippyArgs: ["clippy", "--workspace", "--all-targets", "--", "-D", "warnings"],
      notice: null,
    });
  });

  test("excludes only the app package and says so when a prerequisite is missing", () => {
    const plan = planGate([APP_PREREQUISITES[0]]);
    expect(plan.args).toEqual(["test", "--workspace", "--exclude", APP_PACKAGE]);
    // Only the app crate leaves the lint run: the plugin and the daemon do not need `.core/`.
    expect(plan.clippyArgs).toEqual(["clippy", "--workspace", "--exclude", APP_PACKAGE, "--all-targets", "--", "-D", "warnings"]);
    expect(plan.notice).toContain("SKIPPED");
    expect(plan.notice).toContain(APP_PACKAGE);
    expect(plan.notice).toContain(APP_PREREQUISITES[0]);
  });
});

describe("the lint run", () => {
  test("denies warnings in every target, test code included, with or without the app crate", () => {
    for (const missing of [[], [APP_PREREQUISITES[0]]]) {
      const args = planGate(missing).clippyArgs;
      expect(args.slice(0, 2)).toEqual(["clippy", "--workspace"]);
      expect(args.slice(args.indexOf("--all-targets"))).toEqual(["--all-targets", "--", "-D", "warnings"]);
    }
  });

  test("test-gate.ts runs the plan's lint arguments", () => {
    const gate = readFileSync(join(import.meta.dir, "test-gate.ts"), "utf8");
    expect(gate).toContain("plan.clippyArgs");
  });

  test("the plugin crate needs nothing from .core/ to be linted", () => {
    // The app crate is the only package the prerequisites exist for; the plugin's build script
    // reads only its own permissions and the daemon's proto.
    const build = readFileSync(join(import.meta.dir, "..", "app", "plugin", "build.rs"), "utf8");
    expect(build).not.toContain(".core");
    expect(planGate([APP_PREREQUISITES[0]]).clippyArgs).not.toContain("tauri-plugin-nodespace-sync");
  });
});

describe("missingPrerequisites", () => {
  test("reports every prerequisite when none exists", () => {
    expect(missingPrerequisites("/r", () => false)).toEqual(APP_PREREQUISITES);
  });
  test("reports nothing when all exist", () => {
    expect(missingPrerequisites("/r", () => true)).toEqual([]);
  });
  test("reports only the absent one, resolved under the root", () => {
    const seen: string[] = [];
    const out = missingPrerequisites("/r", (p) => {
      seen.push(p);
      return !p.endsWith("32x32.png");
    });
    expect(out).toEqual([APP_PREREQUISITES[1]]);
    expect(seen[0]).toBe("/r/" + APP_PREREQUISITES[0]);
  });
});

describe("prerequisites", () => {
  test("match app/tauri.conf.json (frontendDist and every bundle icon)", () => {
    const conf = JSON.parse(readFileSync(join(import.meta.dir, "..", "app", "tauri.conf.json"), "utf8"));
    const fromConf = [conf.build.frontendDist, ...conf.bundle.icon].map((p: string) =>
      normalize(join("app", p)),
    );
    expect([...APP_PREREQUISITES].sort()).toEqual(fromConf.sort());
  });

  test("a root containing a space is resolved, not URL-encoded", () => {
    const root = join(mkdtempSync(join(tmpdir(), "gate ")), "r");
    for (const p of APP_PREREQUISITES) {
      mkdirSync(join(root, p, ".."), { recursive: true });
      writeFileSync(join(root, p), "");
    }
    expect(missingPrerequisites(root)).toEqual([]);
  });

  test("the notice names every missing path", () => {
    const notice = planGate(APP_PREREQUISITES).notice!;
    for (const p of APP_PREREQUISITES) expect(notice).toContain(p);
  });
});

describe("the frontend import-boundary step", () => {
  const repo = join(import.meta.dir, "..");
  const check = (root: string) => spawnSync("bun", [...IMPORT_CHECK_ARGS, root], { cwd: repo, encoding: "utf8" });
  const tree = (text: string) => {
    const root = mkdtempSync(join(tmpdir(), "gate-imports-"));
    mkdirSync(root, { recursive: true });
    writeFileSync(join(root, "a.ts"), text);
    return root;
  };

  test("test-gate.ts runs it before the cargo steps", () => {
    const gate = readFileSync(join(import.meta.dir, "test-gate.ts"), "utf8");
    const at = gate.indexOf("IMPORT_CHECK_ARGS}`");
    expect(at).toBeGreaterThan(-1);
    expect(at).toBeLessThan(gate.indexOf("plan.args}`"));
  });

  test("it fails on a violating import and passes on a clean one", () => {
    const bad = check(tree("import x from '../../.core/y';"));
    expect(bad.status).toBe(1);
    expect(bad.stderr).toContain("outside the frontend root");
    expect(check(tree("import { onMount } from 'svelte';")).status).toBe(0);
  });

  test("it passes on the real Sync frontend", () => {
    expect(spawnSync("bun", IMPORT_CHECK_ARGS, { cwd: repo }).status).toBe(0);
  });
});

describe("the gate's child environment", () => {
  test("forces CPU over an absent or conflicting value and leaves everything else alone", () => {
    expect(gateEnv({ PATH: "/bin" })).toEqual({ PATH: "/bin", NODESPACE_FORCE_CPU: "1" });
    expect(gateEnv({ NODESPACE_FORCE_CPU: "0", HOME: "/h" })).toEqual({ NODESPACE_FORCE_CPU: "1", HOME: "/h" });
  });

  test("a child started with it sees the variable", async () => {
    const out = await $`sh -c 'printf %s "$NODESPACE_FORCE_CPU"'`.env(gateEnv({ NODESPACE_FORCE_CPU: "0" })).text();
    expect(out).toBe("1");
  });

  test("test-gate.ts starts every child with it", () => {
    const gate = readFileSync(join(import.meta.dir, "test-gate.ts"), "utf8");
    const spawns = gate.match(/\$`[^`]*`/g) ?? [];
    expect(spawns.length).toBe(4);
    for (const spawn of spawns) {
      expect(gate).toContain(`${spawn}.env(env)`);
    }
    expect(gate).toContain("gateEnv(process.env)");
  });
});

describe("the standalone checks", () => {
  test("one `cargo check -p <package>` per package, never several in one call", () => {
    expect(standaloneCheckArgs()).toEqual(RELEASE_BUILT_PACKAGES.map((p) => ["check", "-p", p]));
    for (const args of standaloneCheckArgs()) expect(args).not.toContain("--all-targets");
  });

  test("cover every package the build script builds with `cargo build -p`", () => {
    const build = readFileSync(join(import.meta.dir, "build-sync-app.sh"), "utf8");
    const built = [...build.matchAll(/cargo build \$CARGO_PROFILE_FLAG -p (\S+)/g)].map((m) => m[1]);
    expect(built.length).toBeGreaterThan(0);
    expect([...RELEASE_BUILT_PACKAGES].sort()).toEqual([...built].sort());
  });

  test("test-gate.ts runs them before the workspace tests", () => {
    const gate = readFileSync(join(import.meta.dir, "test-gate.ts"), "utf8");
    expect(gate.indexOf("standaloneCheckArgs()")).toBeGreaterThan(-1);
    expect(gate.indexOf("standaloneCheckArgs()")).toBeLessThan(gate.indexOf("plan.args"));
  });
});
