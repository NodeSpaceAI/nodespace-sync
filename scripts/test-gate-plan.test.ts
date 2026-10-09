import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, normalize } from "path";
import { describe, expect, test } from "bun:test";
import { APP_PACKAGE, APP_PREREQUISITES, missingPrerequisites, planGate } from "./test-gate-plan";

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
