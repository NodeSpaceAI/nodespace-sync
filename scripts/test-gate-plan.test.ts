import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, normalize } from "path";
import { describe, expect, test } from "bun:test";
import { APP_PACKAGE, APP_PREREQUISITES, missingPrerequisites, planGate } from "./test-gate-plan";

describe("planGate", () => {
  test("runs the whole workspace when nothing is missing", () => {
    expect(planGate([])).toEqual({ args: ["test", "--workspace"], notice: null });
  });

  test("excludes only the app package and says so when a prerequisite is missing", () => {
    const plan = planGate([APP_PREREQUISITES[0]]);
    expect(plan.args).toEqual(["test", "--workspace", "--exclude", APP_PACKAGE]);
    expect(plan.notice).toContain("SKIPPED");
    expect(plan.notice).toContain(APP_PACKAGE);
    expect(plan.notice).toContain(APP_PREREQUISITES[0]);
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
