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
