import { describe, expect, test } from "bun:test";
import {
  appendToTestsModule, failed, judge, packageVersion, parseFacts, parsePushFacts, parseSchemaFact, previousVersion, previousRealVersion, isTestBuild, versionsAtOrBelow, renderTable, resolvePreviousRef, violations, type Fact,
} from "./lib/previous-release";

const fact = (over: Partial<Fact> = {}): Fact => ({
  per_row: false, case: "c", variant: "new", kind: "node", halted: false, applied: true, parked: 0,
  status: null, fingerprint_equal: true, replay_halted: false, ...over,
});

describe("violations", () => {
  test("the same behaviour as the baseline passes", () => {
    expect(violations(fact(), fact({ variant: "baseline" }))).toEqual([]);
  });
  test("a row only the new data makes the old build park fails, naming the status text", () => {
    const v = violations(fact({ applied: false, parked: 1, status: "Waiting for fields: text.zzz" }), fact({ variant: "baseline" }));
    expect(v.join("|")).toContain("parks 1 more");
    expect(v.join("|")).toContain("Waiting for fields: text.zzz");
  });
  test("a row parked the same way with or without the new data passes", () => {
    const parked = { applied: false, parked: 1, status: "Waiting for fields: text.zzz", fingerprint_equal: undefined };
    expect(violations(fact(parked), fact({ ...parked, variant: "baseline" }))).toEqual([]);
  });
  test("a different status text fails even when both park", () => {
    const a = { applied: false, parked: 1, fingerprint_equal: undefined };
    expect(violations(fact({ ...a, status: "Problem: x" }), fact({ ...a, status: "Waiting: x", variant: "baseline" })).length).toBeGreaterThan(0);
  });
  test("a halt, a replay halt, a lost apply and a fingerprint difference each fail", () => {
    const base = fact({ variant: "baseline" });
    expect(violations(fact({ halted: true }), base)).toContain("the pull halts");
    expect(violations(fact({ replay_halted: true }), base)).toContain("a replay of the row halts");
    expect(violations(fact({ applied: false }), base)).toContain("the row is not applied");
    expect(violations(fact({ fingerprint_equal: false }), base)).toContain("the stored node does not re-fingerprint equal to the row");
  });
});

describe("edge cases", () => {
  const edge = (over: Partial<Fact> = {}): Fact => fact({ kind: "edge", expect: "ignored_by_old_build", applied: false, fingerprint_equal: undefined, after_edit_applied: false, after_edit_end_props: [{}, {}], expect_remove: "removed", delete_halted: false, after_delete_held: false, delete_by_id_halted: false, after_delete_by_id_held: false, status_after_delete: null, ...over });
  const base = (over: Partial<Fact> = {}): Fact => edge({ variant: "baseline", expect: "applied", applied: true, after_edit_applied: true, ...over });
  test("a kind the old build drops passes only when it is recorded as ignored", () => {
    expect(violations(edge(), base())).toEqual([]);
  });
  test("a drop that was recorded as applied fails: it cannot pass by matching its baseline", () => {
    expect(violations(edge({ expect: "applied" }), base()).join("|")).toContain("not applied");
  });
  test("an edge the old build now applies fails until the new outcome is recorded", () => {
    expect(violations(edge({ applied: true, after_edit_applied: true }), base()).join("|")).toContain("now applies this kind");
  });
  test("an edge case without an expectation, and an unknown readback, fail", () => {
    expect(violations(edge({ expect: undefined }), base()).join("|")).toContain("no expected outcome");
    expect(violations(edge({ applied: null }), base()).join("|")).toContain("now applies this kind");
  });
  test("a local edit that changes the edge, or the pushed ends, fails", () => {
    expect(violations(edge({ after_edit_applied: true }), base()).join("|")).toContain("local edit");
    expect(violations(edge({ after_edit_end_props: [{ x: 1 }, {}] }), base()).join("|")).toContain("pushes of the two ends");
  });
  test("a previous release that would push the kind fails, and a missing push result fails closed", () => {
    const facts = [false, true].flatMap((per_row) => [edge({ case: "k", per_row }), base({ case: "k", per_row })]);
    expect(judge(facts, ["k"], [{ case: "k", kind: "tasks", builds_a_row: false }]).every((r) => r.verdict === "pass")).toBe(true);
    expect(judge(facts, ["k"], [{ case: "k", kind: "tasks", builds_a_row: true }]).some((r) => r.verdict === "FAIL")).toBe(true);
    expect(judge(facts, ["k"], []).some((r) => r.verdict === "FAIL")).toBe(true);
  });
  test("a removal that halts, changes the status, or leaves the edge held fails; a mention is expected to stay", () => {
    expect(violations(edge({ delete_halted: true }), base()).join("|")).toContain("halts");
    expect(violations(edge({ delete_by_id_halted: true }), base()).join("|")).toContain("halts");
    expect(violations(edge({ status_after_delete: "Waiting for fields: x" }), base()).join("|")).toContain("status text");
    expect(violations(edge({ after_delete_held: true }), base()).join("|")).toContain("expected removed");
    expect(violations(edge({ after_delete_by_id_held: true }), base()).join("|")).toContain("expected removed");
    expect(violations(edge({ expect_remove: undefined }), base()).join("|")).toContain("removal");
    const kept = { expect_remove: "kept_by_content" as const, expect: "applied" as const, applied: true, after_edit_applied: true };
    expect(violations(edge({ ...kept, after_delete_held: true, after_delete_by_id_held: true }), base()).filter((v) => v.includes("removal"))).toEqual([]);
    expect(violations(edge({ ...kept, after_delete_held: false, after_delete_by_id_held: true }), base()).join("|")).toContain("expected kept");
  });
  test("a previous release that would send a created or a removed edge of a new kind fails", () => {
    const facts = [false, true].flatMap((per_row) => [edge({ case: "k", per_row }), base({ case: "k", per_row })]);
    const push = (over: object) => [{ case: "k", kind: "tasks", builds_a_row: false, upsert_attempted: false, delete_attempted: false, ...over }];
    expect(judge(facts, ["k"], push({})).every((r) => r.verdict === "pass")).toBe(true);
    expect(judge(facts, ["k"], push({ upsert_attempted: true })).some((r) => r.verdict === "FAIL")).toBe(true);
    expect(judge(facts, ["k"], push({ delete_attempted: true })).some((r) => r.verdict === "FAIL")).toBe(true);
  });
  test("push facts are read out of cargo's noise", () => {
    expect(parsePushFacts('running\nCOMPAT_PUSH {"case":"k","kind":"tasks","builds_a_row":false}\n')).toEqual([{ case: "k", kind: "tasks", builds_a_row: false }]);
  });
});

describe("packageVersion", () => {
  test("reads the version of the package table only", () => {
    expect(packageVersion('[package]\nname = "x"\nversion = "0.1.9"\n\n[dependencies]\nfoo = { version = "9.9.9" }\n')).toBe("0.1.9");
    expect(packageVersion('[dependencies]\nversion = "1.2.3"\n[package]\nname = "x"\nversion = "0.1.9"\n')).toBe("0.1.9");
  });
  test("a version that is not x.y.z, or none in the package table, is none", () => {
    expect(packageVersion('[package]\nversion = "0.1"\n')).toBeNull();
    expect(packageVersion('[package]\nversion = "0.1.9-rc1"\n')).toBeNull();
    expect(packageVersion('[package]\nname = "x"\n[dependencies]\nversion = "1.2.3"\n')).toBeNull();
  });
});

describe("judge and failed", () => {
  const both = (label: string, over: Partial<Fact>) =>
    [false, true].flatMap((per_row) => [fact({ case: label, per_row, ...over }), fact({ case: label, per_row, variant: "baseline" })]);
  const schema = { direction: "previous_opens_next" as const, opened: true, error: null, wire_level_upgraded: true, wire_level: 3 };
  test("everything equal passes", () => {
    const rows = judge(both("a", {}), ["a"]);
    expect(failed(rows, schema, true)).toBe(false);
  });
  test("a case with no result fails closed", () => {
    expect(failed(judge([], ["a"]), schema, true)).toBe(true);
  });
  test("a schema the old build refuses, a level it reads as behind, or this build refusing the old database fail", () => {
    const rows = judge(both("a", {}), ["a"]);
    expect(failed(rows, { ...schema, opened: false, error: "clash" }, true)).toBe(true);
    expect(failed(rows, { ...schema, wire_level_upgraded: false }, true)).toBe(true);
    expect(failed(rows, schema, false)).toBe(true);
    expect(failed(rows, schema, null)).toBe(true);
    expect(failed(rows, null, true)).toBe(true);
  });
  test("the table names the row and the status text of a failure", () => {
    const rows = judge(both("bad_row", { applied: false, parked: 1, status: "Waiting for fields: text.zzz" }), ["bad_row"]);
    const table = renderTable("0.1.9", rows, schema, true);
    expect(table).toContain("bad_row");
    expect(table).toContain("FAIL");
    expect(table).toContain("Waiting for fields: text.zzz");
  });
});

describe("the table", () => {
  const schema = { direction: "previous_opens_next" as const, opened: true, error: null, wire_level_upgraded: true, wire_level: 3 };
  test("says what the old build would push back", () => {
    const same = fact({ stored_props: { a: 1 }, push_props: { a: 1 } });
    const less = fact({ stored_props: { a: 1 }, push_props: {} });
    const t = (f: Fact) => renderTable("0.1.9", judge([f, { ...f, variant: "baseline" }, { ...f, per_row: true }, { ...f, per_row: true, variant: "baseline" }], ["c"]), schema, true);
    expect(t(same)).toContain("pushes back what it holds");
    expect(t(less)).toContain("pushes back less than it holds");
  });
  test("names why a row failed", () => {
    const f = fact({ halted: true });
    const rows = judge([f, { ...f, variant: "baseline", halted: false }, { ...f, per_row: true }, { ...f, per_row: true, variant: "baseline", halted: false }], ["c"]);
    expect(renderTable("0.1.9", rows, schema, true)).toContain("FAIL: the pull halts");
  });
});

describe("the harness output", () => {
  test("fact lines are read out of cargo's noise", () => {
    const out = `running 1 test\nCOMPAT ${JSON.stringify(fact())}\nCOMPAT_SCHEMA {"direction":"previous_opens_next","opened":true,"error":null,"wire_level_upgraded":true,"wire_level":3}\nok`;
    expect(parseFacts(out)).toHaveLength(1);
    expect(parseSchemaFact(out)?.wire_level).toBe(3);
    expect(parseSchemaFact("nothing")).toBeNull();
  });
});

describe("previousVersion", () => {
  const published = ["v0.1.5", "v0.1.9", "v0.1.10", "v0.1.8"];
  test("the highest published version at or below the tree's version", () => {
    expect(previousVersion(published, "0.1.9")).toBe("0.1.9");
    expect(previousVersion(published, "0.1.10")).toBe("0.1.10");
    expect(previousVersion(published, "0.1.11")).toBe("0.1.10");
    expect(previousVersion(published, "0.1.7")).toBe("0.1.5");
  });
  test("compares numerically, not as text", () => {
    expect(previousVersion(["v0.1.9", "v0.1.10"], "0.1.12")).toBe("0.1.10");
  });
  test("nothing published, or a version that does not parse, finds none", () => {
    expect(previousVersion([], "0.1.9")).toBeNull();
    expect(previousVersion(published, "next")).toBeNull();
    expect(previousVersion(["latest"], "0.1.9")).toBeNull();
  });
});

describe("test builds are skipped when finding the previous release", () => {
  const notes: Record<string, string> = {
    "0.1.15": "Sync 0.1.15. Signed, NOT notarized (Apple notarization was unavailable for this build).",
    "0.1.14": "Sync 0.1.14. Test build, not a real release.\n\n| table |",
    "0.1.13": "Sync 0.1.13. Signed and notarized by Apple.",
    "0.1.12": "Sync 0.1.12. Signed and notarized by Apple.",
  };
  const published = ["v0.1.12", "v0.1.15", "v0.1.13", "v0.1.14"];
  const notesOf = async (v: string) => notes[v] ?? "";
  test("recognises both markers and not a notarized release", () => {
    expect(isTestBuild(notes["0.1.15"])).toBe(true);
    expect(isTestBuild(notes["0.1.14"])).toBe(true);
    expect(isTestBuild(notes["0.1.13"])).toBe(false);
  });
  test("orders everything at or below the current version, highest first", () => {
    expect(versionsAtOrBelow(published, "0.1.14")).toEqual(["0.1.14", "0.1.13", "0.1.12"]);
    expect(versionsAtOrBelow(published, "next")).toEqual([]);
  });
  test("skips test builds down to the newest real release", async () => {
    expect(await previousRealVersion(published, "0.1.16", notesOf)).toBe("0.1.13");
    expect(await previousRealVersion(published, "0.1.13", notesOf)).toBe("0.1.13");
    expect(await previousRealVersion(published, "0.1.12", notesOf)).toBe("0.1.12");
  });
  test("only test builds, or nothing published, finds none", async () => {
    expect(await previousRealVersion(["v0.1.15"], "0.1.16", notesOf)).toBeNull();
    expect(await previousRealVersion([], "0.1.16", notesOf)).toBeNull();
  });
  test("a numeric, not textual, order", async () => {
    expect(await previousRealVersion(["v0.1.9", "v0.1.10"], "0.1.12", async () => "")).toBe("0.1.10");
  });
});

describe("resolvePreviousRef", () => {
  test("a tag is the exact answer, even when other commits set the version", () => {
    expect(resolvePreviousRef("0.1.9", "dd38843", ["3f4d176"], false)).toEqual({ ref: "dd38843", exact: true });
  });
  test("no tag is an error that names the commands, unless a guess is allowed", () => {
    expect(() => resolvePreviousRef("0.1.9", null, ["3f4d176"], false)).toThrow(/git tag v0\.1\.9/);
    expect(resolvePreviousRef("0.1.9", null, ["new", "3f4d176"], true)).toEqual({ ref: "3f4d176", exact: false });
    expect(() => resolvePreviousRef("0.1.9", null, [], true)).toThrow(/no commit sets/);
  });
});

describe("appendToTestsModule", () => {
  test("inserts before the closing brace of the module", () => {
    expect(appendToTestsModule("mod tests {\n fn a() {}\n}\n", "\n fn b() {}\n")).toBe("mod tests {\n fn a() {}\n\n fn b() {}\n}\n");
  });
  test("refuses a source that does not end in a brace", () => {
    expect(() => appendToTestsModule("mod tests {", "x")).toThrow();
  });
});
