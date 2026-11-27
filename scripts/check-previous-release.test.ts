import { describe, expect, test } from "bun:test";
import {
  appendToTestsModule, failed, judge, parseFacts, parseSchemaFact, previousVersion, renderTable, violations, type Fact,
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

describe("appendToTestsModule", () => {
  test("inserts before the closing brace of the module", () => {
    expect(appendToTestsModule("mod tests {\n fn a() {}\n}\n", "\n fn b() {}\n")).toBe("mod tests {\n fn a() {}\n\n fn b() {}\n}\n");
  });
  test("refuses a source that does not end in a brace", () => {
    expect(() => appendToTestsModule("mod tests {", "x")).toThrow();
  });
});
