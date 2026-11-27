// Pure parts of the previous-release gate (scripts/check-previous-release.ts): finding the
// previous release, reading the harness output, comparing a case with its baseline, and
// printing the table. No process, no network, so scripts/check-previous-release.test.ts can
// exercise each with a good input and a broken one.

/** One fact line the harness prints for a (mode, case, variant). */
export interface Fact {
  per_row: boolean;
  case: string;
  variant: "new" | "baseline";
  kind: "node" | "edge";
  halted: boolean;
  error?: string;
  applied: boolean | null;
  parked: number;
  status: string | null;
  fingerprint_equal?: boolean;
  stored_props?: unknown;
  push_props?: unknown;
  after_edit_push_props?: unknown;
  edit_failed?: string;
  replay_halted: boolean;
}

export interface SchemaFact {
  direction: "previous_opens_next";
  opened: boolean;
  error: string | null;
  wire_level_upgraded: boolean;
  wire_level: number;
}

export function parseFacts(output: string): Fact[] {
  const facts: Fact[] = [];
  for (const line of output.split("\n")) {
    const i = line.indexOf("COMPAT {");
    if (i >= 0) facts.push(JSON.parse(line.slice(i + "COMPAT ".length)));
  }
  return facts;
}

export function parseSchemaFact(output: string): SchemaFact | null {
  for (const line of output.split("\n")) {
    const i = line.indexOf("COMPAT_SCHEMA {");
    if (i >= 0) return JSON.parse(line.slice(i + "COMPAT_SCHEMA ".length));
  }
  return null;
}

/** What the new data adds to the previous release's own baseline for the same row. */
export function violations(next: Fact, base: Fact): string[] {
  const out: string[] = [];
  if (next.halted && !base.halted) out.push("the pull halts");
  if (next.replay_halted && !base.replay_halted) out.push("a replay of the row halts");
  if (next.parked > base.parked) out.push(`parks ${next.parked - base.parked} more row(s)`);
  if (next.status !== base.status) {
    out.push(`status text changes: ${JSON.stringify(base.status)} -> ${JSON.stringify(next.status)}`);
  }
  if (base.applied === true && next.applied !== true) out.push("the row is not applied");
  if (base.fingerprint_equal === true && next.fingerprint_equal !== true) {
    out.push("the stored node does not re-fingerprint equal to the row");
  }
  return out;
}

export interface Row {
  label: string;
  kind: string;
  mode: string;
  behaviour: string;
  verdict: "pass" | "FAIL";
  problems: string[];
}

function describe(f: Fact): string {
  const parts = [f.applied === null ? "edge accepted" : f.applied ? "applied" : "not applied"];
  parts.push(f.parked === 0 ? "nothing parked" : `${f.parked} parked (${f.status ?? "no status"})`);
  if (f.halted) parts.push(`pull HALTED${f.error ? " (" + f.error + ")" : ""}`);
  if (f.fingerprint_equal !== undefined) parts.push(f.fingerprint_equal ? "fingerprint equal" : "fingerprint DIFFERS");
  if (f.push_props !== undefined && f.stored_props !== undefined) {
    parts.push(JSON.stringify(f.push_props) === JSON.stringify(f.stored_props) ? "pushes back what it holds" : "pushes back less than it holds");
  }
  return parts.join("; ");
}

/** Pair every new fact with its baseline and judge it. Fails closed on a missing pair. */
export function judge(facts: Fact[], expectedCases: string[]): Row[] {
  const rows: Row[] = [];
  for (const label of expectedCases) {
    for (const per_row of [false, true]) {
      const next = facts.find((f) => f.case === label && f.per_row === per_row && f.variant === "new");
      const base = facts.find((f) => f.case === label && f.per_row === per_row && f.variant === "baseline");
      const mode = per_row ? "single-row apply" : "batched apply";
      if (!next || !base) {
        rows.push({ label, kind: "?", mode, behaviour: "no result from the previous release's harness", verdict: "FAIL", problems: ["no result"] });
        continue;
      }
      const problems = violations(next, base);
      rows.push({ label, kind: next.kind, mode, behaviour: describe(next), verdict: problems.length ? "FAIL" : "pass", problems });
    }
  }
  return rows;
}

export function renderTable(previous: string, rows: Row[], schema: SchemaFact | null, newOpensPrevious: boolean | null): string {
  const lines = [
    `Previous release ${previous}: how its apply code handles what this build writes (CPU, in-process).`,
    "",
    "| New data | Old device behaviour | How verified | Result |",
    "| --- | --- | --- | --- |",
  ];
  for (const r of rows) {
    lines.push(`| ${r.kind} \`${r.label}\` | ${r.behaviour} | ${r.mode}, replay | ${r.verdict === "pass" ? "pass" : "FAIL: " + r.problems.join("; ")} |`);
  }
  const s = schema;
  lines.push(
    `| declared state and settings fields, wire level ${s?.wire_level ?? "?"} | ${s ? (s.opened ? "opens a database this build wrote" : "REFUSES it: " + s.error) + "; " + (s.wire_level_upgraded ? "reads the workspace level as upgraded" : "reads the workspace level as NOT upgraded") : "no result"} | bind (prepare_database) on a database carrying the declarations | ${s && s.opened && s.wire_level_upgraded ? "pass" : "FAIL"} |`,
    `| the previous release's declared fields and wire level | ${newOpensPrevious === null ? "no result" : newOpensPrevious ? "this build opens a database the previous release wrote" : "this build REFUSES it"} | bind (prepare_database) in this build | ${newOpensPrevious ? "pass" : "FAIL"} |`,
  );
  return lines.join("\n");
}

export function failed(rows: Row[], schema: SchemaFact | null, newOpensPrevious: boolean | null): boolean {
  return rows.some((r) => r.verdict === "FAIL") || !schema || !schema.opened || !schema.wire_level_upgraded || newOpensPrevious !== true;
}

// ── Finding the previous release ───────────────────────────────────────────────────────────

export function parseVersion(v: string): number[] | null {
  const m = /^v?(\d+(?:\.\d+){1,3})$/.exec(v.trim());
  return m ? m[1].split(".").map(Number) : null;
}

export function compareVersions(a: number[], b: number[]): number {
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    const d = (a[i] ?? 0) - (b[i] ?? 0);
    if (d) return d;
  }
  return 0;
}

/**
 * The previous release: the highest published version that is not newer than the version in
 * app/Cargo.toml. Equal means the bump is still pending (the version in the tree is already
 * out), so the build about to ship is compared with the one in users' hands.
 */
export function previousVersion(published: string[], current: string): string | null {
  const cur = parseVersion(current);
  if (!cur) return null;
  let best: { v: string; n: number[] } | null = null;
  for (const v of published) {
    const n = parseVersion(v);
    if (!n || compareVersions(n, cur) > 0) continue;
    if (!best || compareVersions(n, best.n) > 0) best = { v: v.replace(/^v/, ""), n };
  }
  return best?.v ?? null;
}

/** Append `harness` inside the final closing brace of a Rust source's last `mod tests`. */
export function appendToTestsModule(src: string, harness: string): string {
  const trimmed = src.trimEnd();
  if (!trimmed.endsWith("}")) throw new Error("unexpected end of source");
  return trimmed.slice(0, -1) + harness + "}\n";
}
