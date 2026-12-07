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
  /** An edge case's expected outcome on the previous release (see {@link Expect}). */
  expect?: Expect;
  /** After a person edits both ends on the old device: is the edge still (not) there. */
  after_edit_applied?: boolean | null;
  /** What the old device would push of the two ends after that edit. */
  after_edit_end_props?: unknown;
  /** After the workspace removes the edge (the whole row, then only its id). */
  expect_remove?: "removed" | "kept_by_content";
  delete_halted?: boolean;
  after_delete_held?: boolean;
  delete_by_id_halted?: boolean;
  after_delete_by_id_held?: boolean;
  status_after_delete?: string | null;
  parked: number;
  status: string | null;
  fingerprint_equal?: boolean;
  stored_props?: unknown;
  push_props?: unknown;
  after_edit_push_props?: unknown;
  edit_failed?: string;
  replay_halted: boolean;
}

/**
 * What the previous release does with an edge row: `applied` (it makes the edge) or
 * `ignored_by_old_build` (it does not know the kind and drops it without a park or a status:
 * the explicit, recorded outcome of a brand-new kind). Anything else is a gate failure, so a
 * silent drop cannot pass by comparing equal to its baseline.
 */
export type Expect = "applied" | "ignored_by_old_build";

/** What the previous release's push path says about an edge case (`COMPAT_PUSH` line). */
export interface PushFact {
  case: string;
  kind: string;
  builds_a_row: boolean;
  /** Would the previous release's live push send a created or changed edge of this kind. */
  upsert_attempted?: boolean;
  /** Would it send the removal of one. */
  delete_attempted?: boolean;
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

export function parsePushFacts(output: string): PushFact[] {
  const facts: PushFact[] = [];
  for (const line of output.split("\n")) {
    const i = line.indexOf("COMPAT_PUSH {");
    if (i >= 0) facts.push(JSON.parse(line.slice(i + "COMPAT_PUSH ".length)));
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
  if (next.kind === "edge") {
    // An edge is judged against its recorded expectation, not only its baseline: a kind the
    // old build drops compares equal to a baseline that is also accepted.
    if (next.expect === "applied" && next.applied !== true) out.push("the edge is not applied (expected: applied)");
    else if (next.expect === "ignored_by_old_build" && next.applied !== false) {
      out.push(`the previous release now applies this kind (${next.applied}); record the new outcome as expected`);
    } else if (next.expect !== "applied" && next.expect !== "ignored_by_old_build") {
      out.push("the edge case records no expected outcome");
    }
    if (next.after_edit_applied !== next.applied) out.push("a local edit on the old device changes whether it holds the edge");
    // A removal from the workspace: no halt, no status, and the edge is gone unless its source's
    // text still holds it (a mention: the content is the authority for which edges exist).
    if (next.delete_halted || next.delete_by_id_halted) out.push("a removal from the workspace halts the pull");
    if (next.status_after_delete !== (base.status_after_delete ?? null)) out.push("a removal changes the status text");
    const wantHeld = next.expect_remove === "kept_by_content";
    if (next.expect_remove !== "removed" && next.expect_remove !== "kept_by_content") out.push("the edge case records no expected outcome of a removal");
    else if (next.after_delete_held !== wantHeld || next.after_delete_by_id_held !== wantHeld) {
      out.push(`after a removal from the workspace the edge is held (by row: ${next.after_delete_held}, by id: ${next.after_delete_by_id_held}), expected ${wantHeld ? "kept" : "removed"}`);
    }
    if (JSON.stringify(next.after_edit_end_props) !== JSON.stringify(base.after_edit_end_props)) {
      out.push("what the old device pushes of the two ends after an edit differs from the baseline's");
    }
  } else if (base.applied === true && next.applied !== true) out.push("the row is not applied");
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
  const parts = [f.kind === "edge" ? (f.applied ? "edge made" : "edge dropped without a park or a status") : f.applied === null ? "accepted" : f.applied ? "applied" : "not applied"];
  if (f.expect) parts.push(`expected: ${f.expect}`);
  parts.push(f.parked === 0 ? "nothing parked" : `${f.parked} parked (${f.status ?? "no status"})`);
  if (f.halted) parts.push(`pull HALTED${f.error ? " (" + f.error + ")" : ""}`);
  if (f.fingerprint_equal !== undefined) parts.push(f.fingerprint_equal ? "fingerprint equal" : "fingerprint DIFFERS");
  if (f.push_props !== undefined && f.stored_props !== undefined) {
    parts.push(JSON.stringify(f.push_props) === JSON.stringify(f.stored_props) ? "pushes back what it holds" : "pushes back less than it holds");
  }
  return parts.join("; ");
}

/** Pair every new fact with its baseline and judge it. Fails closed on a missing pair. */
export function judge(facts: Fact[], expectedCases: string[], pushFacts: PushFact[] | null = null): Row[] {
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
      // The previous release's push path never builds a row for a kind it does not know.
      const push = pushFacts?.find((f) => f.case === label);
      if (next.kind === "edge" && pushFacts) {
        if (!push) problems.push("no result from the previous release's push path");
        else if (next.expect === "ignored_by_old_build" && (push.builds_a_row || push.upsert_attempted || push.delete_attempted)) {
          problems.push("the previous release would push this kind (or the removal of one)");
        }
      }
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
  const m = /^v?(\d+(?:\.\d+){2})$/.exec(v.trim());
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

/** The version in the `[package]` table of a Cargo manifest, or null when it is not a plain x.y.z. */
export function packageVersion(manifest: string): string | null {
  const table = /^\[package\]\s*\n((?:(?!\[).*\n?)*)/m.exec(manifest)?.[1] ?? "";
  return /^version\s*=\s*"(\d+\.\d+\.\d+)"\s*$/m.exec(table)?.[1] ?? null;
}

/** Append `harness` inside the final closing brace of a Rust source's last `mod tests`. */
export function appendToTestsModule(src: string, harness: string): string {
  const trimmed = src.trimEnd();
  if (!trimmed.endsWith("}")) throw new Error("unexpected end of source");
  return trimmed.slice(0, -1) + harness + "}\n";
}

/**
 * The commit the previous release was built from. Each release is tagged `v<version>` on the
 * commit the workflow built it from, so the tag is the exact answer. Without a tag the answer is
 * a guess (the commit that set the version, which is not always the commit that was built), so
 * it is refused unless `allowUntagged` is set (local use only).
 */
export function resolvePreviousRef(
  version: string,
  tagCommit: string | null,
  versionSetCommits: string[],
  allowUntagged: boolean,
): { ref: string; exact: boolean } {
  if (tagCommit) return { ref: tagCommit, exact: true };
  if (!allowUntagged) {
    throw new Error(
      `release v${version} has no tag in this repository, so the commit it was built from is unknown. ` +
        `Tag it on the built commit (git tag v${version} <commit> && git push origin v${version}), or pass --allow-untagged to guess the commit that set the version.`,
    );
  }
  const ref = versionSetCommits[versionSetCommits.length - 1];
  if (!ref) throw new Error(`no commit sets version ${version} in app/Cargo.toml; pass --previous <ref>`);
  return { ref, exact: false };
}

/**
 * What the release workflow writes into the notes of a run that skipped notarization (a test
 * build for the team's own Macs, published but never tagged). The first is the explicit line the
 * workflow adds to such notes; the second is the sentence older releases carry.
 */
export const TEST_BUILD_MARKERS = ["Test build, not a real release.", "Signed, NOT notarized"];

export function isTestBuild(notes: string): boolean {
  return TEST_BUILD_MARKERS.some((m) => notes.includes(m));
}

/** Every published version at or below `current`, highest first. */
export function versionsAtOrBelow(published: string[], current: string): string[] {
  const cur = parseVersion(current);
  if (!cur) return [];
  return published
    .map((v) => ({ v: v.replace(/^v/, ""), n: parseVersion(v) }))
    .filter((x): x is { v: string; n: number[] } => x.n !== null && compareVersions(x.n, cur) <= 0)
    .sort((a, b) => compareVersions(b.n, a.n))
    .map((x) => x.v);
}

/** The highest published version at or below `current` that is a real release, not a test build. */
export async function previousRealVersion(
  published: string[],
  current: string,
  notesOf: (version: string) => Promise<string>,
): Promise<string | null> {
  for (const v of versionsAtOrBelow(published, current)) {
    if (!isTestBuild(await notesOf(v))) return v;
  }
  return null;
}
