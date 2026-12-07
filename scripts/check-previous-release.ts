#!/usr/bin/env bun
// Release gate: feeds what THIS build writes to the PREVIOUS release's code and fails when the
// new data makes the old device park a row, show a Problem status, halt its pull, or store a
// node that no longer fingerprints equal to the row.
//
//   bun run check:previous-release [--previous <version|ref>] [--target-dir <dir>]
//                                  [--rows <file>] [--schema <file>] [--table-out <file>]
//                                  [--allow-untagged] [--check-tagged]
//   --check-tagged only resolves the previous release (the cheap check the release workflow runs
//   first, so an untagged previous release fails the run before any build) and exits.
//
// 1. Finds the previous release: the highest version published in the releases repository
//    (RELEASES_REPO, default NodeSpaceAI/nodespace-sync-releases) that is not newer than the
//    version in app/Cargo.toml, and the commit it was built from: the release workflow tags
//    every release v<version> on its built commit, so the tag is the exact answer. A release
//    without a tag is an error (`--allow-untagged` falls back to the commit that set the
//    version, a guess, for local use). `--previous` names a ref directly.
// 2. Makes a throwaway worktree of it, appends the two harnesses in
//    scripts/previous-release-compat/ to the `tests` modules of its apply.rs and sync_types.rs
//    (the release's code is never edited in this repository), and runs them on CPU.
// 3. Prints the table (the release workflow puts it in the release notes; `--table-out` also
//    writes it to a file) and exits 1 on any FAIL.
//
// Fixtures: nodespaced-sync/tests/fixtures/next_build_rows.json (wire rows, with a baseline for
// each) and next_build_schema.json (what Sync declares at bind and the wire level), both kept in
// step with the writer by tests that fail on drift (UPDATE_FIXTURE=1 rewrites them).
// `--rows`/`--schema` read other files instead (to prove the gate fails on a bad one).
//
// The previous tree builds in its own target directory (default target-previous-release,
// seeded copy-on-write from ./target when that exists): the two trees' Sync crates have the
// same artifact names, and a copy keeps the dependency build, so only Sync (and core, when the
// pin moved) rebuild. On the shared machine run the whole script inside the machine slot wrapper.
import { $ } from "bun";
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import {
  appendToTestsModule, failed, judge, packageVersion, parseFacts, parsePushFacts, parseSchemaFact, previousRealVersion, renderTable, resolvePreviousRef,
} from "./lib/previous-release";

const args = process.argv.slice(2);
const opt = (name: string) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};
const root = resolve(import.meta.dir, "..");
const rows = resolve(opt("--rows") ?? join(root, "nodespaced-sync/tests/fixtures/next_build_rows.json"));
const schema = resolve(opt("--schema") ?? join(root, "nodespaced-sync/tests/fixtures/next_build_schema.json"));
const releasesRepo = process.env.RELEASES_REPO || "NodeSpaceAI/nodespace-sync-releases";

async function findPrevious(): Promise<{ version: string; ref: string }> {
  const given = opt("--previous");
  if (given) return { version: given, ref: given };
  const cargo = readFileSync(join(root, "app/Cargo.toml"), "utf8");
  const current = packageVersion(cargo);
  if (!current) throw new Error("no plain x.y.z version in the [package] table of app/Cargo.toml");
  const listed = await $`gh release list --repo ${releasesRepo} --limit 100 --json tagName --jq '.[].tagName'`.text();
  // Test builds (notarization skipped) are published but never tagged; they are not a release to compare with.
  const version = await previousRealVersion(listed.split("\n").filter(Boolean), current, async (v) =>
    (await $`gh release view v${v} --repo ${releasesRepo} --json body --jq .body`.text()));
  if (!version) throw new Error(`no published release of ${releasesRepo} is at or below ${current}, apart from test builds`);
  const tagged = await $`git -C ${root} rev-parse --verify --quiet v${version}^{commit}`.nothrow().quiet();
  const tagCommit = tagged.exitCode === 0 ? tagged.stdout.toString().trim() : null;
  const setBy = tagCommit
    ? []
    : (await $`git -C ${root} log --format=%H -G${`^version[[:space:]]*=[[:space:]]*"${version.replaceAll(".", "\\.")}"$`} -- app/Cargo.toml`.text()).trim().split("\n").filter(Boolean);
  const { ref, exact } = resolvePreviousRef(version, tagCommit, setBy, args.includes("--allow-untagged"));
  if (!exact) console.error(`warning: v${version} has no tag; guessing ${ref}, the commit that set the version`);
  return { version, ref };
}

const prev = await findPrevious();
if (args.includes("--check-tagged")) {
  console.log(`previous release ${prev.version} is tagged: ${prev.ref}`);
  process.exit(0);
}
const tmp = mkdtempSync(join(tmpdir(), "previous-release-"));
const dir = join(tmp, "tree");
const schemaOut = join(tmp, "previous_release_schema.json");
let targetDir = resolve(opt("--target-dir") ?? join(root, "target-previous-release"));
if (!existsSync(targetDir) && existsSync(join(root, "target"))) {
  await $`cp -Rc ${join(root, "target")} ${targetDir}`.quiet().nothrow();
}
console.error(`previous release ${prev.version} resolved to commit ${prev.ref}; building in ${targetDir}`);
await $`git -C ${root} worktree add --detach ${dir} ${prev.ref}`.quiet();
let output = "";
let newOpensPrevious: boolean | null = null;
try {
  const edit = (file: string, harness: string) => {
    const p = join(dir, file);
    writeFileSync(p, appendToTestsModule(readFileSync(p, "utf8"), readFileSync(join(root, "scripts/previous-release-compat", harness), "utf8")));
  };
  edit("nodespaced-sync/src/cloud_sync/apply.rs", "apply_harness.rs");
  edit("src/push/supabase.rs", "push_harness.rs");
  edit("nodespaced-sync/src/sync_types.rs", "schema_harness.rs");
  const env = { ...(process.env as Record<string, string>), CARGO_TARGET_DIR: targetDir, NEXT_BUILD_ROWS: rows, NEXT_BUILD_SCHEMA: schema, PREVIOUS_RELEASE_SCHEMA_OUT: schemaOut };
  const run = await $`cargo test -p nodespaced-sync --bin nodespaced against_this_release -- --nocapture --test-threads=1`.cwd(dir).env(env).nothrow().quiet();
  output = run.stdout.toString() + run.stderr.toString();
  // The previous release's push path, in its own crate.
  const push = await $`cargo test -p nodespace-sync --lib next_build_edges_pushed_by_this_release -- --nocapture --test-threads=1`.cwd(dir).env(env).nothrow().quiet();
  output += push.stdout.toString() + push.stderr.toString();
  if (push.exitCode !== 0 && !output.includes("COMPAT_PUSH")) {
    console.error(output.split("\n").slice(-40).join("\n"));
    console.error("the previous release's push harness did not build or run");
    process.exit(2);
  }
  if (run.exitCode !== 0 && !output.includes("COMPAT")) {
    console.error(output.split("\n").slice(-40).join("\n"));
    console.error("the previous release's harness did not build or run");
    process.exit(2);
  }
  // The other direction: this build opens a database the previous release wrote.
  if (existsSync(schemaOut)) {
    const back = await $`cargo test -p nodespaced-sync --bin nodespaced a_database_the_previous_release_wrote_opens_here -- --nocapture`
      .cwd(root).env({ ...(process.env as Record<string, string>), PREVIOUS_RELEASE_SCHEMA: schemaOut }).nothrow().quiet();
    newOpensPrevious = back.exitCode === 0;
    if (!newOpensPrevious) console.error(back.stdout.toString().split("\n").slice(-30).join("\n"));
  }
} finally {
  await $`git -C ${root} worktree remove --force ${dir}`.quiet().nothrow();
}

const labels = (JSON.parse(readFileSync(rows, "utf8")) as { label: string }[]).map((c) => c.label);
const table = judge(parseFacts(output), labels, parsePushFacts(output));
const schemaFact = parseSchemaFact(output);
const rendered = renderTable(prev.version, table, schemaFact, newOpensPrevious);
console.log(rendered);
const tableOut = opt("--table-out");
if (tableOut) writeFileSync(resolve(tableOut), rendered + "\n");
if (failed(table, schemaFact, newOpensPrevious)) {
  console.error("\nFAIL: what this build writes is not handled like its baseline by the previous release. Fix the writer or declare the break in the release notes; do not add a shim to pass.");
  process.exit(1);
}
console.log("\nPASS");
