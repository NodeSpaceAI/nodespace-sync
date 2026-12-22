import { describe, expect, test } from "bun:test";
import { CLEAN_ARGS, type Deps, gateChildEnv, gateCheckoutLockPath, gitCommonDir, KEEP_IGNORED, mergePr, parseArgs, tailOf } from "./merge-pr";
import { run } from "./merge-issue";
import { readFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { isVersionConflict, reasonOf, type Run, withCommit } from "./merge-issue";

const REPO = "NodeSpaceAI/nodespace-sync";
const DB = "NodeSpace";
const URL_OF = (n: number) => `https://github.com/${REPO}/pull/${n}`;
const HEAD = "a".repeat(40);
const MAIN = "b".repeat(40);
const MERGE_OID = "c".repeat(40);
const ISSUE = "11111111-1111-1111-1111-111111111111";

interface Issue {
  version: number;
  properties: Record<string, unknown>;
}

interface World {
  pr: Record<string, unknown>;
  /** What `git ls-remote` answers for a ref, one answer per call; the last repeats. */
  remote: Record<string, string[]>;
  fetchedHead: string;
  conflictPaths: string[] | null;
  noChanges: boolean;
  gate: { ok: boolean; tail: string };
  mergeOk: boolean;
  mergedAfterFailure: boolean;
  /** What `gh pr view` says after a failed merge: the PR state, or null when the view itself fails. */
  afterFailure: { state: string; isDraft: boolean; mergeable: string } | null;
  daemon: boolean;
  issues: Map<string, Issue>;
  /** Runs before the first write to an issue: simulates someone else editing it. */
  beforeFirstWrite: ((issue: Issue) => void) | null;
  calls: string[][];
  /** The `--database` of every nodespace call (null when the call named none). */
  databases: (string | null)[];
  gateRuns: string[];
  logs: string[];
  lockHeld: boolean;
  /** When set, every `node update` fails with this text. */
  updateError: string | null;
}

function world(over: Partial<World> = {}): World {
  return {
    pr: { title: "Add the merge command", url: URL_OF(7), state: "OPEN", isDraft: false, headRefName: "merge-command", baseRefName: "main", isCrossRepository: false },
    remote: { "refs/heads/merge-command": [HEAD], "refs/heads/main": [MAIN] },
    fetchedHead: HEAD,
    conflictPaths: null,
    noChanges: false,
    gate: { ok: true, tail: "" },
    mergeOk: true,
    mergedAfterFailure: false,
    afterFailure: { state: "OPEN", isDraft: false, mergeable: "MERGEABLE" },
    daemon: true,
    issues: new Map([[ISSUE, { version: 4, properties: { status: "in_review", pull_request: { title: "t", url: URL_OF(7) }, commits: [{ title: "earlier", url: "https://example.test/c/1" }] } }]]),
    beforeFirstWrite: null,
    calls: [],
    databases: [],
    gateRuns: [],
    logs: [],
    lockHeld: true,
    updateError: null,
    ...over,
  };
}

const ok = (stdout = "") => ({ ok: true, stdout, stderr: "" });
const fail = (stderr: string) => ({ ok: false, stdout: "", stderr });

function deps(w: World): Deps {
  let lastFetch = "";
  const answers = new Map<string, number>();
  const exec: Run = async (raw) => {
    // The nodespace commands arrive with the global --database pair; record it and match on the verb.
    const named = raw[0] === "nodespace" && raw[1] === "--database";
    if (raw[0] === "nodespace") w.databases.push(named ? raw[2] : null);
    const command = named ? ["nodespace", ...raw.slice(3)] : raw;
    w.calls.push(command);
    const [bin, ...rest] = command;
    const line = rest.join(" ");
    if (bin === "gh") {
      if (line.startsWith("pr view") && line.includes("title,url,state")) return ok(JSON.stringify(w.pr));
      if (line.startsWith("pr view") && line.includes("title,mergeCommit")) return ok(JSON.stringify({ title: w.pr.title, mergeCommit: { oid: MERGE_OID } }));
      if (line.startsWith("pr view") && line.endsWith("state,isDraft,mergeable")) {
        if (w.mergedAfterFailure) return ok(JSON.stringify({ state: "MERGED", isDraft: false, mergeable: "UNKNOWN" }));
        return w.afterFailure ? ok(JSON.stringify(w.afterFailure)) : fail("HTTP 502");
      }
      if (line.startsWith("pr merge")) return w.mergeOk ? ok() : fail("Head branch was modified");
    }
    if (bin === "git") {
      const sub = rest.filter((a) => a !== "-c" && a !== "core.hooksPath=/dev/null").join(" ");
      if (sub.startsWith("ls-remote origin ")) {
        const ref = sub.slice("ls-remote origin ".length);
        const list = w.remote[ref] ?? [];
        const n = answers.get(ref) ?? 0;
        answers.set(ref, n + 1);
        const sha = list[Math.min(n, list.length - 1)];
        return ok(sha === undefined ? "" : `${sha}\t${ref}`);
      }
      if (sub.startsWith("fetch")) {
        lastFetch = sub.endsWith("main") ? MAIN : w.fetchedHead;
        return ok();
      }
      if (sub === "rev-parse FETCH_HEAD") return ok(lastFetch);
      if (sub.startsWith("merge --squash")) return w.conflictPaths ? fail("CONFLICT") : ok();
      if (sub.startsWith("diff --name-only")) return ok((w.conflictPaths ?? []).join("\n"));
      if (sub === "rev-parse HEAD^{tree}") return ok("tree-tested");
      if (sub.endsWith("^{tree}")) return ok(w.noChanges ? "tree-tested" : "tree-main");
      return ok();
    }
    if (bin === "nodespace") {
      if (!w.daemon) return fail("Error: could not connect to the daemon\n\nCaused by:\n    0: connection refused");
      if (command[1] === "query") {
        const filters = JSON.parse(command[command.indexOf("--filters") + 1]);
        const f = filters[0];
        // Only an exact, stored match on the recorded pull request url narrows the answer; any other filter returns every issue.
        const narrow = f.property === "pull_request.url" && f.operator === "equals" && f.stored === true;
        const nodes = [...w.issues].filter(([, i]) => !narrow || (i.properties.pull_request as { url: string } | undefined)?.url === f.value).map(([id, i]) => ({ id, version: i.version, properties: i.properties }));
        return ok(JSON.stringify({ nodes }));
      }
      if (command[1] === "node" && command[2] === "batch-get") {
        const issue = w.issues.get(command[command.indexOf("--id") + 1]);
        return ok(JSON.stringify({ nodes: issue ? [{ id: command[command.indexOf("--id") + 1], version: issue.version, properties: issue.properties }] : [] }));
      }
      if (command[1] === "node" && (command[2] === "set-status" || command[2] === "update")) {
        const id = command[3];
        const issue = w.issues.get(id)!;
        if (command[2] === "update" && w.updateError) return fail(w.updateError);
        if (w.beforeFirstWrite) {
          const hook = w.beforeFirstWrite;
          w.beforeFirstWrite = null;
          hook(issue);
        }
        if (Number(command[command.indexOf("--version") + 1]) !== issue.version) return fail("Error: Version conflict: node has changed since it was read");
        issue.version += 1;
        if (command[2] === "set-status") issue.properties = { ...issue.properties, status: command[4] };
        else issue.properties = { ...issue.properties, ...JSON.parse(command[command.indexOf("--properties") + 1]) };
        return ok();
      }
      if (command[1] === "comment") return ok();
    }
    throw new Error(`unexpected command: ${command.join(" ")}`);
  };
  return {
    repo: REPO,
    repoRoot: "/repo",
    exec,
    gate: async (cwd) => {
      w.gateRuns.push(cwd);
      return w.gate;
    },
    lock: async () => ({ held: w.lockHeld, busy: "The gate checkout stayed busy", release: () => w.calls.push(["lock-release"]) }),
    exists: () => true,
    sleep: async () => {},
    log: (line) => w.logs.push(line),
  };
}

const merged = (w: World) => w.calls.some((c) => c[0] === "gh" && c[2] === "merge");
const out = (w: World) => w.logs.join("\n");
const status = (w: World) => w.issues.get(ISSUE)!.properties.status;
const comments = (w: World) => w.calls.filter((c) => c[1] === "comment");
const writes = (w: World) => w.calls.filter((c) => c[0] === "nodespace" && (c[2] === "set-status" || c[2] === "update" || c[1] === "comment"));

describe("parseArgs", () => {
  test("takes a PR number and --dry-run", () => {
    expect(parseArgs(["12"])).toEqual({ pr: 12, dryRun: false, database: null });
    expect(parseArgs(["12", "--dry-run"])).toEqual({ pr: 12, dryRun: true, database: null });
  });
  test("refuses anything else", () => {
    expect(() => parseArgs([])).toThrow("usage");
    expect(() => parseArgs(["x"])).toThrow("usage");
    expect(() => parseArgs(["1", "--ready"])).toThrow("usage");
  });
});

describe("the workspace database", () => {
  test("every nodespace call (query, read, status, update, comment) names it, and the run prints it", async () => {
    const w = world();
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    const ns = w.calls.filter((c) => c[0] === "nodespace");
    expect(ns.length).toBeGreaterThan(3);
    expect(w.databases).toHaveLength(ns.length);
    expect(w.databases.every((d) => d === DB)).toBe(true);
    expect(ns.some((c) => c[1] === "query")).toBe(true);
    expect(ns.some((c) => c[2] === "set-status")).toBe(true);
    expect(ns.some((c) => c[2] === "update")).toBe(true);
    expect(out(w)).toContain("Workspace database: NodeSpace");
  });

  test("a refusal's status write and comment name it too", async () => {
    const w = world({ gate: { ok: false, tail: "boom" } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(w.calls.some((c) => c[1] === "comment")).toBe(true);
    expect(w.databases.length).toBeGreaterThan(2);
    expect(w.databases.every((d) => d === DB)).toBe(true);
  });

  test("without a database the run refuses before the gate, the merge and any call", async () => {
    const w = world();
    expect(await mergePr({ pr: 7, dryRun: false, database: null }, deps(w))).toBe(2);
    expect(w.gateRuns).toHaveLength(0);
    expect(w.calls).toHaveLength(0);
    expect(merged(w)).toBe(false);
    expect(out(w)).toContain("--database NodeSpace");
    expect(out(w)).toContain("NODESPACE_DATABASE");
  });

  test("a dry run needs none and calls no workspace", async () => {
    const w = world();
    expect(await mergePr({ pr: 7, dryRun: true, database: null }, deps(w))).toBe(0);
    expect(w.databases).toHaveLength(0);
  });

  test("the flag wins over NODESPACE_DATABASE, which is used without a flag; blank is none", () => {
    expect(parseArgs(["7", "--database", "A"], { NODESPACE_DATABASE: "B" }).database).toBe("A");
    expect(parseArgs(["7"], { NODESPACE_DATABASE: "B" }).database).toBe("B");
    expect(parseArgs(["7"], {}).database).toBeNull();
    expect(parseArgs(["7"], { NODESPACE_DATABASE: " " }).database).toBeNull();
    expect(() => parseArgs(["7", "--database"])).toThrow("usage");
  });
});

describe("refusals before the gate", () => {
  test("a closed pull request is refused, no gate, no merge", async () => {
    const w = world({ pr: { ...world().pr, state: "CLOSED" } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("closed, not open");
    expect(w.gateRuns).toEqual([]);
    expect(merged(w)).toBe(false);
  });
  test("a draft is refused", async () => {
    const w = world({ pr: { ...world().pr, isDraft: true } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("draft");
    expect(w.gateRuns).toEqual([]);
  });
  test("a branch that is not pushed is refused", async () => {
    const w = world({ remote: { "refs/heads/merge-command": [], "refs/heads/main": [MAIN] } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("not pushed");
    expect(w.gateRuns).toEqual([]);
  });
  test("a pull request from a fork is refused before anything is fetched", async () => {
    const w = world({ pr: { ...world().pr, isCrossRepository: true } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("fork");
    expect(w.calls.some((c) => c[0] === "git")).toBe(false);
    expect(w.gateRuns).toEqual([]);
  });
  test("a pull request that does not target main is refused", async () => {
    const w = world({ pr: { ...world().pr, baseRefName: "release" } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("not main");
  });
  test("a refusal before the gate leaves the issue as it was", async () => {
    const w = world({ pr: { ...world().pr, isDraft: true } });
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    expect(writes(w)).toEqual([]);
    expect(status(w)).toBe("in_review");
  });
});

describe("the gate", () => {
  test("a failing gate merges nothing, prints its tail, and sends the issue back with the reason as a comment", async () => {
    const w = world({ gate: { ok: false, tail: "test result: FAILED. 1 failed" } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(merged(w)).toBe(false);
    expect(out(w)).toContain("test result: FAILED. 1 failed");
    expect(status(w)).toBe("changes_requested");
    const [comment] = comments(w);
    expect(comment[3]).toBe(ISSUE);
    expect(comment[comment.indexOf("--content") + 1]).toContain("test result: FAILED. 1 failed");
  });
  test("a conflict with main refuses it, names the files, and does not run the gate", async () => {
    const w = world({ conflictPaths: ["src/lib.rs"] });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("src/lib.rs");
    expect(w.gateRuns).toEqual([]);
    expect(merged(w)).toBe(false);
    expect(status(w)).toBe("changes_requested");
  });
  test("a pull request that adds nothing beyond main is refused", async () => {
    const w = world({ noChanges: true });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("no changes beyond main");
    expect(w.gateRuns).toEqual([]);
  });
  test("the gate runs in the persistent gate checkout under the repository root, never the root itself", async () => {
    const w = world();
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    expect(w.gateRuns).toEqual(["/repo/.worktrees/_gate"]);
  });
  test("a busy gate checkout refuses without touching the issue's status", async () => {
    const w = world({ lockHeld: false });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("stayed busy");
    expect(w.gateRuns).toEqual([]);
    expect(status(w)).toBe("ready_to_merge");
    expect(comments(w)).toEqual([]);
  });
  test("an issue in a status the merge does not manage is not moved or commented when the gate fails", async () => {
    const w = world({ gate: { ok: false, tail: "boom" } });
    w.issues.get(ISSUE)!.properties.status = "open";
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(status(w)).toBe("open");
    expect(comments(w)).toEqual([]);
  });
  test("the gate checkout lock is released when the gate fails", async () => {
    const w = world({ gate: { ok: false, tail: "x" } });
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    expect(w.calls.some((c) => c[0] === "lock-release")).toBe(true);
  });
});

describe("landing", () => {
  test("a passing gate merges with a squash pinned to the tested head", async () => {
    const w = world();
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    const merge = w.calls.find((c) => c[0] === "gh" && c[2] === "merge")!;
    expect(merge).toContain("--squash");
    expect(merge).toContain("--delete-branch");
    expect(merge[merge.indexOf("--match-head-commit") + 1]).toBe(HEAD);
  });
  test("the branch moving while the gate ran refuses the merge", async () => {
    const w = world({ remote: { "refs/heads/merge-command": [HEAD, "d".repeat(40)], "refs/heads/main": [MAIN] } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("pushed to while the gate ran");
    expect(merged(w)).toBe(false);
  });
  test("a branch that moved between the first read and the fetch is not gated", async () => {
    const w = world({ fetchedHead: "e".repeat(40) });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("moved while it was being fetched");
    expect(w.gateRuns).toEqual([]);
  });
  test("main moving while the gate ran refuses the merge", async () => {
    const w = world({ remote: { "refs/heads/merge-command": [HEAD], "refs/heads/main": ["f".repeat(40)] } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("main moved");
    expect(merged(w)).toBe(false);
    expect(status(w)).toBe("ready_to_merge");
  });
  test("GitHub refusing the merge sends the issue back with its reason", async () => {
    const w = world({ mergeOk: false, afterFailure: { state: "OPEN", isDraft: false, mergeable: "CONFLICTING" } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(status(w)).toBe("changes_requested");
    expect(comments(w)[0].join(" ")).toContain("Head branch was modified");
    expect(comments(w)[0].join(" ")).toContain("conflicts with main");
  });
  test("a merge that fails with the pull request still open and mergeable is a retry: the issue keeps its place and gets no comment", async () => {
    const w = world({ mergeOk: false });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(out(w)).toContain("Run the merge again");
    expect(out(w)).not.toContain("GitHub refused");
    expect(status(w)).toBe("ready_to_merge");
    expect(comments(w)).toEqual([]);
  });
  test("a merge that fails and whose follow-up view also fails is a retry too", async () => {
    const w = world({ mergeOk: false, afterFailure: null });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(status(w)).toBe("ready_to_merge");
    expect(comments(w)).toEqual([]);
  });
  test("a merge that fails because the pull request was made a draft meanwhile is the pull request's fault", async () => {
    const w = world({ mergeOk: false, afterFailure: { state: "OPEN", isDraft: true, mergeable: "MERGEABLE" } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(status(w)).toBe("changes_requested");
    expect(comments(w)[0].join(" ")).toContain("it is a draft");
  });
  test("a merge that fails because the pull request was closed meanwhile is the pull request's fault", async () => {
    const w = world({ mergeOk: false, afterFailure: { state: "CLOSED", isDraft: false, mergeable: "UNKNOWN" } });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(1);
    expect(status(w)).toBe("changes_requested");
    expect(comments(w)[0].join(" ")).toContain("it was closed");
  });
  test("a merge whose response was lost but which went through counts as landed", async () => {
    const w = world({ mergeOk: false, mergedAfterFailure: true });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    expect(status(w)).toBe("done");
  });
});

describe("the issue", () => {
  test("is found by its pull request url, becomes ready to merge, then done with the commit appended to the existing list", async () => {
    const w = world();
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    const issue = w.issues.get(ISSUE)!;
    expect(issue.properties.status).toBe("done");
    expect(issue.properties.commits).toEqual([
      { title: "earlier", url: "https://example.test/c/1" },
      { title: "Add the merge command (#7)", url: `https://github.com/${REPO}/commit/${MERGE_OID}` },
    ]);
    const setStatuses = w.calls.filter((c) => c[2] === "set-status").map((c) => c[4]);
    expect(setStatuses).toEqual(["ready_to_merge", "done"]);
    expect(out(w)).toContain(ISSUE);
  });
  test("an issue is never looked up by an id in the pull request: the query filters on the url", async () => {
    const w = world();
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    const queries = w.calls.filter((c) => c[1] === "query");
    expect(queries.length).toBeGreaterThan(0);
    for (const q of queries) expect(q[q.indexOf("--filters") + 1]).toContain(URL_OF(7));
    expect(w.calls.some((c) => c[0] === "gh" && c.join(" ").includes("body"))).toBe(false);
  });
  test("an issue of another pull request is left alone", async () => {
    const w = world();
    w.issues.set("22222222-2222-2222-2222-222222222222", { version: 1, properties: { status: "in_review", pull_request: { title: "o", url: URL_OF(8) } } });
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    expect(w.issues.get("22222222-2222-2222-2222-222222222222")!.properties.status).toBe("in_review");
  });
  test("an issue already done is not set again, and a commit already recorded is not appended twice", async () => {
    const w = world();
    w.issues.get(ISSUE)!.properties = {
      status: "done",
      pull_request: { title: "t", url: URL_OF(7) },
      commits: [{ title: "x", url: `https://github.com/${REPO}/commit/${MERGE_OID}` }],
    };
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    expect(writes(w)).toEqual([]);
  });
  test("with no issue holding the pull request the merge still lands and says so", async () => {
    const w = world();
    w.issues.clear();
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    expect(merged(w)).toBe(true);
    expect(out(w)).toContain("No issue in the workspace holds");
    expect(out(w)).toContain(MERGE_OID);
  });
  test("with no workspace daemon the merge lands and prints what was not written", async () => {
    const w = world({ daemon: false });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    expect(merged(w)).toBe(true);
    expect(out(w)).toContain("Workspace: not written");
    expect(out(w)).toContain("connection refused");
    expect(out(w)).toContain(`https://github.com/${REPO}/commit/${MERGE_OID}`);
    expect(out(w)).toContain("set it Done");
  });
  test("a version conflict on the status write is retried once with the fresh version", async () => {
    const w = world();
    w.beforeFirstWrite = (issue) => {
      issue.version += 1;
    };
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    expect(status(w)).toBe("done");
    const first = w.calls.filter((c) => c[2] === "set-status")[0];
    const second = w.calls.filter((c) => c[2] === "set-status")[1];
    expect(first[first.indexOf("--version") + 1]).toBe("4");
    expect(second[second.indexOf("--version") + 1]).toBe("5");
  });
  test("a commit that cannot be recorded is reported by name, and the pull request still lands", async () => {
    const w = world({ updateError: "FailedPrecondition: Play rule commits-required refused the write" });
    expect(await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w))).toBe(0);
    expect(out(w)).toContain(`not written for ${ISSUE}: the commit was not recorded: FailedPrecondition: Play rule`);
  });
  test("a conflict is not retried when the issue moved to another pull request meanwhile", async () => {
    const w = world();
    w.beforeFirstWrite = (issue) => {
      issue.version += 1;
      issue.properties = { ...issue.properties, pull_request: { title: "o", url: URL_OF(9) } };
    };
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    expect(out(w)).toContain("pull request changed to");
    expect(status(w)).toBe("in_review");
  });
  test("a version conflict on the commit write is retried against the fresh commit list", async () => {
    const w = world();
    w.issues.get(ISSUE)!.properties.status = "ready_to_merge";
    w.beforeFirstWrite = (issue) => {
      issue.version += 1;
      issue.properties = { ...issue.properties, commits: [...(issue.properties.commits as unknown[]), { title: "added meanwhile", url: "https://example.test/c/2" }] };
    };
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    const urls = (w.issues.get(ISSUE)!.properties.commits as { url: string }[]).map((c) => c.url);
    expect(urls).toEqual(["https://example.test/c/1", "https://example.test/c/2", `https://github.com/${REPO}/commit/${MERGE_OID}`]);
  });
  test("a status change to something unexpected between the read and the retry is reported, not overwritten", async () => {
    const w = world();
    w.beforeFirstWrite = (issue) => {
      issue.version += 1;
      issue.properties = { ...issue.properties, status: "cancelled" };
    };
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    expect(status(w)).toBe("cancelled");
    expect(out(w)).toContain("status changed to cancelled");
  });
});

describe("--dry-run", () => {
  test("gates and changes nothing: no merge, no status, no comment, no commit", async () => {
    const w = world();
    expect(await mergePr({ pr: 7, dryRun: true, database: DB }, deps(w))).toBe(0);
    expect(w.gateRuns.length).toBe(1);
    expect(merged(w)).toBe(false);
    expect(writes(w)).toEqual([]);
    expect(status(w)).toBe("in_review");
  });
  test("a failing gate in a dry run writes nothing to the workspace either", async () => {
    const w = world({ gate: { ok: false, tail: "boom" } });
    expect(await mergePr({ pr: 7, dryRun: true, database: DB }, deps(w))).toBe(1);
    expect(writes(w)).toEqual([]);
    expect(out(w)).toContain("boom");
  });
});

describe("the gate checkout", () => {
  test("its lock is the same path whatever TMPDIR is, and lies inside the git common directory", () => {
    const before = process.env.TMPDIR;
    try {
      process.env.TMPDIR = "/tmp/session-a/";
      const a = gateCheckoutLockPath("/repo/.git");
      process.env.TMPDIR = "/var/folders/other-account/T/";
      const b = gateCheckoutLockPath("/repo/.git");
      expect(a).toBe(b);
      expect(a).toBe("/repo/.git/nodespace-sync-merge.lock");
    } finally {
      if (before === undefined) delete process.env.TMPDIR;
      else process.env.TMPDIR = before;
    }
  });
  test("it is cleared with git clean, ignored files included, sparing the warm builds and the app's ignored build inputs", () => {
    const dir = mkdtempSync(join(tmpdir(), "merge-clean-"));
    const git = (...args: string[]) => execFileSync("git", ["-C", dir, ...args], { stdio: "pipe" });
    git("init", "-q");
    // The repository's own ignore rules, so the files below are ignored for the same reason they are in the checkout.
    writeFileSync(join(dir, ".gitignore"), readFileSync(join(import.meta.dir, "..", ".gitignore")));
    const kept = [
      "target/debug/x",
      "target-previous-release/debug/x",
      "node_modules/m/x",
      ".core/packages/desktop-app/build/index.html",
      "app/binaries/nodespaced-aarch64-apple-darwin",
      "app/resources/skill/x",
      "app/gen/schemas/x.json",
      "app/plugin/permissions/autogenerated/x.toml",
      "app/plugin/permissions/schemas/x.json",
    ];
    const removed = ["history.txt", ".env", "scripts/stray.swp", "leftover/untracked.txt"];
    for (const f of [...kept, ...removed]) {
      mkdirSync(dirname(join(dir, f)), { recursive: true });
      writeFileSync(join(dir, f), "x");
    }
    git("clean", ...CLEAN_ARGS.slice(1));
    for (const f of kept) expect([f, existsSync(join(dir, f))]).toEqual([f, true]);
    for (const f of removed) expect([f, existsSync(join(dir, f))]).toEqual([f, false]);
  });
  test("what the app part of .gitignore names is kept by the clean", () => {
    const rules = readFileSync(join(import.meta.dir, "..", ".gitignore"), "utf8")
      .split("\n")
      .filter((line) => line.startsWith("/app/") || line.startsWith("/.core"))
      .map((line) => line.replace(/\/$/, ""));
    expect(rules.length).toBeGreaterThan(0);
    for (const rule of rules) expect([rule, KEEP_IGNORED.some((k) => rule === k || rule.startsWith(`${k}/`))]).toEqual([rule, true]);
  });
  test("the lock directory is found the same from the primary checkout and from a worktree of it", async () => {
    const dir = mkdtempSync(join(tmpdir(), "merge-common-"));
    const git = (cwd: string, ...args: string[]) => execFileSync("git", ["-C", cwd, "-c", "user.email=t@example.test", "-c", "user.name=t", ...args], { stdio: "pipe" });
    git(dir, "init", "-q");
    git(dir, "commit", "-q", "--allow-empty", "-m", "first");
    const tree = join(dir, "..", `${dir.split("/").pop()}-wt`);
    git(dir, "worktree", "add", "-q", "--detach", tree);
    const fromPrimary = await gitCommonDir(run, dir);
    const fromTree = await gitCommonDir(run, tree);
    expect(fromPrimary).not.toBeNull();
    expect(fromTree).toBe(fromPrimary!);
    expect(fromPrimary!.endsWith(".git")).toBe(true);
  });
  test("buildTestedTree clears the checkout with those arguments", async () => {
    const w = world();
    await mergePr({ pr: 7, dryRun: false, database: DB }, deps(w));
    const clean = w.calls.find((c) => c.includes("clean"))!;
    expect(clean.slice(clean.indexOf("clean"))).toEqual(CLEAN_ARGS);
  });
});

describe("helpers", () => {
  test("tailOf keeps the last lines and strips terminal codes", () => {
    const text = Array.from({ length: 100 }, (_, i) => `line ${i}`).join("\n");
    const tail = tailOf(`\u001b[31mred\u001b[0m\n${text}`);
    expect(tail.split("\n")).toHaveLength(40);
    expect(tail.endsWith("line 99")).toBe(true);
    expect(tailOf("\u001b[31mred\u001b[0m")).toBe("red");
  });
  test("isVersionConflict tells a conflict from a Play rule refusal", () => {
    expect(isVersionConflict("Version conflict")).toBe(true);
    expect(isVersionConflict("node has changed since it was read")).toBe(true);
    expect(isVersionConflict("FailedPrecondition: Play rule x refused")).toBe(false);
    expect(isVersionConflict("FailedPrecondition: Play rule x refused after a version conflict")).toBe(false);
  });
  test("reasonOf keeps the cause of an error chain", () => {
    expect(reasonOf({ stdout: "", stderr: "Error: RPC failed\n\nCaused by:\n    0: connection refused" })).toBe("connection refused");
  });
  test("withCommit appends once", () => {
    const c = { title: "t", url: "u" };
    expect(withCommit(undefined, c)).toEqual([c]);
    expect(withCommit([c], c)).toEqual([c]);
  });
});

describe("the gate's environment", () => {
  const caller = { PATH: process.env.PATH, NODESPACED_SOCKET: "/tmp/caller.sock", NODESPACE_DATABASE: "NodeSpace", HOME: "/h" };

  test("lacks the daemon socket and the database name the caller had set, and keeps the rest", () => {
    const env = gateChildEnv(caller);
    expect("NODESPACED_SOCKET" in env).toBe(false);
    expect("NODESPACE_DATABASE" in env).toBe(false);
    expect(env.NODESPACE_FORCE_CPU).toBe("1");
    expect(env.HOME).toBe("/h");
  });

  test("a child started with it does not see them, while the caller's own environment still holds them", () => {
    const seen = execFileSync("sh", ["-c", 'printf "%s|%s" "${NODESPACED_SOCKET-unset}" "${NODESPACE_DATABASE-unset}"'], {
      env: gateChildEnv(caller) as Record<string, string>,
    }).toString();
    expect(seen).toBe("unset|unset");
    expect(caller.NODESPACED_SOCKET).toBe("/tmp/caller.sock");
    expect(caller.NODESPACE_DATABASE).toBe("NodeSpace");
  });

  test("the real gate subprocess is started with it, and bookkeeping calls are not given it", () => {
    const source = readFileSync(join(import.meta.dir, "merge-pr.ts"), "utf8");
    expect(source).toContain("env: gateChildEnv(process.env)");
    expect(source).not.toContain("gateEnv(process.env)");
  });
});
