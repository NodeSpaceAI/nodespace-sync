#!/usr/bin/env bun
// `bun run merge <PR#>` — gates a pull request on exactly what would land, then
// squash-merges it. This repo has no CI runner for the Rust tests, and `main`
// has no branch protection, so this command is the one full test run of a
// change as it lands (the pre-push hook runs the same gate on the branch alone).
//
//   bun run merge <PR#>             gate, then land
//   bun run merge <PR#> --dry-run   gate only: nothing is merged and nothing is written to the workspace
//   bun run merge <PR#> --database NodeSpace   the workspace database (or set NODESPACE_DATABASE)
//
// The workspace is a named database, not the CLI's default one. The command takes the name from
// `--database <name>` or NODESPACE_DATABASE (the flag wins), passes `--database <name>` on every
// nodespace call, and prints which database it used. With neither given it refuses before the
// gate and before the merge (exit 2): a pull request that landed with its bookkeeping silently
// done against the wrong database is worse than a refusal that costs one rerun. Only `--dry-run`,
// which never touches the workspace, runs without one.
//
// What it does:
//
// - Refuses unless the pull request is open, not a draft, aimed at `main`, from
//   this repository, and its branch is pushed.
// - Builds the tree that would land in one persistent gate checkout
//   (`.worktrees/_gate` under the primary checkout, with its own `target/`, never
//   the primary checkout's): current `origin/main` plus the pull request's net
//   change as one commit. A conflict refuses the pull request.
// - Runs the same gate as the pre-push hook (`scripts/test-gate.ts`) there, with
//   `NODESPACE_FORCE_CPU=1`. That gate takes the machine slot of `gate-lock.ts`,
//   so two heavy runs never overlap; this command takes a lock inside the primary
//   checkout's `.git` so two merges never share the gate checkout.
// - On a pass, checks that neither the branch nor `main` moved while it ran, then
//   lands it with `gh pr merge --squash --delete-branch --match-head-commit
//   <tested head>`: GitHub itself refuses a head that is not the one tested.
// - On a failure it prints the tail of the gate output and merges nothing.
//
// The repository is public: a commit, a branch name or a pull request body names
// no issue. So this command never reads an issue id from the pull request. The
// issue records its pull request (`pull_request.url`) in the workspace, and the
// issues are found by that url (./merge-issue.ts). Taking the pull request moves
// its reviewed issues to ready_to_merge; landing records the commit and sets
// them done; a refusal sends them back to changes_requested with the reason as a
// comment. All of it is best effort: with no workspace daemon the merge still
// goes ahead, and the command prints what it could not write.
//
// Deliberately left out, against nodespace-core's merge command: the team-wide
// queue on origin, stacking several pull requests on one gate run and bisecting
// a failed batch, the eval gates, `--ready` (picking the pull request from the
// workspace) and the stale-script check. One machine, one pull request at a
// time; run it from the primary checkout after `git pull origin main`.
import { existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { gateEnv } from "./test-gate-plan";
import {
  acquireGateLock,
  DISABLE_ENV_VAR,
  formatBusyRefusal,
  isPidAlive,
  registerLockRelease,
  type GateLock,
} from "./gate-lock";
import {
  type IssueReport,
  type Link,
  prUrl,
  reasonOf,
  reportLanded,
  reportQueued,
  reportRefused,
  withDatabase,
  type Run,
  run,
} from "./merge-issue";

export const REPO = "NodeSpaceAI/nodespace-sync";

/** The persistent gate checkout, relative to the primary checkout's root. */
export const GATE_CHECKOUT = join(".worktrees", "_gate");

/**
 * The lock on the gate checkout: inside the repository's git common directory (what
 * `git rev-parse --git-common-dir` says, the same from the primary checkout and from
 * every worktree of it), a path every session of that checkout agrees on whatever its
 * TMPDIR or account, since they all rebuild the same `.worktrees/_gate`. Not core's
 * merge lock, so the two repositories' merges never block each other.
 */
export function gateCheckoutLockPath(commonDir: string): string {
  return join(commonDir, "nodespace-sync-merge.lock");
}

/** The absolute git common directory of the checkout at `cwd`, or null when it cannot be read. */
export async function gitCommonDir(exec: Run, cwd: string): Promise<string | null> {
  const out = await exec(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], { cwd });
  return out.ok && out.stdout !== "" ? out.stdout : null;
}

/**
 * The ignored paths the gate checkout keeps between runs, anchored at its root: the
 * warm builds (`target/`, `target-previous-release/`), `node_modules/`, and the
 * app's ignored build inputs, which the app crate and the gate read when `.core/` is
 * set up and which nothing regenerates before the gate: `.core/` (the pinned core
 * checkout, with its built frontend), `app/binaries/` and `app/resources/` (staged
 * sidecars and resources), `app/gen/` and `app/plugin/permissions/` (Tauri's generated
 * files). `app/tauri.conf.json` and `app/Info.sync.plist` are tracked, so a clean never
 * touches them. A test fails when the app part of `.gitignore` names a path this list
 * does not keep. Kept rather than regenerated: regenerating would need `.core/` at the
 * right pin, and a wrong guess would fail the gate for a reason that is not the pull request's.
 */
export const KEEP_IGNORED = [
  "/target",
  "/target-previous-release",
  "/node_modules",
  "/.core",
  "/app/binaries",
  "/app/resources",
  "/app/gen",
  "/app/plugin/permissions",
];

/**
 * What clears the gate checkout between runs: untracked files, ignored ones too (a
 * generated file a pull request deleted must not mask a failure), except KEEP_IGNORED.
 */
export const CLEAN_ARGS = ["clean", "-fdxq", ...KEEP_IGNORED.flatMap((path) => ["-e", path])];

/** Lines of gate output kept for a refusal. */
export const TAIL_LINES = 40;

const GATE_CHECKOUT_WAIT_MS = 60 * 60 * 1000;
const MERGE_COMMIT_TRIES = 5;
const MERGE_COMMIT_WAIT_MS = 2000;

/** git options that disable repo hooks: the gate checkout's own commits must not run the repo's hooks. */
const NO_HOOKS = ["-c", "core.hooksPath=/dev/null"];

export interface MergeArgs {
  pr: number;
  dryRun: boolean;
  /** The workspace database: `--database`, else NODESPACE_DATABASE; null when neither is given. */
  database: string | null;
}

/** The refusal when no workspace database was given. */
export const NO_DATABASE_MESSAGE =
  "no workspace database given: the issues live in the database named NodeSpace, not the default one. Pass `--database NodeSpace` or set NODESPACE_DATABASE=NodeSpace, then run again (nothing was merged)";

/** The flag, else the environment value; blank counts as not given. */
export function resolveDatabase(flag: string | null, env: string | undefined): string | null {
  const name = (flag ?? env ?? "").trim();
  return name === "" ? null : name;
}

export function parseArgs(argv: string[], env: Record<string, string | undefined> = {}): MergeArgs {
  const usage = "usage: bun run merge <PR#> [--dry-run] [--database <name>]";
  let dryRun = false;
  let database: string | null = null;
  const positional: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--dry-run") dryRun = true;
    else if (a === "--database") {
      const v = argv[++i];
      if (v === undefined || v.startsWith("--")) throw new Error(usage);
      database = v;
    } else if (a.startsWith("--")) throw new Error(usage);
    else positional.push(a);
  }
  const pr = Number(positional[0]);
  if (positional.length !== 1 || !Number.isInteger(pr) || pr <= 0) throw new Error(usage);
  return { pr, dryRun, database: resolveDatabase(database, env.NODESPACE_DATABASE) };
}

/** Terminal colour and cursor codes render as noise in a comment. */
export function stripAnsi(text: string): string {
  return text.replace(new RegExp(`${String.fromCharCode(27)}\\[[0-9;]*[A-Za-z]`, "g"), "");
}

/** The last `TAIL_LINES` lines of `text`, without terminal codes. */
export function tailOf(text: string): string {
  return stripAnsi(text).trim().split("\n").slice(-TAIL_LINES).join("\n");
}

/** What the real gate returns: whether it passed, and the tail of its output. */
export interface GateResult {
  ok: boolean;
  tail: string;
}

/** Everything the command touches outside itself. Tests replace all of it. */
export interface Deps {
  repo: string;
  /** The primary checkout's root. */
  repoRoot: string;
  /** Runs git, gh and nodespace. */
  exec: Run;
  /** Runs the gate in the checkout at the given path. */
  gate: (cwd: string) => Promise<GateResult>;
  /** Takes the lock on the gate checkout; `held: false` means it stayed busy. */
  lock: () => Promise<{ held: boolean; busy: string; release: () => void }>;
  exists: (path: string) => boolean;
  sleep: (ms: number) => Promise<unknown>;
  log: (line: string) => void;
}

interface PullRequest {
  title: string;
  url: string;
  state: string;
  isDraft: boolean;
  headRefName: string;
  baseRefName: string;
  isCrossRepository: boolean;
}

/** How a refusal affects the workspace: a `fault` is the pull request's (it goes back to changes requested); a `retry` is the machine's or a race's, and the issue keeps its place. */
type Refusal = { kind: "fault" | "retry"; reason: string };

const git = (exec: Run, cwd: string, ...args: string[]) => exec(["git", ...NO_HOOKS, ...args], { cwd });

/** The branch's head as origin has it now, or null when it is not there. Read from origin, never from the API, which lags a fresh push. */
async function remoteHead(deps: Deps, ref: string): Promise<{ sha: string | null; reason?: string }> {
  const out = await deps.exec(["git", ...NO_HOOKS, "ls-remote", "origin", ref], { cwd: deps.repoRoot });
  if (!out.ok) return { sha: null, reason: reasonOf(out) };
  const sha = out.stdout
    .split("\n")
    .map((line) => line.split(/\s+/))
    .find(([, name]) => name === ref)?.[0];
  return { sha: sha !== undefined && /^[0-9a-f]{40}$/.test(sha) ? sha : null };
}

/** Prints what the workspace writes did and did not do. */
function say(deps: Deps, what: string, report: IssueReport, quiet = false): void {
  if (report.moved.length > 0 && !quiet) deps.log(`  Workspace: ${what} ${report.moved.join(", ")}.`);
  for (const { id, reason } of report.failed) deps.log(`  ⚠ Workspace: not written for ${id}: ${reason}.`);
}

const unreachable = (err: unknown): IssueReport => ({
  found: [],
  recorded: [],
  moved: [],
  failed: [{ id: "the workspace", reason: err instanceof Error ? err.message : String(err) }],
});

/** Builds the tree that would land in the gate checkout: `origin/main` plus the pull request's net change as one commit. */
async function buildTestedTree(
  deps: Deps,
  gatePath: string,
  pr: PullRequest,
  head: string
): Promise<{ mainSha: string } | Refusal> {
  const { exec } = deps;
  if (!deps.exists(gatePath)) {
    deps.log(`\n▶ Creating the persistent gate checkout at ${gatePath}`);
    const added = await exec(["git", ...NO_HOOKS, "worktree", "add", "--detach", gatePath, "origin/main"], { cwd: deps.repoRoot });
    if (!added.ok) return { kind: "retry", reason: `could not create the gate checkout: ${reasonOf(added)}` };
  }
  const fetchedMain = await git(exec, gatePath, "fetch", "--quiet", "origin", "main");
  if (!fetchedMain.ok) return { kind: "retry", reason: `could not fetch origin main: ${reasonOf(fetchedMain)}` };
  const mainSha = (await git(exec, gatePath, "rev-parse", "FETCH_HEAD")).stdout;
  const fetchedHead = await git(exec, gatePath, "fetch", "--quiet", "origin", `refs/heads/${pr.headRefName}`);
  if (!fetchedHead.ok) return { kind: "retry", reason: `could not fetch the branch: ${reasonOf(fetchedHead)}` };
  const fetched = (await git(exec, gatePath, "rev-parse", "FETCH_HEAD")).stdout;
  if (fetched !== head) return { kind: "retry", reason: `the branch moved while it was being fetched (${head.slice(0, 9)} to ${fetched.slice(0, 9)}); run again.` };

  // A clean slate: nothing from the previous run, ignored files included, but not the warm state (see CLEAN_ARGS).
  const reset = await git(exec, gatePath, "checkout", "--quiet", "--force", "--detach", mainSha);
  if (!reset.ok) return { kind: "retry", reason: `could not reset the gate checkout: ${reasonOf(reset)}` };
  await git(exec, gatePath, ...CLEAN_ARGS);

  const merge = await git(exec, gatePath, "merge", "--squash", head);
  if (!merge.ok) {
    const unmerged = (await git(exec, gatePath, "diff", "--name-only", "--diff-filter=U")).stdout.split("\n").filter((p) => p !== "");
    await git(exec, gatePath, "reset", "--quiet", "--hard", "HEAD");
    if (unmerged.length > 0) {
      return {
        kind: "fault",
        reason: `it conflicts with main in: ${unmerged.join(", ")}. Merge or rebase origin/main, resolve the conflicts, push, and run the merge again.`,
      };
    }
    return { kind: "retry", reason: `replaying it onto main failed, and not on a conflict: ${reasonOf(merge)}` };
  }
  const commit = await git(exec, gatePath, "commit", "--quiet", "--allow-empty", "-m", pr.title);
  if (!commit.ok) {
    await git(exec, gatePath, "reset", "--quiet", "--hard", "HEAD");
    return { kind: "retry", reason: `could not commit the tested tree: ${reasonOf(commit)}` };
  }
  const tree = (await git(exec, gatePath, "rev-parse", "HEAD^{tree}")).stdout;
  const mainTree = (await git(exec, gatePath, "rev-parse", `${mainSha}^{tree}`)).stdout;
  if (tree === mainTree) return { kind: "fault", reason: "it has no changes beyond main: main already contains everything it does." };
  return { mainSha };
}

/** The merge commit GitHub made, which can lag the merge by a few seconds. */
async function readMergeCommit(deps: Deps, pr: number): Promise<Link | string> {
  let reason = "";
  for (let tries = 1; tries <= MERGE_COMMIT_TRIES; tries++) {
    const view = await deps.exec(["gh", "pr", "view", String(pr), "--repo", deps.repo, "--json", "title,mergeCommit"]);
    if (view.ok) {
      const parsed = JSON.parse(view.stdout) as { title: string; mergeCommit: { oid: string } | null };
      if (parsed.mergeCommit?.oid) return { title: `${parsed.title} (#${pr})`, url: `https://github.com/${deps.repo}/commit/${parsed.mergeCommit.oid}` };
      reason = `GitHub does not report a merge commit for #${pr}`;
    } else {
      reason = reasonOf(view);
    }
    if (tries < MERGE_COMMIT_TRIES) await deps.sleep(MERGE_COMMIT_WAIT_MS);
  }
  return reason;
}

/** Returns the process exit code: 0 when the pull request landed (or, with --dry-run, passed the gate). */
export async function mergePr(args: MergeArgs, deps: Deps): Promise<number> {
  const { pr: number, dryRun } = args;
  const { log, exec } = deps;
  if (args.database === null && !dryRun) {
    log(`\n✗ #${number} was not merged: ${NO_DATABASE_MESSAGE}\n`);
    return 2;
  }
  // Every workspace call goes through `workspace`, so none can fall back to the default database.
  const workspace: Run = args.database === null ? exec : withDatabase(exec, args.database);
  log(args.database === null ? "Workspace database: none (dry run, the workspace is not used)" : `Workspace database: ${args.database}`);
  const url = prUrl(deps.repo, number);

  const view = await exec(["gh", "pr", "view", String(number), "--repo", deps.repo, "--json", "title,url,state,isDraft,headRefName,baseRefName,isCrossRepository"]);
  if (!view.ok) {
    log(`\n✗ Could not read #${number}: ${reasonOf(view)}\n`);
    return 1;
  }
  const pr = JSON.parse(view.stdout) as PullRequest;

  // A refusal. Only a `fault` touches the workspace, and never in a dry run.
  const refuse = async ({ kind, reason }: Refusal, tail = ""): Promise<number> => {
    log(`\n✗ #${number} was not merged: ${reason}\n`);
    if (tail !== "") log(`Gate output (last ${TAIL_LINES} lines):\n${tail}\n`);
    if (kind === "fault" && !dryRun) {
      const note = tail === "" ? reason : `${reason}\n\n${tail}`;
      say(deps, "sent back to changes requested:", await reportRefused(workspace, url, number, note).catch(unreachable));
    }
    return 1;
  };

  if (pr.state !== "OPEN") return refuse({ kind: "retry", reason: `it is ${pr.state.toLowerCase()}, not open.` });
  if (pr.isDraft) return refuse({ kind: "retry", reason: "it is a draft. Mark it ready for review first." });
  if (pr.baseRefName !== "main") return refuse({ kind: "retry", reason: `it targets ${pr.baseRefName}, not main.` });
  if (pr.isCrossRepository) return refuse({ kind: "retry", reason: "it comes from a fork, whose branch is not this repository's to land." });
  const pushed = await remoteHead(deps, `refs/heads/${pr.headRefName}`);
  if (pushed.sha === null) {
    return refuse({ kind: "retry", reason: pushed.reason ? `could not ask origin for the branch: ${pushed.reason}` : "its head branch is not pushed to origin. Push it first." });
  }
  const head = pushed.sha;

  if (!dryRun) say(deps, "ready to merge:", await reportQueued(workspace, url).catch(unreachable));

  const lock = await deps.lock();
  if (!lock.held) return refuse({ kind: "retry", reason: lock.busy });
  try {
    const gatePath = join(deps.repoRoot, GATE_CHECKOUT);
    log(`\n▶ Gating #${number} (${head.slice(0, 9)}) on current main in ${gatePath}`);
    const built = await buildTestedTree(deps, gatePath, pr, head);
    if ("kind" in built) return refuse(built);

    const gate = await deps.gate(gatePath);
    if (!gate.ok) return refuse({ kind: "fault", reason: "the gate failed on it, on top of main. Reproduce on the branch after merging origin/main, fix, push, and run the merge again." }, gate.tail);
    log(`\n✓ The gate passed on ${head.slice(0, 9)} on top of main ${built.mainSha.slice(0, 9)}.`);
    if (dryRun) {
      log("  --dry-run: nothing was merged and nothing was written to the workspace.\n");
      return 0;
    }

    // What was tested must be what lands: neither the branch nor main may have moved while the gate ran.
    const nowHead = await remoteHead(deps, `refs/heads/${pr.headRefName}`);
    if (nowHead.sha !== head) return refuse({ kind: "retry", reason: "the branch was pushed to while the gate ran, so the tested tree is not what would land. Run the merge again." });
    const nowMain = await remoteHead(deps, "refs/heads/main");
    if (nowMain.sha !== built.mainSha) return refuse({ kind: "retry", reason: "main moved while the gate ran, so the tested tree is not what would land. Run the merge again." });

    const merged = await exec(["gh", "pr", "merge", String(number), "--repo", deps.repo, "--squash", "--delete-branch", "--match-head-commit", head, "--subject", `${pr.title} (#${number})`]);
    if (!merged.ok) {
      // A merge that went through with its response lost is a landing.
      // Only the pull request's own state makes a refusal definite; a 5xx, a rate limit or a view that
      // fails says nothing about it, and must not send its issue back.
      const after = await exec(["gh", "pr", "view", String(number), "--repo", deps.repo, "--json", "state,isDraft,mergeable"]);
      const now = after.ok ? (JSON.parse(after.stdout) as { state: string; isDraft: boolean; mergeable: string }) : null;
      if (now?.state !== "MERGED") {
        const why = now === null ? null : now.isDraft ? "it is a draft" : now.state === "CLOSED" ? "it was closed" : now.mergeable === "CONFLICTING" ? "it conflicts with main" : null;
        if (why !== null) return refuse({ kind: "fault", reason: `GitHub refused the merge: ${why} (${reasonOf(merged)}).` });
        return refuse({ kind: "retry", reason: `the merge did not go through and GitHub gave no reason that is the pull request's (${reasonOf(merged)}). Run the merge again.` });
      }
    }
  } finally {
    lock.release();
  }

  log(`\n✓ #${number} landed.`);
  const commit = await readMergeCommit(deps, number);
  if (typeof commit === "string") {
    log(`  ⚠ Could not read the merge commit (${commit}), so nothing was recorded on the issue. Record the commit of ${url} by hand and set the issue Done.`);
  } else {
    const report = await reportLanded(workspace, url, commit).catch(unreachable);
    if (report.recorded.length > 0) log(`  Workspace: recorded ${commit.url} on ${report.recorded.join(", ")}.`);
    say(deps, "set Done:", report);
    if (report.found.length === 0 && report.failed.length === 0) {
      log(`  No issue in the workspace holds ${url}, so nothing was recorded. To record it: add ${commit.url} to the issue's commits and set it Done.`);
    }
    if (report.failed.length > 0) log(`  Not written: record ${commit.url} on the issue that holds ${url}, and set it Done.`);
  }
  log(`  Next: remove the worktree and local branch of ${pr.headRefName} (\`git worktree remove <path>\`, \`git branch -D <name>\`), then \`git pull origin main\` in the primary checkout.\n`);
  return 0;
}

/** Variables the gate must not inherit: the caller's daemon socket and workspace database are for the bookkeeping calls, not for tests. */
export const GATE_UNSET_ENV = ["NODESPACED_SOCKET", "NODESPACE_DATABASE"] as const;

/** The gate subprocess's environment: `base` with the gate's variables laid over it and GATE_UNSET_ENV removed. `base` is not changed, so the bookkeeping calls keep theirs. */
export function gateChildEnv(base: Record<string, string | undefined>): Record<string, string | undefined> {
  const env = gateEnv(base);
  for (const name of GATE_UNSET_ENV) delete env[name];
  return env;
}

/** Streams a child's output through, keeping the tail for a refusal. */
async function realGate(cwd: string): Promise<GateResult> {
  const proc = Bun.spawn(["bun", "run", "scripts/test-gate.ts"], {
    cwd,
    env: gateChildEnv(process.env) as Record<string, string>,
    stdout: "pipe",
    stderr: "pipe",
    stdin: "ignore",
  });
  const lines: string[] = [];
  const pump = async (stream: ReadableStream<Uint8Array>, out: { write(text: string): unknown }) => {
    const decoder = new TextDecoder();
    let partial = "";
    for await (const chunk of stream) {
      const text = decoder.decode(chunk, { stream: true });
      out.write(text);
      const parts = (partial + text).split("\n");
      partial = parts.pop() ?? "";
      lines.push(...parts);
      if (lines.length > TAIL_LINES * 2) lines.splice(0, lines.length - TAIL_LINES);
    }
    if (partial !== "") lines.push(partial);
  };
  await Promise.all([pump(proc.stdout, process.stdout), pump(proc.stderr, process.stderr), proc.exited]);
  return { ok: proc.exitCode === 0, tail: tailOf(lines.join("\n")) };
}

async function realLock(commonDir: string): Promise<{ held: boolean; busy: string; release: () => void }> {
  const lock: GateLock = await acquireGateLock({
    lockPath: gateCheckoutLockPath(commonDir),
    what: "gate checkout of `bun run merge`",
    kind: "nodespace-sync merge",
    maxWaitMs: GATE_CHECKOUT_WAIT_MS,
    quietTimeout: true,
  });
  registerLockRelease(lock);
  const held = lock.held || process.env[DISABLE_ENV_VAR] !== undefined;
  const holder = lock.lastHolder;
  const busy = formatBusyRefusal("gate checkout", holder, "run the merge again", Date.now(), holder !== null && !isPidAlive(holder.pid)).trim().replace(/^✗ /, "");
  return { held, busy, release: () => lock.release() };
}

/** The primary checkout's root, even when run from one of its worktrees. */
async function primaryRoot(): Promise<string> {
  const common = await run(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"]);
  if (!common.ok) throw new Error(`not inside a git checkout: ${reasonOf(common)}`);
  return resolve(dirname(common.stdout));
}

if (import.meta.main) {
  let code = 1;
  try {
    const args = parseArgs(process.argv.slice(2), process.env);
    const commonDir = await gitCommonDir(run, process.cwd());
    if (commonDir === null) throw new Error("not inside a git checkout");
    const repoRoot = await primaryRoot();
    code = await mergePr(args, {
      repo: REPO,
      repoRoot,
      exec: run,
      gate: realGate,
      lock: () => realLock(commonDir),
      exists: existsSync,
      sleep: Bun.sleep,
      log: (line) => console.log(line),
    });
  } catch (err) {
    console.error(`\n✗ ${err instanceof Error ? err.message : String(err)}\n`);
  }
  process.exit(code);
}
