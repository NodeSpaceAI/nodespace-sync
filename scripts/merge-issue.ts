// The merge command's side of an issue's life in the NodeSpace workspace
// (scripts/merge-pr.ts). The Sync repository is public, so a commit, a branch
// name or a pull request body never names an issue. The link runs the other
// way: the issue records its pull request (`pull_request`, a title and a url),
// and this module finds the issues of a pull request by that url.
//
// What happens to those issues:
//   in_review, changes_requested  -> ready_to_merge   when the merge command takes the pull request
//   in_review, ready_to_merge     -> changes_requested, with the reason as a comment, when it refuses
//   any status but done/cancelled -> done, with the landed commit appended to `commits`, when it lands
//
// Everything here is best effort: a merge may run on a machine with no
// workspace daemon, and that must never change whether the pull request
// merges. What could not be written is returned, so the caller can say so. A
// write carries the version that was read, so a concurrent edit is never
// overwritten blindly; on a version conflict the issue is read again once and
// the write retried if it still holds this pull request.
import { $ } from "bun";

/** The outcome of one command: its exit status and its trimmed output. */
export interface RunResult {
  ok: boolean;
  stdout: string;
  stderr: string;
}

export interface RunOptions {
  cwd?: string;
  env?: Record<string, string | undefined>;
}

/** Runs a command. Injected everywhere, so tests never start a process. */
export type Run = (command: string[], options?: RunOptions) => Promise<RunResult>;

/** The real runner: Bun's `$` passes each argument as one argv entry, never through a shell. */
export const run: Run = async (command, options = {}) => {
  let shell = $`${command}`.quiet().nothrow();
  if (options.cwd !== undefined) shell = shell.cwd(options.cwd);
  if (options.env !== undefined) shell = shell.env({ ...process.env, ...options.env } as Record<string, string>);
  const result = await shell;
  return { ok: result.exitCode === 0, stdout: result.stdout.toString().trim(), stderr: result.stderr.toString().trim() };
};

/**
 * Every `nodespace` call gets `--database <name>` (a global flag, before the
 * subcommand), so a call never falls back to the CLI's default database; other
 * commands pass through. The workspace is a named database, not the default.
 */
export function withDatabase(exec: Run, database: string): Run {
  return (command, options) => (command[0] === "nodespace" ? exec(["nodespace", "--database", database, ...command.slice(1)], options) : exec(command, options));
}

export interface Link {
  title: string;
  url: string;
}

/** What could not be written, and what was. */
export interface IssueReport {
  /** Issues that hold the pull request. */
  found: string[];
  /** Issues that now carry the landed commit. */
  recorded: string[];
  /** Issues whose status was moved. */
  moved: string[];
  /** Writes that did not happen, each with why; an id that is not one names what could not even be looked up. */
  failed: { id: string; reason: string }[];
}

const emptyReport = (): IssueReport => ({ found: [], recorded: [], moved: [], failed: [] });

/** The statuses from which taking a pull request into the merge command marks its issue ready to merge. */
const REVIEWED: readonly string[] = ["in_review", "changes_requested"];
/** The statuses a refused pull request sends back to changes requested. */
const WAITING: readonly string[] = ["in_review", "ready_to_merge"];
/** The statuses an issue never leaves by a landing. */
const FINISHED: readonly string[] = ["done", "cancelled"];

/** The URL of PR `pr` of `repo` ("owner/name"). */
export function prUrl(repo: string, pr: number): string {
  return `https://github.com/${repo}/pull/${pr}`;
}

/**
 * The human-readable cause from a failed command's output. For an anyhow error
 * chain (`Error: ...\n\nCaused by:\n    ...`) this keeps the cause lines, so
 * the daemon's own message (a Play rule refusal, say) is what the caller sees.
 */
export function reasonOf(result: { stdout: string; stderr: string }): string {
  const raw = result.stderr.trim() || result.stdout.trim();
  if (raw === "") return "no output";
  const match = /\r?\n\s*Caused by:\s*\r?\n/.exec(raw);
  const firstLine = (text: string) => text.split(/\r?\n/).find((line) => line.trim() !== "")?.trim() ?? "";
  if (!match) return firstLine(raw) || "no output";
  const head = firstLine(raw.slice(0, match.index));
  const causeBody = raw.slice(match.index + match[0].length);
  const isNumbered = /^\s*0:\s/.test(causeBody);
  const causes: string[] = [];
  for (const line of causeBody.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (trimmed === "") continue;
    if (/^Stack backtrace:\s*$/.test(trimmed)) break;
    const numbered = isNumbered ? /^\d+:\s*(.*)$/.exec(trimmed) : null;
    if (numbered) causes.push(numbered[1]);
    else if (causes.length === 0) causes.push(trimmed);
    else causes[causes.length - 1] += ` ${trimmed}`;
  }
  const cause = causes.join(": ");
  if (cause === "") return head || "no output";
  if (head === "" || /\bRPC failed$/.test(head)) return cause;
  return `${head}: ${cause}`;
}

/**
 * Whether a failed write failed on an optimistic-concurrency version conflict:
 * either the CLI's formatted notice ("has changed since it was read") or the
 * daemon's raw Aborted status ("Version conflict"). A Play rule refusal is not.
 */
export function isVersionConflict(reason: string): boolean {
  if (/^FailedPrecondition:\s*Play rule\b/i.test(reason)) return false;
  return /\bversion conflict\b/i.test(reason) || /has changed since it was read/i.test(reason);
}

/** `existing` plus `commit`, unless a commit with the same URL is already recorded. */
export function withCommit(existing: unknown, commit: Link): Link[] {
  const list = Array.isArray(existing) ? (existing as Link[]) : [];
  return list.some((c) => c?.url === commit.url) ? list : [...list, commit];
}

interface IssueNode {
  id: string;
  version: number;
  properties: Record<string, unknown>;
}

const statusOf = (node: IssueNode): string | null => (typeof node.properties.status === "string" ? node.properties.status : null);
const pullRequestOf = (node: IssueNode): string | null => {
  const pr = node.properties.pull_request as { url?: unknown } | null | undefined;
  return typeof pr?.url === "string" ? pr.url : null;
};

/** The issues whose recorded pull request is `url`, or the reason they could not be read. */
async function issuesHolding(exec: Run, url: string): Promise<IssueNode[] | string> {
  const filters = [{ type: "property", operator: "equals", property: "pull_request.url", value: url, stored: true }];
  const result = await exec(["nodespace", "query", "--type", "issue", "--json", "--limit", "200", "--filters", JSON.stringify(filters)]);
  if (!result.ok) return reasonOf(result);
  const parsed = JSON.parse(result.stdout) as { nodes?: { id: string; version: number; properties?: Record<string, unknown> }[] };
  return (parsed.nodes ?? []).map((n) => ({ id: n.id, version: n.version, properties: n.properties ?? {} }));
}

/** One issue as it is now: null when it no longer exists, a string when it could not be read. */
async function readIssue(exec: Run, id: string): Promise<IssueNode | null | string> {
  const result = await exec(["nodespace", "node", "batch-get", "--id", id, "--json"]);
  if (!result.ok) return reasonOf(result);
  const [node] = (JSON.parse(result.stdout).nodes ?? []) as { id: string; version: number; properties?: Record<string, unknown> }[];
  return node === undefined ? null : { id: node.id, version: node.version, properties: node.properties ?? {} };
}

/**
 * Applies `write` to an issue at the version it was read. On a version
 * conflict the issue is read again once; `write` is given the fresh node and
 * returns a command to retry, or a reason not to (the issue moved on). Returns
 * null on success, else the reason.
 */
async function writeAtVersion(
  exec: Run,
  node: IssueNode,
  url: string,
  command: (node: IssueNode) => string[] | { skip: string } | null
): Promise<string | null> {
  const first = command(node);
  if (first === null) return null;
  if (!Array.isArray(first)) return first.skip;
  const set = await exec(first);
  if (set.ok) return null;
  const reason = reasonOf(set);
  if (!isVersionConflict(reason)) return reason;
  const fresh = await readIssue(exec, node.id);
  if (typeof fresh === "string") return fresh;
  if (fresh === null) return "node no longer exists";
  const held = pullRequestOf(fresh);
  if (held !== url) return held ? `pull request changed to ${held}` : "pull request was cleared";
  const retry = command(fresh);
  if (retry === null) return null;
  if (!Array.isArray(retry)) return retry.skip;
  const second = await exec(retry);
  return second.ok ? null : reasonOf(second);
}

async function moveHolding(
  exec: Run,
  url: string,
  to: string,
  canMove: (status: string | null) => boolean,
  note: string | null,
  report: IssueReport
): Promise<void> {
  let rows: IssueNode[] | string;
  try {
    rows = await issuesHolding(exec, url);
  } catch (err) {
    rows = err instanceof Error ? err.message : String(err);
  }
  if (typeof rows === "string") {
    report.failed.push({ id: `the issues holding ${url}`, reason: rows });
    return;
  }
  for (const row of rows) {
    if (!report.found.includes(row.id)) report.found.push(row.id);
    if (!canMove(statusOf(row))) continue;
    try {
      const reason = await writeAtVersion(exec, row, url, (node) => {
        const status = statusOf(node);
        if (status === to) return null;
        if (!canMove(status)) return { skip: status === null ? "status was cleared" : `status changed to ${status}` };
        return ["nodespace", "node", "set-status", node.id, to, "--version", String(node.version)];
      });
      if (reason !== null) {
        report.failed.push({ id: row.id, reason });
        continue;
      }
      report.moved.push(row.id);
      if (note !== null) {
        const written = await exec(["nodespace", "comment", "add", row.id, "--content", note]);
        if (!written.ok) report.failed.push({ id: row.id, reason: `moved, but the reason was not written: ${reasonOf(written)}` });
      }
    } catch (err) {
      report.failed.push({ id: row.id, reason: err instanceof Error ? err.message : String(err) });
    }
  }
}

/** Taking the pull request into the merge command leaves its reviewed issues ready to merge; any other status is left alone. */
export async function reportQueued(exec: Run, url: string): Promise<IssueReport> {
  const report = emptyReport();
  await moveHolding(exec, url, "ready_to_merge", (s) => s !== null && REVIEWED.includes(s), null, report);
  return report;
}

/** A refused pull request leaves its issues in changes requested, with the reason as a comment on each. */
export async function reportRefused(exec: Run, url: string, pr: number, reason: string): Promise<IssueReport> {
  const report = emptyReport();
  await moveHolding(exec, url, "changes_requested", (s) => s !== null && WAITING.includes(s), `Merge: #${pr} was not merged. ${reason}`, report);
  return report;
}

/**
 * A landed pull request: `commit` is appended to each holding issue's
 * `commits` (written whole, so the list is read first), then the issue is
 * set to done. The commit is recorded first, so an issue that cannot be set
 * done still carries it.
 */
export async function reportLanded(exec: Run, url: string, commit: Link): Promise<IssueReport> {
  const report = emptyReport();
  let rows: IssueNode[] | string;
  try {
    rows = await issuesHolding(exec, url);
  } catch (err) {
    rows = err instanceof Error ? err.message : String(err);
  }
  if (typeof rows === "string") {
    report.failed.push({ id: `the issues holding ${url}`, reason: rows });
    return report;
  }
  for (const row of rows) {
    report.found.push(row.id);
    try {
      const failure = await writeAtVersion(exec, row, url, (node) => {
        const commits = withCommit(node.properties.commits, commit);
        const before = Array.isArray(node.properties.commits) ? node.properties.commits.length : 0;
        if (commits.length === before) return null;
        return ["nodespace", "node", "update", node.id, "--version", String(node.version), "--properties", JSON.stringify({ commits })];
      });
      if (failure !== null) report.failed.push({ id: row.id, reason: `the commit was not recorded: ${failure}` });
      else report.recorded.push(row.id);
    } catch (err) {
      report.failed.push({ id: row.id, reason: err instanceof Error ? err.message : String(err) });
    }
  }
  // Re-read each issue for its status and version: the commit write above changed the version.
  const done = emptyReport();
  await moveHolding(exec, url, "done", (s) => s === null || !FINISHED.includes(s), null, done);
  report.moved.push(...done.moved);
  report.failed.push(...done.failed.filter((f) => !f.id.startsWith("the issues holding")));
  return report;
}
