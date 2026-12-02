// lib.ts: helpers for the e2e scenario: daemon process control, a gRPC client over the daemon's Unix socket
// (the sync proto + core's node proto, loaded at runtime with @grpc/grpc-js installed under $E2E/drv by run.sh),
// the "browser" sign-in, SQL against the scratch Postgres and a small step recorder.
import { createRequire } from "node:module";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync, readdirSync } from "node:fs";
import { browse } from "./browser.ts";
import { SQL } from "bun";
import { sign } from "./gen-anon.ts";

export const E2E = process.env.E2E ?? "/private/tmp/e2e";
const req = createRequire(`${E2E}/drv/x.js`);
const grpc = req("@grpc/grpc-js"), loader = req("@grpc/proto-loader");
export const env = (k: string) => { const v = process.env[k]; if (!v) throw new Error(`env ${k} not set (source scripts/e2e/env.sh)`); return v; };
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export async function until<T>(what: string, fn: () => Promise<T | null | undefined | false>, ms = 30000, every = 400): Promise<T> {
  const t0 = Date.now(); let last: unknown;
  while (Date.now() - t0 < ms) { try { const v = await fn(); if (v) return v as T; } catch (e) { last = e; } await sleep(every); }
  throw new Error(`timed out after ${ms}ms waiting for ${what}${last ? ` (last error: ${String(last).slice(0, 200)})` : ""}`);
}

// ---- SQL on the scratch Postgres (superuser; for assertions and operator steps only) ----
export const pg = new SQL({ url: `postgres://postgres@127.0.0.1:${process.env.PGPORT ?? 55300}/postgres`, max: 2 });
export const q = (text: string, params: unknown[] = []) => pg.unsafe(text, params);
// run SQL as another DB role (e.g. the operator), the way an operator's psql session would
export async function asRole(role: string, text: string) {
  const s = new SQL({ url: `postgres://${role}@127.0.0.1:${process.env.PGPORT ?? 55300}/postgres`, max: 1 });
  try { return await s.unsafe(text); } finally { await s.close(); }
}

// ---- gRPC ----
function load(files: string[], includeDirs: string[]) {
  return grpc.loadPackageDefinition(loader.loadSync(files, { keepCase: false, longs: String, enums: String, defaults: true, oneofs: true, includeDirs }));
}
export function findCoreProto(syncRepo: string): string {
  const lock = readFileSync(`${syncRepo}/Cargo.toml`, "utf8").match(/nodespace-core\.git", rev = "([0-9a-f]{7})/)?.[1];
  const base = `${process.env.HOME}/.cargo/git/checkouts`;
  for (const d of readdirSync(base).filter((x) => x.startsWith("nodespace-core-"))) for (const r of readdirSync(`${base}/${d}`)) if (lock && r.startsWith(lock)) return `${base}/${d}/${r}/packages/proto/proto`;
  throw new Error("core proto checkout not found (build the daemon first)");
}
export class Client {
  sync: any; node: any;
  constructor(sock: string, syncRepo: string) {
    const core = findCoreProto(syncRepo);
    const s: any = load([`${syncRepo}/nodespaced-sync/proto/nodespace_sync.proto`], [`${syncRepo}/nodespaced-sync/proto`]);
    const n: any = load([`${core}/node_service.proto`], [core]);
    const cred = grpc.credentials.createInsecure();
    this.sync = new s.nodespace.sync.v1.CloudSyncService(`unix:${sock}`, cred);
    this.node = new n.nodespace.NodeService(`unix:${sock}`, cred);
    const i: any = load([`${core}/import_service.proto`], [core]);
    this.importer = new i.nodespace.ImportService(`unix:${sock}`, cred);
  }
  importer: any;
  // `nodespace import file <path>`: the import RPC the CLI calls. Resolves with the per-file results of the final progress event.
  importMarkdown(filePath: string, options: object = {}): Promise<any[]> {
    return new Promise((res, rej) => {
      let results: any[] = [];
      const st = this.importer.ImportMarkdown({ filePath, options });
      st.on("data", (e: any) => { if (e.results?.length) results = e.results; });
      st.on("error", (e: any) => rej(new Error(`ImportMarkdown: ${e.code} ${e.details}`)));
      st.on("end", () => res(results));
    });
  }
  // `database`: route a node call to that registry database (core's x-ns-database-id header); without it the daemon serves its default database.
  // The registry database node calls are routed to when a step names none. A bind that creates a database (every bind but the
  // owner's first) does not make it the daemon's default, so without this a member's node calls would read the unbound default database.
  defaultDb?: string;
  call<T = any>(svc: "sync" | "node", method: string, request: object = {}, database?: string): Promise<T> {
    database ??= svc === "node" ? this.defaultDb : undefined;
    const md = new grpc.Metadata(); if (database) md.set("x-ns-database-id", database);
    return new Promise((res, rej) => (this as any)[svc][method](request, md, (e: any, r: T) => (e ? rej(Object.assign(new Error(`${method}: ${e.code} ${e.details}`), { grpc: e })) : res(r))));
  }
  watch(method: "WatchSyncStatus" | "WatchConflicts", onEvent: (e: any) => void) {
    const st = this.sync[method]({}); st.on("data", onEvent); st.on("error", () => {}); return () => st.cancel();
  }
}

// ---- daemon process ----
export class Daemon {
  proc: any; client!: Client; home: string; sock: string; urlFile: string; log: string;
  autoBind = true; bindPrompts: any[] = [];
  statuses: any[] = []; conflicts: any[] = []; stopWatch: (() => void)[] = [];
  constructor(public name: string, public syncRepo: string, public bin: string) {
    this.home = `${E2E}/h-${name}`; this.sock = `${E2E}/s-${name}.sock`; this.urlFile = `${E2E}/open-${name}.url`; this.log = `${E2E}/log/daemon-${name}.log`;
  }
  // `keepHome`: a restart of the same device (database, sync state and journal stay; the session does not, there is no keychain in the rig).
  async start(keepHome = false) {
    if (!keepHome) rmSync(this.home, { recursive: true, force: true });
    mkdirSync(this.home, { recursive: true }); mkdirSync(`${E2E}/shim`, { recursive: true });
    writeFileSync(`${E2E}/shim/open`, `#!/bin/sh\n# e2e rig: never open a real browser; record the URL for the scripted "browser"\necho "$1" > "$E2E_OPEN_OUT"\n`, { mode: 0o755 });
    rmSync(this.sock, { force: true }); rmSync(this.urlFile, { force: true });
    this.proc = Bun.spawn([this.bin], {
      stdout: Bun.file(this.log), stderr: Bun.file(this.log),
      env: { PATH: `${E2E}/shim:/usr/bin:/bin`, HOME: this.home, NODESPACE_HOME: this.home, NODESPACED_SOCKET: this.sock,
        NODESPACED_MODEL_PATH: `${this.home}/no-model.gguf`, NODESPACED_SYNC_SUPABASE_URL: env("SUPA_URL"), NODESPACED_SYNC_ANON_KEY: sign({ role: "anon", iss: "e2e", dev: this.name, exp: Math.floor(Date.now() / 1000) + 86400 }, env("JWT_SECRET")),
        NODESPACED_SYNC_HOST: env("WORKER_ORIGIN"), E2E_OPEN_OUT: this.urlFile, RUST_LOG: process.env.DAEMON_RUST_LOG ?? "info,nodespace_sync=debug,nodespaced=debug" },
    });
    await until(`daemon ${this.name} socket`, async () => existsSync(this.sock), 60000);
    this.client = new Client(this.sock, this.syncRepo);
    await until(`daemon ${this.name} gRPC`, () => this.client.call("node", "GetDaemonVersion"), 30000);
    this.stopWatch.push(this.client.watch("WatchSyncStatus", (e) => {
      this.statuses.push({ ...e, at: Date.now() });
      // The bind choice (ADR-106) comes after the browser sign-in and before anything is bound. Unless a step wants to see the prompt
      // (`autoBind = false`), answer it as the earlier flow behaved: the owner's first bind uses the database it has, every other bind starts fresh.
      if (this.autoBind && e.state === "AWAITING_BIND_CHOICE") {
        this.bindPrompts.push(e.bindChoice);
        this.client.call("sync", "ConfirmBind", { choice: e.bindChoice?.ownerFirstBind ? "BIND_CHOICE_USE_CURRENT" : "BIND_CHOICE_START_FRESH" }).catch(() => {});
      }
    }));
    if (this.client.sync.WatchConflicts) this.stopWatch.push(this.client.watch("WatchConflicts", (e) => this.conflicts.push(e))); // absent before the conflict-journal PR
  }
  async stop() { if (!this.proc) return; this.stopWatch.forEach((f) => f()); this.stopWatch = []; this.proc?.kill(); await this.proc?.exited; this.proc = null; this.statuses = []; this.mark = 0; }
  lastState() { return this.statuses.at(-1)?.state; }
  async state(...wanted: string[]) { return until(`${this.name} state ${wanted.join("|")} (last: ${this.lastState()} ${this.statuses.at(-1)?.detail ?? ""})`, async () => this.statuses.find((s, i) => i >= this.mark && wanted.includes(s.state)), 60000); }
  mark = 0; markNow() { this.mark = this.statuses.length; }
  // The person's browser sign-in: InitiateOAuth makes the daemon "open" a URL (our shim records it), the
  // scripted browser then plays the Worker's pages and ends at the daemon's loopback /cb.
  async signIn(user: { id: string; email: string }, workspace?: string) {
    await fetch(`${env("SUPA_URL")}/__e2e/user`, { method: "POST", body: JSON.stringify(user) });
    this.markNow();
    await this.client.call("sync", "InitiateOAuth", { userHint: user.email });
    const url = (await until("browser URL from the daemon", async () => existsSync(this.urlFile) && readFileSync(this.urlFile, "utf8").trim())) as string;
    rmSync(this.urlFile, { force: true });
    const result = await browse(url, { workspace, origin: env("WORKER_ORIGIN") });
    if (!this.client.defaultDb) { // route this device's node calls to the database the sign-in bound (the bind answer may still be in flight)
      const row = await until("the bound database", async () => ((await this.client.call("sync", "ListWorkspaces")).workspaces as any[]).find((w) => w.databaseId && w.active), 30000).catch(() => null);
      if (row) this.client.defaultDb = row.databaseId;
    }
    return result;
  }
}

// ---- step recorder ----
export type Result = { id: string; step: string; status: "PASS" | "FAIL" | "BLOCKED"; detail: string; owner: string };
export class Blocked extends Error { constructor(public reason: string, public owner: string) { super(reason); } }
export const results: Result[] = [];
let stopped = false; // E2E_STOP_AFTER=<step id>: run the scenario only up to and including that step
export async function step(id: string, title: string, owner: string, fn: () => Promise<string | void>) {
  if (stopped) return;
  if (process.env.E2E_ONLY && !process.env.E2E_ONLY.split(",").includes(id)) return; // E2E_ONLY=0,1,2,10,11l: run only the listed steps (the setup ones are yours to list)
  if (process.env.E2E_STOP_AFTER === id) stopped = true;
  const t0 = Date.now(); process.stdout.write(`[${id}] ${title} ... `);
  try { const d = (await fn()) ?? ""; results.push({ id, step: title, status: "PASS", detail: String(d), owner: "" }); console.log(`PASS ${d ? "(" + d + ")" : ""} ${Date.now() - t0}ms`); }
  catch (e: any) {
    if (e instanceof Blocked) { results.push({ id, step: title, status: "BLOCKED", detail: e.reason, owner: e.owner }); console.log(`BLOCKED ${e.reason} [${e.owner}]`); }
    else { results.push({ id, step: title, status: "FAIL", detail: String(e?.message ?? e).slice(0, 400), owner }); console.log(`FAIL ${String(e?.message ?? e).slice(0, 400)}`); }
  }
}
export function table() {
  return ["| Step | Result | Detail | Owner |", "|---|---|---|---|", ...results.map((r) => `| ${r.id} ${r.step} | ${r.status} | ${r.detail.replace(/\|/g, "/").replace(/\n/g, " ")} | ${r.owner} |`)].join("\n");
}
