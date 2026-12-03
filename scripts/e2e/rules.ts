// rules.ts: two board criteria proven on two real daemons (owner O and member M) against the rig's real Postgres/PostgREST/Worker and the fake Supabase.
//   bun rules.ts <sync-repo-dir> <nodespaced-binary>        (run.sh rules <sync-repo> <nodespaced>)
// Setup: 0 start, 1 O signs in, 2 O adds M and M signs in. Then:
//   Project before start (core play `reject-starting-an-issue-without-a-software-project`):
//   p1  an issue with no software project, whose parent task has none, is refused on O and on M when set to in_progress (the refusal names the
//       software project) and keeps its status everywhere
//   p2  a plain project linked to the issue does not satisfy the rule (refused on O and on M)
//   p3  a software project linked on O; once the link reached M, starting the issue on M is accepted and the status reaches O and the cloud
//   Property removal (the pull path's removal of a property a newer cloud row dropped; core `NodeUpdate.unset_properties`):
//   r1  a property removed on O is removed on M, which held it, was synced and had not edited the node; nothing is journaled, nothing restored
//   Who wins when M edited the node while cut off and O removed the property meanwhile is decided by the VERSIONS first and by time only on a tie
//   (`classify_cloud_upsert` in the daemon): M's local version after its offline edit is 2 (it was synced at 1).
//   r2a the cloud row is at version 2 too (a tie) and is the later write: the cloud row applies, the removal reaches M, M's edit is saved in its journal
//   r2c the cloud row is at version 4 (M is behind): the cloud row applies whatever the wall time, although M's edit is the latest write; M's edit is saved
//   r2b version 2 against 2 again (a tie) but M's edit is the later write: M's row is kept, the sweep rebases it onto the cloud row and writes the
//       removed property back (KNOWN GAP: the removal is lost, nothing is journaled)
// RULES_MUTATE=<name> makes one guarded thing absent so the assertion that guards it must fail:
//   link-before-refusal (p1: the software project is linked before the refusal is asked for), plain-is-software (p2: the "plain" project is a
//   software project), skip-link (p3: no software project is linked), no-unset (r1, r2: O does not remove the property)
// E2E_ONLY=0,1,2,p1 runs the listed steps; E2E_STOP_AFTER=<id> stops after one. Exit code: 0 all PASS, 1 any FAIL, 3 BLOCKED.
import { Daemon, env, pg, q, results, sleep, step, table, until } from "./lib.ts";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { $ } from "bun";

const [syncRepo, bin] = [process.argv[2], process.argv[3]];
if (!syncRepo || !bin) { console.error("usage: bun rules.ts <sync-repo-dir> <nodespaced-binary>"); process.exit(2); }
const SCHEMA = process.env.E2E_TENANT ?? "tenant_wsa";
const MUT = process.env.RULES_MUTATE ?? "";
const O = { id: "00000000-0000-4000-8000-0000000000a1", email: "o@example.test" };
const M = { id: "00000000-0000-4000-8000-0000000000b1", email: "m@example.test" };
const dO = new Daemon("o", syncRepo, bin), dM = new Daemon("m", syncRepo, bin);
const post = (path: string, body: object) => fetch(`${env("SUPA_URL")}/__e2e/${path}`, { method: "POST", body: JSON.stringify(body) });
const partition = (dev: string, on: boolean) => post("partition", { dev, on });

const call = (d: Daemon, m: string, r: object = {}) => d.client.call("node", m, r);
const create = async (d: Daemon, nodeType: string, content: string, extra: object = {}) => (await call(d, "CreateNode", { nodeType, content, ...extra })).nodeId as string;
const link = (d: Daemon, from: string, name: string, to: string) => call(d, "CreateRelationship", { sourceId: from, relationshipName: name, targetId: to });
const node = async (d: Daemon, id: string) => (await call(d, "GetNode", { nodeId: id }).catch(() => null))?.nodeData ?? null;
const props = async (d: Daemon, id: string) => { const n = await node(d, id); return n ? JSON.parse(n.properties) : null; };
const held = async (d: Daemon, from: string, name: string) => Number((await call(d, "GetRelatedNodes", { nodeId: from, relationshipName: name, direction: "out" }).catch(() => ({ count: 0 }))).count ?? 0);
const children = async (d: Daemon, id: string) => ((await call(d, "GetChildren", { nodeId: id }).catch(() => ({ nodes: [] }))).nodes as any[]).map((n) => n.id);
const cloudRow = async (id: string) => (await q(`select version, content, properties from ${SCHEMA}.nodes where id = $1 and not is_deleted`, [id]))[0] as any;
const journalRecords = (d: Daemon) => {
  const dir = `${d.home}/.nodespace`; if (!existsSync(dir)) return [] as string[];
  return readdirSync(dir).filter((f) => f.startsWith("conflict-journal")).flatMap((f) => readFileSync(`${dir}/${f}`, "utf8").split("\n").filter(Boolean));
};
async function signInAndSettle(d: Daemon, who: typeof M) {
  const b = await d.signIn(who);
  if (b.final !== "callback" || b.status !== 200) throw new Error(`browser did not reach the app (${b.final} ${b.status})`);
  const s = await until(`${who.email} signed in`, async () => d.statuses.find((x, i) => i >= d.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 90000);
  if (s.state === "ERROR") throw new Error("daemon ERROR: " + s.detail);
  if (s.state === "AWAITING_FIRST_SYNC_CONFIRMATION") { d.markNow(); await d.client.call("sync", "ConfirmFirstSync"); }
  await until(`${who.email} connected`, async () => d.lastState() === "CONNECTED", 90000);
}

// ---- project before start ----
const start = (d: Daemon, id: string) => call(d, "UpdateNode", { nodeId: id, properties: JSON.stringify({ status: "in_progress" }) });
const issueStatus = async (d: Daemon, id: string) => (await props(d, id))?.issue?.status;
// the refusal as the person or agent sees it: a gRPC FAILED_PRECONDITION (9) from the play, naming the rule and the missing link
// the status on both devices and in the cloud
async function expectStillOpen(label: string, id: string) {
  await sleep(1500);   // a wrongly accepted write would have reached the cloud by now
  const st = { O: await issueStatus(dO, id), M: await issueStatus(dM, id), cloud: (await cloudRow(id))?.properties?.issue?.status };
  if (st.O !== "open" || st.M !== "open" || st.cloud !== "open") throw new Error(`${label}: refused, but the status is ${JSON.stringify(st)} (expected open on O, M and the cloud)`);
}
async function expectRefused(d: Daemon, id: string, label: string) {
  let err: any;
  try { await start(d, id); } catch (e) { err = e; }
  if (!err) throw new Error(`${label}: the issue was started although no software project is linked (status now ${await issueStatus(d, id)})`);
  const text = String(err.message);
  if (!/reject-starting-an-issue-without-a-software-project/.test(text) || !/not linked to a software project/.test(text)) throw new Error(`${label}: refused, but not by the software-project rule or without naming the missing software project: ${text.slice(0, 300)}`);
  if (err.grpc?.code !== 9) throw new Error(`${label}: refusal came with gRPC code ${err.grpc?.code}, expected 9`);
  await expectStillOpen(label, id);
  return text.replace(/^.*?rejected the write to node [0-9a-f-]+: /, "").slice(0, 110);
}
let sp = "", pp = "", parent = "", issue = "";

async function main() {
await step("0", "O and M start (scratch homes, no model) in a freshly provisioned workspace", "rig", async () => {
  for (const d of ["o", "m"]) await partition(d, false);
  await $`RESET=1 ${import.meta.dir}/provision.sh ${SCHEMA} ${O.id} "Rules scenarios"`.quiet();
  await dO.start(); await dM.start(); return `${dO.sock}, ${dM.sock}`;
});
await step("1", "O signs in (first bind, bound to the database it has) and confirms the first sync", "sync", async () => { await signInAndSettle(dO, O); });
await step("2", "O adds M; M signs in (a new empty database) and both are connected", "sync", async () => {
  await dO.client.call("sync", "AddPerson", { email: M.email, role: "member" });
  await signInAndSettle(dM, M);
  const probe = await create(dO, "text", "hello M");
  await until("M pulls O's first note", async () => node(dM, probe), 60000);
});

await step("p0", "fixtures on O reach M: a software project, a plain project, a parent task (no project) and an issue under it", "sync", async () => {
  sp = await create(dO, "software-project", "Rules software project"); pp = await create(dO, "project", "Rules plain project");
  parent = await create(dO, "task", "Parent task, no project"); issue = await create(dO, "issue", "Issue under the parent", { parentId: parent });
  await until("M holds all four and the parent link", async () => (await Promise.all([sp, pp, parent, issue].map((i) => node(dM, i)))).every(Boolean) && (await children(dM, parent)).includes(issue), 90000);
  const a = await issueStatus(dO, issue), b = await issueStatus(dM, issue);
  if (a !== "open" || b !== "open") throw new Error(`the issue is not open on both devices (O ${a}, M ${b})`);
  if (MUT === "link-before-refusal") { await link(dO, sp, "tasks", issue); await until("M holds the link", async () => (await held(dM, sp, "tasks")) === 1, 90000); }
  return `issue is open on O and M, ${(await call(dM, "GetNode", { nodeId: sp })).nodeType} and project nodes held by M`;
});
await step("p1", "an issue with no software project, whose parent task has none, is refused on O and on M when set to in_progress", "core+sync", async () => {
  await expectRefused(dO, issue, "O"); const m = await expectRefused(dM, issue, "M");
  return `both refused with gRPC 9, status open on O, M and the cloud: "${m}"`;
});
await step("p2", "a plain project linked to the issue does not satisfy the rule (refused on O and on M)", "core+sync", async () => {
  await link(dO, MUT === "plain-is-software" ? sp : pp, "tasks", issue);
  await until("M holds the link", async () => (await held(dM, MUT === "plain-is-software" ? sp : pp, "tasks")) === 1, 90000);
  await until("the link is in the cloud", async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'tasks' and ((in_node = $1 and out_node = $2) or (in_node = $2 and out_node = $1))`, [MUT === "plain-is-software" ? sp : pp, issue]))[0].n) === 1, 60000);
  await expectRefused(dO, issue, "O (plain project linked)"); const m = await expectRefused(dM, issue, "M (plain project linked)");
  return `plain project linked and synced; both refused: "${m}"`;
});
await step("p3", "a software project linked on O and synced to M: starting the issue on M is accepted, and the status reaches O and the cloud", "core+sync", async () => {
  if (MUT !== "skip-link" && MUT !== "link-before-refusal") await link(dO, sp, "tasks", issue);
  if (MUT !== "skip-link") await until("M holds the software project link", async () => (await held(dM, sp, "tasks")) === 1, 90000);
  if (MUT !== "skip-link") await until("the software project link is in the cloud", async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'tasks' and ((in_node = $1 and out_node = $2) or (in_node = $2 and out_node = $1))`, [sp, issue]))[0].n) === 1, 60000);
  let r: any; try { r = await start(dM, issue); } catch (e: any) { throw new Error(`starting the issue on M was refused although the software project is linked and synced: ${String(e.message).slice(0, 300)}`); }
  const st = await issueStatus(dM, issue); if (st !== "in_progress") throw new Error(`M's status is ${st}, not in_progress`);
  await until("O sees in_progress", async () => (await issueStatus(dO, issue)) === "in_progress", 60000);
  await until("the cloud holds in_progress", async () => (await cloudRow(issue))?.properties?.issue?.status === "in_progress", 60000);
  return `accepted on M (version ${r.nodeData.version}); O and the cloud show in_progress`;
});

// ---- property removal ----
// `priority` is a declared, clearable field of the task type: the smallest property a node can lose.
const withPriority = async (label: string) => {
  const id = await create(dO, "task", label, { properties: JSON.stringify({ priority: "high" }) });
  await until(`M holds ${label} with its priority`, async () => (await props(dM, id))?.task?.priority === "high", 90000);
  await until(`the cloud holds ${label} with its priority`, async () => (await cloudRow(id))?.properties?.task?.priority === "high", 60000);
  return id;
};
const remove = (id: string) => MUT === "no-unset" ? Promise.resolve() : call(dO, "UpdateNode", { nodeId: id, unsetProperties: ["priority"] });
let r1 = "";
await step("r1", "a property removed on O is removed on M (held it, synced, not edited): nothing journaled, nothing notified, nothing restored", "sync", async () => {
  r1 = await withPriority("removal, M not edited");
  const jm = journalRecords(dM).length, cm = dM.conflicts.length, jo = journalRecords(dO).length;
  const v0 = (await cloudRow(r1)).version;
  await remove(r1);
  if (MUT !== "no-unset" && (await props(dO, r1))?.task?.priority !== undefined) throw new Error("O still holds the property after removing it");
  await until("the cloud row lost the property", async () => (await cloudRow(r1)).properties?.task?.priority === undefined && (await cloudRow(r1)).version > v0, 60000)
    .catch((e) => { throw new Error(`${e.message} (the removal never reached the cloud)`); });
  await until("M lost the property", async () => (await props(dM, r1))?.task?.priority === undefined, 90000, 1000)
    .catch(async (e) => { throw new Error(`${e.message}: M still holds ${JSON.stringify(await props(dM, r1))}`); });
  await sleep(20000);   // a time-box, not an event: a restored key would come back through the sweep within this time
  const [c, pm, po] = [await cloudRow(r1), await props(dM, r1), await props(dO, r1)];
  if (c.properties?.task?.priority !== undefined || pm?.task?.priority !== undefined || po?.task?.priority !== undefined) throw new Error(`the property came back: cloud ${JSON.stringify(c.properties)}, M ${JSON.stringify(pm)}, O ${JSON.stringify(po)}`);
  if (pm?.task?.status !== "open") throw new Error(`M lost more than the one property: ${JSON.stringify(pm)}`);
  if (journalRecords(dM).length !== jm || journalRecords(dO).length !== jo) throw new Error(`a clean removal was journaled: M ${journalRecords(dM).length - jm}, O ${journalRecords(dO).length - jo} new records`);
  if (dM.conflicts.length !== cm) throw new Error(`M was notified of a conflict for a clean removal: ${JSON.stringify(dM.conflicts.slice(cm))}`);
  return `cloud v${c.version} ${JSON.stringify(c.properties)}, M ${JSON.stringify(pm)}; no journal record, no notice`;
});
// M edits while cut off and O removes the property meanwhile; `order` says whose write is later
async function offlineEdit(order: "m-edit-first" | "m-edit-last" | "cloud-ahead") {
  const id = await withPriority(`removal, M edited (${order})`);
  const jm = journalRecords(dM).length, jo = journalRecords(dO).length, cm = dM.conflicts.length;
  await partition("m", true);
  try {
    await sleep(5000);
    const edit = () => call(dM, "UpdateNode", { nodeId: id, content: `M edited this while cut off (${order})` });
    if (order === "m-edit-first") { await edit(); await sleep(1500); }
    await remove(id);
    await until("the cloud row lost the property", async () => (await cloudRow(id)).properties?.task?.priority === undefined, 60000);
    if (order === "cloud-ahead") { for (const t of ["O edit 1", "O edit 2"]) { await call(dO, "UpdateNode", { nodeId: id, content: t }); await sleep(500); } }
    if (order !== "m-edit-first") { await sleep(1500); await edit(); }
    await sleep(30000);
    const held = (await props(dM, id))?.task?.priority; if (held !== "high") throw new Error(`M lost the property while cut off (${held}); the cut did not hold`);
  } finally {   // always heal the cut, so a failure here cannot leave M cut off for the next step
    dM.markNow(); await partition("m", false);
  }
  const converged = await until("M converges (property gone on M)", async () => (await props(dM, id))?.task?.priority === undefined, order === "m-edit-last" ? 60000 : 150000, 1000).then(() => true, () => false);
  await sleep(20000);
  const [c, nm, no] = [await cloudRow(id), await node(dM, id), await node(dO, id)];
  const journal = journalRecords(dM).slice(jm), journalO = journalRecords(dO).slice(jo), notes = dM.conflicts.slice(cm);
  const detail = `converged=${converged}; cloud v${c.version} "${c.content}" ${JSON.stringify(c.properties)}; M "${nm.content}" ${nm.properties}; O "${no.content}" ${no.properties}; M journal ${journal.length} new (${journal.map((j) => j.slice(0, 260)).join(" | ")}), notices ${JSON.stringify(notes)}`;
  console.log("  observed:", detail);
  return { converged, id, c, nm, no, journal, journalO, notes, detail, want: `M edited this while cut off (${order})` };
}
const MEDIT = (o: string) => `M edited this while cut off (${o})`;
// the removal won on M and M's own edit is saved, not lost: journal record + notice + the saved-copies list, with the removed value in the saved row
async function assertRemovalWonEditSaved(r: Awaited<ReturnType<typeof offlineEdit>>, order: string, winningContent: string) {
  if (!r.converged) throw new Error(`M never lost the property: ${r.detail}`);
  for (const [who, n] of [["cloud", r.c], ["M", r.nm], ["O", r.no]] as const) {
    const p = typeof n.properties === "string" ? JSON.parse(n.properties) : n.properties;
    if (p?.task?.priority !== undefined || p?.task?.status !== "open") throw new Error(`${who} properties are not just the removal: ${JSON.stringify(p)}`);
    if (n.content !== winningContent) throw new Error(`${who} content is "${n.content}", expected "${winningContent}"`);
  }
  const rec = r.journal.find((j) => j.includes(r.id) && j.includes('"cause":"occ"'));
  if (!rec) throw new Error(`M journaled nothing for the node: ${r.detail}`);
  const parsed = JSON.parse(rec);
  if (parsed.losing_content !== MEDIT(order) || parsed.losing_properties?.task?.priority !== "high") throw new Error(`the journal record does not hold M's edit and the removed value: ${rec.slice(0, 300)}`);
  if (!r.notes.some((n) => n.nodeId === r.id && n.cause === "OCC")) throw new Error(`no WatchConflicts notice for the node: ${JSON.stringify(r.notes)}`);
  const copies = ((await dM.client.call("sync", "ListSavedCopies", {})).copies ?? []) as any[];
  if (!copies.some((c) => c.nodeId === r.id && c.text.includes(MEDIT(order)))) throw new Error(`M's saved copies do not list its edit: ${JSON.stringify(copies).slice(0, 300)}`);
  return `removal applied on cloud, M and O; M's edit "${MEDIT(order)}" (with priority=high) is in M's journal (cause occ), as a notice and in ListSavedCopies; ${r.nm.content === winningContent ? "content is the cloud's" : ""}`;
}
await step("r2a", "version tie, cloud row later: M edited while cut off (version 2), O removed the property later (cloud version 2): the cloud row applies, the removal reaches M, M's edit is saved in its journal with the removed value and M is notified", "sync", async () => {
  const r = await offlineEdit("m-edit-first"); return assertRemovalWonEditSaved(r, "m-edit-first", "removal, M edited (m-edit-first)");
});
await step("r2c", "cloud row ahead: O removed the property and edited twice more (cloud version 4), then M, still at version 1, edited while cut off (version 2, the latest write in time): the cloud row applies whatever the wall time and M's edit is saved", "sync", async () => {
  const r = await offlineEdit("cloud-ahead"); return assertRemovalWonEditSaved(r, "cloud-ahead", "O edit 2");
});
await step("r2b", "KNOWN GAP (current behaviour, to be decided): version tie (2 against 2) but M's edit is the later write: M's row is kept and rebased onto the cloud row, which writes the removed property back to the cloud and O", "sync", async () => {
  const r = await offlineEdit("m-edit-last");
  const p = (n: any) => (typeof n.properties === "string" ? JSON.parse(n.properties) : n.properties)?.task?.priority;
  if (r.converged) throw new Error(`the removal now reaches M although M edited later; flip this step: ${r.detail}`);
  if (r.c.content !== MEDIT("m-edit-last") || p(r.c) !== "high" || p(r.no) !== "high") throw new Error(`not the pinned behaviour: ${r.detail}`);
  if (r.journal.length || r.journalO.length) throw new Error(`unexpected journal records (M ${r.journal.length}, O ${r.journalO.length}): ${r.detail}`);
  return `KNOWN GAP: M's later edit won the version tie: cloud v${r.c.version} and O hold M's content and priority=high again (the removal is lost, nothing journaled on M or O)`;
});
}

await main().catch((e) => { console.error("ERROR", e); results.push({ id: "-", step: "script", status: "FAIL", detail: String(e), owner: "rig" }); });
await partition("m", false).catch(() => {});   // never leave a device cut off
for (const d of [dO, dM]) await d.stop().catch(() => {});
console.log("\n" + table());
await pg.close?.();
const fails = results.filter((r) => r.status === "FAIL").length, blocked = results.filter((r) => r.status === "BLOCKED").length;
process.exit(fails ? 1 : blocked ? 3 : 0);
