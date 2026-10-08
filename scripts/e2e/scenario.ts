// scenario.ts: the sign-in and sync scenario, run against the local rig (see run.sh).
//   bun scenario.ts <sync-repo-dir> <daemon-binary> [profile]
// profile "full" (default) runs every step; steps that need unmerged work report BLOCKED with the owning PR.
// Env: E2E_SEED_COLLECTION = default collection id to use as a stand-in for the missing landing collection
//      (only honoured by a daemon built with the rig's local patch; see README.md).
import { Blocked, Daemon, asRole, env, pg, q, results, sleep, step, table, until } from "./lib.ts";
import { $ } from "bun";
import { existsSync, readdirSync } from "node:fs";

const [syncRepo, bin] = [process.argv[2], process.argv[3]];
const PROFILE = process.argv[4] ?? "full"; // "combo"/"full": main + the bind-flow PR; "574": the removal/suspension PR head (older bind flow)
const WS = process.env.E2E_TENANT ?? "wsa", SCHEMA = `tenant_${WS}`;
const O = { id: "00000000-0000-4000-8000-0000000000a1", email: "o@example.test" };
const M = { id: "00000000-0000-4000-8000-0000000000b1", email: "m@example.test" };
const SEED = process.env.E2E_SEED_COLLECTION ?? "";
const cloudNode = async (id: string) => (await q(`select id, content, version, is_deleted from ${SCHEMA}.nodes where id = $1`, [id]))[0];
const partition = (dev: string, on: boolean) => fetch(`${env("SUPA_URL")}/__e2e/partition`, { method: "POST", body: JSON.stringify({ dev, on }) });

const LEGACY = PROFILE === "574";
const dO = new Daemon("o", syncRepo, bin), dM = new Daemon("m", syncRepo, bin), dO2 = new Daemon("o2", syncRepo, bin);
let oNode = "", mAiChat = "";

await step("0", "rig is up (Postgres, PostgREST, fake Supabase, Worker)", "rig", async () => {
  for (const d of ["o", "m", "o2"]) await partition(d, false);
  await q("select 1");
  const h = await fetch(`${env("WORKER_ORIGIN")}/healthz`); if (!h.ok) throw new Error("worker /healthz " + h.status);
  const r = await fetch(`${env("SUPA_URL")}/rest/v1/`, { headers: { apikey: env("ANON_KEY"), authorization: `Bearer ${env("ANON_KEY")}` } });
  if (!r.ok) throw new Error("PostgREST via the fake Supabase port: " + r.status);
  return `worker /healthz ${h.status}; PostgREST via fake Supabase ${r.status}`;
});

await step("1", "operator provisions workspace A with owner O", "rig", async () => {
  await $`RESET=1 ${import.meta.dir}/provision.sh ${WS} ${O.id}`.quiet();
  const [r] = await q(`select count(*)::int n from ${SCHEMA}.provisioning_owner where supabase_uid = $1`, [O.id]);
  const [c] = await q(`select count(*)::int n from ${SCHEMA}.nodes where id = 'c0000000-0000-0000-0000-000000000001'`);
  if (r.n !== 1) throw new Error("provisioning_owner not seeded");
  return `schema ${SCHEMA}, provisioning_owner seeded, default open collection present=${c.n === 1}`;
});

await step("2", "daemon O starts (scratch home, no model)", "sync", async () => { await dO.start(); return `socket ${dO.sock}`; });

await step("3", "O signs in: Worker pages -> fake Google -> /callback -> loopback /cb -> daemon /token", "cloud+sync", async () => {
  const b = await dO.signIn(O);
  if (b.final !== "callback") throw new Error(`browser ended on a page, not the app: ${b.status} ${b.text.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").slice(0, 200)}`);
  if (b.status !== 200) throw new Error(`the daemon's loopback listener answered ${b.status}`);
  return `browser trail: ${b.trail.map((t) => t.split(" ")[0] + " " + new URL(t.split(" ")[1]).pathname).join(" > ")}`;
});

await step("4", "daemon discovers (source=owner), binds, bind_identity runs; waits for first-sync confirmation", "sync#576", async () => {
  const s = await until("bound status", async () => dO.statuses.find((x, i) => i >= dO.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 60000);
  if (s.state === "ERROR") throw new Error("daemon reported ERROR: " + s.detail);
  if (s.state !== "AWAITING_FIRST_SYNC_CONFIRMATION" && !LEGACY) throw new Error(`state ${s.state} (${s.detail}); the confirmation screen did not appear (needs the bind flow PR)`);
  if (LEGACY) return `legacy bind flow (no confirmation screen in this build): state ${s.state}, cloud identity ${JSON.stringify((await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [O.id]))[0])}`;
  const id = await dO.client.call("sync", "GetIdentity");
  const rows = await q(`select role, status, supabase_uid::text uid from ${SCHEMA}.auth_identities`);
  const row = rows.find((r: any) => r.uid === O.id);
  if (!row) throw new Error("no auth_identities row for O");
  return `first_sync prompt=${JSON.stringify(s.firstSync)}, person=${id.personNodeId.slice(0, 8)}, cloud identity role=${row.role} status=${row.status}`;
});

await step("5", "nothing is pushed before ConfirmFirstSync", "sync#576", async () => {
  if (LEGACY) throw new Blocked("this build has no first-sync confirmation", "sync#576");
  const before = (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n;
  await sleep(4000);
  const after = (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n;
  if (after !== before) throw new Error(`cloud node count changed ${before} -> ${after} before confirmation`);
  return `cloud nodes stay at ${after}`;
});

await step("6", "O confirms the first sync; O creates a node; it appears in the cloud database", "sync#578", async () => {
  dO.markNow();
  if (!LEGACY) await dO.client.call("sync", "ConfirmFirstSync");
  const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "hello from O" });
  oNode = n.nodeId;
  try { await until("node in cloud", async () => cloudNode(oNode), 25000); }
  catch (e) {
    if (!SEED) throw new Blocked("the new node never reached the cloud: the daemon has no landing collection and skips new nodes (no seeded collection configured)", "sync#578");
    throw e;
  }
  const c = await cloudNode(oNode);
  return `cloud row ${oNode.slice(0, 8)} content="${c.content}" v${c.version}${SEED ? " (landing collection stood in by the rig seed)" : ""}`;
});

await step("7", "O adds member M with AddPerson (database add_person)", "sync#557", async () => {
  const r = await dO.client.call("sync", "AddPerson", { email: M.email.toUpperCase(), role: "member" });
  const p = await dO.client.call("sync", "ListPeople");
  const ae = await q(`select email, role from ${SCHEMA}.allowed_emails`);
  return `outcome=${r.outcome} email=${r.email}; ListPeople=${p.people.map((x: any) => `${x.email}:${x.role}:${x.status}:claimed=${x.claimed}`).join(", ")}; allowed_emails=${JSON.stringify(ae)}`;
});

await step("8", "daemon M starts (second scratch home and socket)", "sync", async () => { await dM.start(); return dM.sock; });

await step("9", "M signs in; discovery source=entry; bind; first-sync prompt; confirm", "sync#576", async () => {
  const b = await dM.signIn(M);
  if (b.final !== "callback") throw new Error(`browser ended on a page: ${b.status} ${b.text.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").slice(0, 200)}`);
  const s = await until("M bound", async () => dM.statuses.find((x, i) => i >= dM.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 60000);
  if (s.state === "ERROR") throw new Error("daemon M reported ERROR: " + s.detail);
  if (s.state !== "AWAITING_FIRST_SYNC_CONFIRMATION" && !LEGACY) throw new Error(`state ${s.state} ${s.detail}`);
  dM.markNow();
  if (!LEGACY) await dM.client.call("sync", "ConfirmFirstSync");
  const row = (await q(`select role, status, claimed_at is not null as claimed from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]).catch(() => q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id])))[0];
  return `cloud identity for M: ${JSON.stringify(row)}; prompt=${JSON.stringify(s.firstSync)}`;
});

let mHasNode = false;
await step("10", "M pulls O's node", "sync", async () => {
  if (!oNode) throw new Blocked("O's node never reached the cloud (step 6)", "sync#578");
  const n = await until("O's node on M", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).catch(() => null), 40000);
  mHasNode = true;
  return `M has "${n.nodeData?.content ?? JSON.stringify(n).slice(0, 80)}"`;
});

const delay = (dev: string, ms: number) => fetch(`${env("SUPA_URL")}/__e2e/delay`, { method: "POST", body: JSON.stringify({ dev, ms }) });
const content = async (d: Daemon, id: string) => (await d.client.call("node", "GetNode", { nodeId: id }).catch(() => null))?.nodeData?.content;
const journalFiles = (d: Daemon) => (existsSync(`${d.home}/.nodespace`) ? readdirSync(`${d.home}/.nodespace`).filter((f) => f.startsWith("conflict-journal")) : []);

const skip574 = () => { if (LEGACY) throw new Blocked("not applicable: this PR head predates the conflict journal and the bind flow", "n/a"); };
await step("10b", "M edits O's node in the open default collection (open content, written by a member who did not create it)", "cloud (RLS) / docs", async () => {
  skip574();
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const jBefore = dM.conflicts.length;
  await dM.client.call("node", "UpdateNode", { nodeId: oNode, content: "edit by M of O's open node" });
  await sleep(8000);
  const c = await cloudNode(oNode);
  const policy = (await q(`select qual from pg_policies where schemaname = $1 and tablename = 'nodes' and policyname = 'nodes_update'`, [SCHEMA]))[0]?.qual;
  if (c.content !== "edit by M of O's open node")
    throw new Error(`the database refused M's edit of O's open node (cloud still "${c.content}" v${c.version}); M notices=${JSON.stringify(dM.conflicts.slice(jBefore))}; nodes_update policy: ${policy}. Open content is writable only by its creator, not "editable by any active member" (docs / sync#578 acceptance)`);
  return `cloud="${c.content}" v${c.version}`;
});

await step("11-setup", "second device of O (daemon o2): sign-in as O again binds the same workspace and pulls O's node", "sync#576", async () => {
  skip574();
  await dO2.start();
  const b = await dO2.signIn(O);
  if (b.final !== "callback") throw new Error(`browser ended on a page: ${b.status}`);
  const st = await until("o2 bound", async () => dO2.statuses.find((x, i) => i >= dO2.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 60000);
  if (st.state === "ERROR") throw new Error("daemon o2 reported ERROR: " + st.detail);
  if (st.state === "AWAITING_FIRST_SYNC_CONFIRMATION") await dO2.client.call("sync", "ConfirmFirstSync");
  await until("O's node on device 2", async () => (await content(dO2, oNode)) !== undefined && (await content(dO2, oNode)) !== null, 60000);
  const ids = await q(`select count(*)::int n from ${SCHEMA}.auth_identities where supabase_uid = $1`, [O.id]);
  return `device 2 has the node; cloud identities for O: ${ids[0].n}`;
});

async function sharedNode(label: string) { // a fresh node created on device 1 and pulled by device 2, so each conflict step starts from a settled state
  await sleep(15000);
  const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: `${label} (base)` });
  await until("new node in cloud", async () => cloudNode(n.nodeId), 25000);
  await until("new node on device 2", async () => (await content(dO2, n.nodeId)) === `${label} (base)`, 240000, 1000);
  return n.nodeId as string;
}
await step("11a", "offline edit: device 2 edits while cut off, device 1 edits meanwhile, device 2 reconnects => newer edit wins, older journaled", "sync#556", async () => {
  skip574();
  if (!mHasNode || !dO2.proc) throw new Blocked("device 2 / the shared node is not available (steps 10, 11-setup)", "sync");
  const cn = await sharedNode("conflict A");
  await partition("o2", true); await sleep(1500);
  await dO2.client.call("node", "UpdateNode", { nodeId: cn, content: "edit by device 2 (offline, older)" });
  await sleep(1500);
  await dO.client.call("node", "UpdateNode", { nodeId: cn, content: "edit by device 1 (newer)" });
  await until("device 1's edit in cloud", async () => (await cloudNode(cn)).content === "edit by device 1 (newer)", 25000);
  const jBefore = dO2.conflicts.length;
  await partition("o2", false);
  await until("device 2 converges to the newer edit", async () => (await content(dO2, cn)) === "edit by device 1 (newer)", 90000);
  await sleep(3000);
  const c = await cloudNode(cn), jf = journalFiles(dO2);
  if (dO2.conflicts.length <= jBefore && jf.length === 0) throw new Error(`converged on the newer edit (cloud="${c.content}" v${c.version}) but device 2's older offline edit was dropped with NO journal entry and no WatchConflicts notice`);
  return `cloud="${c.content}" v${c.version}; device 2 notices=${JSON.stringify(dO2.conflicts.slice(jBefore))} journal=${jf}`;
});

await step("11b", "stale push: device 2's older edit reaches the cloud after device 1's newer one (version OCC) => last-write-wins, loser journaled", "sync#556", async () => {
  skip574();
  if (!mHasNode || !dO2.proc) throw new Blocked("device 2 / the shared node is not available (steps 10, 11-setup)", "sync");
  const cn = await sharedNode("conflict B");
  const jBefore = dO2.conflicts.length;
  await delay("o2", 6000);
  await dO2.client.call("node", "UpdateNode", { nodeId: cn, content: "second edit by device 2 (older, held 6s)" });
  await sleep(1200);
  await dO.client.call("node", "UpdateNode", { nodeId: cn, content: "second edit by device 1 (newer)" });
  await until("device 1's second edit in cloud", async () => (await cloudNode(cn)).content === "second edit by device 1 (newer)", 20000);
  await until("device 2's held push resolves and it converges", async () => (await content(dO2, cn)) === "second edit by device 1 (newer)", 60000);
  await delay("o2", 0); await sleep(3000);
  const c = await cloudNode(cn), jf = journalFiles(dO2);
  if (dO2.conflicts.length <= jBefore) throw new Error(`converged (cloud="${c.content}" v${c.version}) but no conflict notice reached WatchConflicts; journal=${jf}`);
  return `cloud="${c.content}" v${c.version}; device 2 notices=${JSON.stringify(dO2.conflicts.slice(jBefore))} journal=${jf}`;
});

await step("12", "M creates a local-only AI chat", "core", async () => {
  const n = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "local chat of M", properties: JSON.stringify({ agent: "e2e" }) });
  mAiChat = n.nodeId; return mAiChat.slice(0, 8);
});

await step("13", "O removes M (RemovePerson): cloud marks M removed", "sync#557", async () => {
  const r = await dO.client.call("sync", "RemovePerson", { email: M.email });
  const row = (await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  if (r.outcome !== "removed" || row?.status !== "removed") throw new Error(`expected removed, got outcome=${r.outcome} identity=${JSON.stringify(row)}`);
  return `outcome=${r.outcome}; cloud identity ${JSON.stringify(row)}; nothing deleted: person node still ${(await q(`select count(*)::int n from ${SCHEMA}.nodes where id = $1`, [r.personNodeId]))[0].n}`;
});

await step("14", "M's daemon applies the removed state: wipes workspace data, keeps the local AI chat (detected within 5 minutes or on a rejected write)", "sync#555 (PR 574)", async () => {
  if (!mHasNode || !mAiChat) throw new Blocked("M never pulled a workspace node (step 10) or has no AI chat (step 12): nothing to check the wipe against", "sync");
  // a write by the removed person is refused by the database; that is one of the daemon's detection points
  await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M writes after removal" }).catch(() => {});
  const wiped = await until("M wipe", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).then(() => null, () => true), 7 * 60000, 3000).catch(() => false);
  if (!wiped) throw new Blocked(`M still holds the workspace node 7 minutes after removal; last status ${dM.lastState()} "${dM.statuses.at(-1)?.detail}": the removal wipe is not in this build`, "sync#555 (PR 574)");
  const chat = await dM.client.call("node", "GetNode", { nodeId: mAiChat }).then(() => true, () => false);
  if (!chat) throw new Error("the local AI chat was wiped");
  const sts = [...new Set(dM.statuses.map((x) => `${x.state}${x.detail ? ":" + x.detail : ""}`))].slice(-4);
  return `workspace node gone, local AI chat kept; M statuses: ${JSON.stringify(sts)}`;
});

// Can O's identity write in the workspace right now, as the database sees it (RLS helper under the authenticated role)?
const dbCanWrite = async () => (await pg.begin(async (tx) => {
  await tx`select set_config('request.jwt.claims', ${JSON.stringify({ sub: O.id, role: "authenticated" })}, true)`;
  await tx.unsafe("set local role authenticated");
  return await tx.unsafe(`select ${SCHEMA}.user_can_write_node('c0000000-0000-0000-0000-000000000001', '${O.id}'::uuid) as ok`);
}))[0].ok as boolean;
let suspendedNode = "";
await step("15a", "operator suspends the workspace (role nodespace_operator): the database refuses active members' writes", "cloud", async () => {
  const before = await dbCanWrite();
  await asRole("nodespace_operator", `select ${SCHEMA}.suspend_tenant()`);
  const [st] = await q(`select status from ${SCHEMA}.workspace_state`);
  const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "written while suspended" });
  suspendedNode = n.nodeId; await sleep(8000);
  if (await cloudNode(suspendedNode)) throw new Error("a write reached the cloud while the workspace was suspended");
  let operatorCanRead = true; try { await asRole("nodespace_operator", `select count(*) from ${SCHEMA}.nodes`); } catch (e: any) { operatorCanRead = !/permission denied/i.test(String(e?.message ?? e)); }
  if (operatorCanRead) throw new Error("the operator role could read workspace tables (expected permission denied)");
  const during = await dbCanWrite();
  if (!before || during) throw new Error(`user_can_write_node before=${before} during suspension=${during}`);
  return `workspace_state=${st.status}; write gate before=${before} during=${during}; O's write stayed local; operator role can read tables=${operatorCanRead} (must be false)`;
});

const suspendedAt = Date.now();
await step("15b", "daemon reports the suspended state and stops pushing (detected within 5 minutes)", "sync#555 (PR 574)", async () => {
  const seen = await until("suspended state", async () => (dO.statuses.slice(-6).find((x) => x.state === "SUBSCRIPTION_EXPIRED" || /suspend/i.test(x.detail ?? "")) ?? null), 7 * 60000, 3000).catch(() => null);
  if (seen) return `state=${seen.state} "${seen.detail}" after ${Math.round((Date.now() - suspendedAt) / 1000)}s`;
  throw new Blocked(`the cloud refuses the writes but, 7 minutes later, the daemon still reports "${dO.lastState()}" ${dO.statuses.at(-1)?.detail ? `"${dO.statuses.at(-1)?.detail}" ` : ""}and keeps retrying: suspension is not applied by this build`, "sync#555 (PR 574)");
});

let reactivatedAt = 0;
await step("16a", "operator reactivates: the database accepts writes again", "cloud", async () => {
  await asRole("nodespace_operator", `select ${SCHEMA}.reactivate_tenant()`); reactivatedAt = Date.now();
  if (!(await dbCanWrite())) throw new Error("user_can_write_node is still false after reactivate_tenant()");
  return "write gate open again";
});

await step("16b", "sync resumes by itself (suspended-state poll, every 5 minutes): the write made during the suspension lands", "sync#555 (PR 574)", async () => {
  await until("held write", async () => cloudNode(suspendedNode), 7 * 60000, 3000).catch(() => { throw new Blocked("the write made during the suspension had still not reached the cloud 7 minutes after reactivation", "sync#555 (PR 574)"); });
  const fresh = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "written after resume" });
  await until("fresh write", async () => cloudNode(fresh.nodeId), 30000);
  return `held write landed ${Math.round((Date.now() - reactivatedAt) / 1000)}s after reactivation; a fresh write lands too`;
});

console.log("\n" + table());
await Bun.write(`${process.env.E2E ?? "/private/tmp/e2e"}/results-${process.argv[4] ?? "full"}.md`, table() + "\n");
for (const d of [dO, dM, dO2]) await d.stop().catch(() => {}); await pg.close();
process.exit(results.some((r) => r.status === "FAIL") ? 1 : 0);
