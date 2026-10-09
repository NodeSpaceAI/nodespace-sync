// scenario.ts: the sign-in and sync scenario, run against the local rig (see run.sh and README.md).
//   bun scenario.ts <sync-repo-dir> <nodespaced-binary>
// Exit code: 0 all steps PASS; 1 at least one FAIL; 3 no FAIL but at least one BLOCKED (a step that needs work that
// is not in the build under test: the detail names the owner). BLOCKED is never silent success.
import { Blocked, Daemon, asRole, env, pg, q, results, sleep, step, table, until } from "./lib.ts";
import { $ } from "bun";
import { existsSync, readdirSync, readFileSync } from "node:fs";

const [syncRepo, bin] = [process.argv[2], process.argv[3]];
if (!syncRepo || !bin) { console.error("usage: bun scenario.ts <sync-repo-dir> <nodespaced-binary>"); process.exit(2); }
const SCHEMA = process.env.E2E_TENANT ?? "tenant_wsa", WS_NAME = "E2E Workspace A"; // the full schema name, as /provision takes it
const O = { id: "00000000-0000-4000-8000-0000000000a1", email: "o@example.test" };
const M = { id: "00000000-0000-4000-8000-0000000000b1", email: "m@example.test" };
const DEFAULT_COLLECTION = "c0000000-0000-0000-0000-000000000001";
const cloudNode = async (id: string) => (await q(`select id, content, version, is_deleted from ${SCHEMA}.nodes where id = $1`, [id]))[0];
const post = (path: string, body: object) => fetch(`${env("SUPA_URL")}/__e2e/${path}`, { method: "POST", body: JSON.stringify(body) });
const partition = (dev: string, on: boolean) => post("partition", { dev, on });
const delay = (dev: string, ms: number) => post("delay", { dev, ms });
const content = async (d: Daemon, id: string) => (await d.client.call("node", "GetNode", { nodeId: id }).catch(() => null))?.nodeData?.content;
const journalRecords = (d: Daemon) => {
  const dir = `${d.home}/.nodespace`; if (!existsSync(dir)) return [] as string[];
  return readdirSync(dir).filter((f) => f.startsWith("conflict-journal")).flatMap((f) => readFileSync(`${dir}/${f}`, "utf8").split("\n").filter(Boolean));
};
const page = (b: { status: number; text: string }) => `${b.status} ${b.text.replace(/<style[\s\S]*?<\/style>/g, "").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").slice(0, 200)}`;
const dO = new Daemon("o", syncRepo, bin), dM = new Daemon("m", syncRepo, bin);
let oNode = "", mAiChat = "", mHasNode = false;

async function main() {
await step("0", "rig is up (Postgres, PostgREST, fake Supabase, Worker)", "rig", async () => {
  for (const d of ["o", "m"]) { await partition(d, false); await delay(d, 0); }
  await q("select 1");
  const h = await fetch(`${env("WORKER_ORIGIN")}/healthz`); if (!h.ok) throw new Error("worker /healthz " + h.status);
  const r = await fetch(`${env("SUPA_URL")}/rest/v1/`, { headers: { apikey: env("ANON_KEY"), authorization: `Bearer ${env("ANON_KEY")}` } });
  if (!r.ok) throw new Error("PostgREST via the fake Supabase port: " + r.status);
  return `worker /healthz ${h.status}; PostgREST via fake Supabase ${r.status}`;
});

await step("1", "operator provisions workspace A with owner O", "rig", async () => {
  await $`RESET=1 ${import.meta.dir}/provision.sh ${SCHEMA} ${O.id} ${WS_NAME}`.quiet();
  const [r] = await q(`select count(*)::int n from ${SCHEMA}.provisioning_owner where supabase_uid = $1`, [O.id]);
  const [c] = await q(`select count(*)::int n from ${SCHEMA}.nodes where id = $1`, [DEFAULT_COLLECTION]);
  if (r.n !== 1) throw new Error("provisioning_owner not seeded");
  return `schema ${SCHEMA}, provisioning_owner seeded, default open collection present=${c.n === 1}`;
});

await step("1b", "the cloud repo's operator tooling accepts the provisioned workspace: verify-tenant, apply-tenant-migrations --execute (idempotent), verify-tenant again", "cloud (operator scripts)", async () => {
  const cloud = env("CLOUD_REPO"), penv = { ...process.env, PGHOST: "127.0.0.1", PGPORT: env("PGPORT"), PGUSER: "postgres", PGDATABASE: "postgres", PGSSLMODE: "disable", PGPASSWORD: "x" };
  const run = async (args: string[]) => { const p = Bun.spawn(["bun", ...args], { cwd: cloud, env: penv, stdout: "pipe", stderr: "pipe" }); const [o, e] = await Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text()]); return { code: await p.exited, out: o + e }; };
  const v1 = await run(["scripts/verify-tenant.ts", "--schema", SCHEMA, "--no-project"]);
  const ap = await run(["scripts/apply-tenant-migrations.ts", "--schema", SCHEMA, "--execute"]);
  const v2 = await run(["scripts/verify-tenant.ts", "--schema", SCHEMA, "--no-project"]);
  const tail = (r: { out: string }) => r.out.trim().split("\n").slice(-2).join(" / ").slice(0, 160);
  if (v1.code !== 0 || ap.code !== 0 || v2.code !== 0) throw new Error(`verify=${v1.code} apply=${ap.code} verify-after=${v2.code}: ${tail(v1)} | ${tail(ap)} | ${tail(v2)}`);
  return `verify exit 0; apply --execute exit 0 (${tail(ap)}); verify after exit 0`;
});

await step("2", "daemon O starts (scratch home, no model)", "sync", async () => { await dO.start(); return `socket ${dO.sock}`; });

await step("3", "O signs in: Worker pages -> fake Google -> /callback -> loopback /cb -> daemon /token", "cloud+sync", async () => {
  const b = await dO.signIn(O);
  if (b.final !== "callback") throw new Error(`browser ended on a page, not the app: ${page(b)}`);
  if (b.status !== 200) throw new Error(`the daemon's loopback listener answered ${b.status}`);
  return `browser trail: ${b.trail.map((t) => t.split(" ")[0] + " " + new URL(t.split(" ")[1]).pathname).join(" > ")}`;
});

let prompt: any;
await step("4", "daemon discovers (source=owner), binds, bind_identity runs; waits for first-sync confirmation", "sync", async () => {
  const s = await until("bound status", async () => dO.statuses.find((x, i) => i >= dO.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 60000);
  if (s.state === "ERROR") throw new Error("daemon reported ERROR: " + s.detail);
  if (s.state !== "AWAITING_FIRST_SYNC_CONFIRMATION") throw new Error(`state ${s.state} (${s.detail}); no confirmation screen`);
  prompt = s.firstSync;
  const id = await dO.client.call("sync", "GetIdentity");
  const row = (await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [O.id]))[0];
  if (!row || row.role !== "owner" || row.status !== "active") throw new Error(`cloud identity for O: ${JSON.stringify(row)}`);
  if (!id.personNodeId) throw new Error("GetIdentity has no person node");
  return `first_sync prompt=${JSON.stringify(prompt)}, person=${id.personNodeId.slice(0, 8)}, cloud identity role=${row.role} status=${row.status}`;
});

await step("5", "a user node created BEFORE confirming is not pushed until ConfirmFirstSync", "sync", async () => {
  const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "hello from O" });
  oNode = n.nodeId; await sleep(6000);
  if (await cloudNode(oNode)) throw new Error("the node reached the cloud before the first sync was confirmed");
  const [c] = await q(`select count(*)::int n from ${SCHEMA}.nodes`);
  return `user node ${oNode.slice(0, 8)} stayed local for 6s; cloud holds ${c.n} nodes (the provisioned seed)`;
});

let cloudBefore = 0;
await step("6", "O confirms the first sync: the node appears in the cloud database", "sync", async () => {
  cloudBefore = (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n;
  dO.markNow();
  await dO.client.call("sync", "ConfirmFirstSync");
  await until("node in cloud", async () => cloudNode(oNode), 60000);
  const c = await cloudNode(oNode);
  return `cloud row ${oNode.slice(0, 8)} content="${c.content}" v${c.version}`;
});

await step("6a", "what the first-sync prompt counts", "sync", async () => {
  await until("sweep settled", async () => { const a = (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n; await sleep(3000); return a === (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n; }, 120000, 1000);
  const cloudAfter = (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n;
  const types = await q(`select node_type, count(*)::int n from ${SCHEMA}.nodes group by 1 order by 2 desc limit 6`);
  const local = await dO.client.call("node", "CountNodes", {}).catch(() => null);
  const n = Number(prompt?.nodeCount);
  // the database held ONE user-created node at bind time: anything above that is system content
  const seedLike = n > 10; // a fresh home should show a handful (its person node and sync's own settings schema), not core's ~300 built-ins
  return `prompt said ${n} nodes; the database held 1 user-created node (made after the prompt) and ${local ? "CountNodes=" + JSON.stringify(local) : "no CountNodes"}; cloud grew ${cloudBefore} -> ${cloudAfter}; top cloud types ${JSON.stringify(types)}; prompt still counts core's built-in content: ${seedLike}`;
});

await step("6b", "built-in items never reach the cloud: none of core's seeded schemas/skills/plays is pushed, and an edit of one stays on the device", "sync", async () => {
  const found: { id: string; type: string }[] = [];
  for (const t of ["schema", "skill", "play"]) {
    const r = await dO.client.call("node", "QueryNodesSimple", { nodeType: t, limit: 25 }).catch(() => null);
    for (const n of r?.nodes ?? []) if (String(n.properties).includes("_seed")) found.push({ id: n.id, type: t });
  }
  if (!found.length) throw new Error("the daemon holds no seeded built-in items to test against");
  const list = () => found.map((f) => `'${f.id}'`).join(","); // uuids from the daemon
  const before = await q(`select id from ${SCHEMA}.nodes where id in (${list()})`);
  if (before.length) throw new Error(`built-in items reached the cloud on first sync: ${JSON.stringify(before)}`);
  const pick = found[0];
  let edit = "edit refused locally";
  try { await dO.client.call("node", "UpdateNode", { nodeId: pick.id, content: "built-in edited by the rig" }); edit = "edited"; } catch (e: any) { edit += ` (${String(e.message).slice(0, 80)})`; }
  const ctl = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "control beside the built-in edit" });
  await until("control note in the cloud", async () => cloudNode(ctl.nodeId), 25000);
  await sleep(6000);
  const after = await q(`select id from ${SCHEMA}.nodes where id in (${list()})`);
  const seeded = await q(`select id from ${SCHEMA}.nodes where properties::text like '%\\_seed%'`);
  if (after.length || seeded.length) throw new Error(`a built-in item reached the cloud: by id=${JSON.stringify(after)} by _seed=${JSON.stringify(seeded)}`);
  return `${found.length} seeded items checked (${[...new Set(found.map((f) => f.type))].join(",")}), none in the cloud before or after; ${pick.type} ${pick.id.slice(0, 8)} ${edit}; the control note reached the cloud`;
});

await step("7", "O adds member M with AddPerson (database add_person)", "sync", async () => {
  const r = await dO.client.call("sync", "AddPerson", { email: M.email.toUpperCase(), role: "member" });
  const p = await dO.client.call("sync", "ListPeople");
  const ae = await q(`select email, role, status from ${SCHEMA}.allowed_emails`);
  if (r.outcome !== "added" || r.email !== M.email) throw new Error(`AddPerson answered ${JSON.stringify(r)}`);
  const mrow = p.people.find((x: any) => x.email === M.email);
  if (!mrow || mrow.role !== "member" || mrow.claimed) throw new Error(`ListPeople: ${JSON.stringify(p.people)}`);
  return `outcome=${r.outcome} email=${r.email}; ListPeople=${p.people.map((x: any) => `${x.email}:${x.role}:${x.status}:claimed=${x.claimed}`).join(", ")}; allowed_emails=${JSON.stringify(ae)}`;
});

await step("8", "daemon M starts (second scratch home and socket)", "sync", async () => { await dM.start(); return dM.sock; });

async function bindAs(d: Daemon, who: typeof M, label: string) {
  const b = await d.signIn(who);
  if (b.final !== "callback") throw new Error(`browser ended on a page: ${page(b)}`);
  if (b.status !== 200) throw new Error(`loopback listener answered ${b.status}`);
  const s = await until(`${label} bound`, async () => d.statuses.find((x, i) => i >= d.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 60000);
  if (s.state === "ERROR") throw new Error(`daemon ${label} reported ERROR: ${s.detail}`);
  if (s.state !== "AWAITING_FIRST_SYNC_CONFIRMATION") throw new Error(`state ${s.state} ${s.detail}`);
  d.markNow();
  await d.client.call("sync", "ConfirmFirstSync");
  const row = (await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [who.id]))[0];
  if (!row || row.status !== "active") throw new Error(`cloud identity for ${label}: ${JSON.stringify(row)}`);
  return `cloud identity ${JSON.stringify(row)}; prompt=${JSON.stringify(s.firstSync)}`;
}
await step("9", "M signs in; discovery source=entry; bind; first-sync prompt; confirm", "sync", async () => bindAs(dM, M, "M"));

await step("10", "M pulls O's node", "sync", async () => {
  const n = await until("O's node on M", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).catch(() => null), 60000);
  if (n.nodeData?.content !== "hello from O") throw new Error(`M has ${JSON.stringify(n.nodeData?.content)}`);
  mHasNode = true; return `M has "${n.nodeData.content}"`;
});

await step("10b", "M edits O's node in the open default collection (a member editing content it did not create)", "cloud", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  await dM.client.call("node", "UpdateNode", { nodeId: oNode, content: "edit by M of O's open node" });
  await until("M's edit in the cloud", async () => (await cloudNode(oNode))?.content === "edit by M of O's open node", 25000);
  await until("O sees M's edit", async () => (await content(dO, oNode)) === "edit by M of O's open node", 60000);
  return `cloud v${(await cloudNode(oNode)).version}; O sees M's edit`;
});

await step("10d", "typed nodes (a task) push from O, pull to M, and M can edit them (schema nodes no longer travel)", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const t = await dO.client.call("node", "CreateNode", { nodeType: "task", content: "typed task by O", properties: JSON.stringify({ task: { status: "open" } }) });
  await until("task in cloud", async () => cloudNode(t.nodeId), 25000);
  const on = await until("task on M", async () => dM.client.call("node", "GetNode", { nodeId: t.nodeId }).catch(() => null), 60000);
  await dM.client.call("node", "UpdateNode", { nodeId: t.nodeId, content: "typed task edited by M" });
  await until("M's edit of the task in the cloud", async () => (await cloudNode(t.nodeId))?.content === "typed task edited by M", 25000);
  const schemaRows = (await q(`select count(*)::int n from ${SCHEMA}.nodes where node_type = 'schema'`))[0].n;
  return `task ${t.nodeId.slice(0, 8)} type=${on.nodeType} pushed, pulled, edited by M; schema nodes in the cloud: ${schemaRows}`;
});

await step("10c", "M, signed in and bound with 'Sync AI chats' off, creates an AI chat with a message and a note filed under it: none of the three reaches the cloud, while an ordinary note made at the same time does", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const chat = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "private chat of M", properties: JSON.stringify({ agent: "e2e" }) });
  const msg = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-message", content: "a private message", parentId: chat.nodeId });
  const under = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "private note filed under the chat", parentId: chat.nodeId });
  const control = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "control note made beside the chat" });
  await until("control note in the cloud", async () => cloudNode(control.nodeId), 25000);
  await sleep(8000); // longer than a push round trip: a stalled push would not prove the policy
  const ids = [chat.nodeId, msg.nodeId, under.nodeId];
  const idList = ids.map((i) => `'${i}'`).join(","); // uuids from the daemon
  const rows = await q(`select id, node_type from ${SCHEMA}.nodes where id in (${idList})`);
  const edges = await q(`select in_node, out_node from ${SCHEMA}.relationships where in_node in (${idList}) or out_node in (${idList})`);
  const leaked = await q(`select id from ${SCHEMA}.nodes where content like '%private%chat%' or content like '%private message%'`);
  if (rows.length || edges.length || leaked.length) throw new Error(`a chat reached the cloud: nodes=${JSON.stringify(rows)} edges=${JSON.stringify(edges)} by content=${JSON.stringify(leaked)}`);
  return `chat ${chat.nodeId.slice(0, 8)}, its message and the note under it stayed on M's device; the control note ${control.nodeId.slice(0, 8)} reached the cloud`;
});

await step("10e", "chat family beyond the first chat: an ai-chat-pty chat with a note filed under it, an ai-chat-native chat with a message, then both chats deleted: nothing (no row, no tombstone, no edge) reaches the cloud", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const pty = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-pty", content: "pty chat of M", properties: JSON.stringify({ agent: "e2e" }) });
  const under = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "private pty note filed under the chat", parentId: pty.nodeId });
  const nat = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "second native chat of M", properties: JSON.stringify({ agent: "e2e" }) });
  const msg = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-message", content: "a private second message", parentId: nat.nodeId });
  const control = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "control note beside the chats" });
  await until("control note in the cloud", async () => cloudNode(control.nodeId), 25000);
  await sleep(6000);
  await dM.client.call("node", "DeleteNode", { nodeId: under.nodeId }); // a delete of a chat child must not be sent either
  await dM.client.call("node", "DeleteNode", { nodeId: msg.nodeId });
  await dM.client.call("node", "DeleteNode", { nodeId: pty.nodeId });
  await dM.client.call("node", "DeleteNode", { nodeId: nat.nodeId });
  const control2 = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "control note after the chat deletes" });
  await until("second control note in the cloud", async () => cloudNode(control2.nodeId), 25000);
  await sleep(6000);
  const idList = [pty.nodeId, under.nodeId, nat.nodeId, msg.nodeId].map((i) => `'${i}'`).join(","); // uuids from the daemon
  const rows = await q(`select id, node_type, is_deleted from ${SCHEMA}.nodes where id in (${idList})`);
  const edges = await q(`select in_node, out_node from ${SCHEMA}.relationships where in_node in (${idList}) or out_node in (${idList})`);
  const fam = await q(`select id, node_type from ${SCHEMA}.nodes where lower(node_type) like 'ai-chat%'`);
  if (rows.length || edges.length || fam.length) throw new Error(`chat data reached the cloud: nodes/tombstones=${JSON.stringify(rows)} edges=${JSON.stringify(edges)} chat-family rows=${JSON.stringify(fam)}`);
  return `pty chat ${pty.nodeId.slice(0, 8)} + note, native chat ${nat.nodeId.slice(0, 8)} + message, and all four deletes never reached the cloud (no rows, tombstones or edges; no ai-chat* row anywhere); both control notes did`;
});

const shared = async (label: string) => { // a fresh open node made by O and pulled by M, so each conflict starts settled
  await sleep(5000);
  const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: `${label} (base)` });
  await until("node in cloud", async () => cloudNode(n.nodeId), 25000);
  await until("node on M", async () => (await content(dM, n.nodeId)) === `${label} (base)`, 120000, 1000);
  return n.nodeId as string;
};
async function conflict(loser: Daemon, loserDev: string, winner: Daemon, how: "offline" | "held") {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const id = await shared(`conflict ${how}`);
  const lb = loser.conflicts.length, jb = journalRecords(loser).length;
  const lose = `${loserDev}'s older edit (${how})`, win = `${winner.name}'s newer edit (${how})`;
  if (how === "offline") await partition(loserDev, true); else await delay(loserDev, 6000);
  await sleep(1500);
  await loser.client.call("node", "UpdateNode", { nodeId: id, content: lose });
  await sleep(1500);
  await winner.client.call("node", "UpdateNode", { nodeId: id, content: win });
  await until("winner's edit in cloud", async () => (await cloudNode(id)).content === win, 25000);
  if (how === "offline") await partition(loserDev, false);
  await until("loser converges to the newer edit", async () => (await content(loser, id)) === win, 120000, 1000);
  if (how === "held") await delay(loserDev, 0);
  await sleep(3000);
  const c = await cloudNode(id), notes = loser.conflicts.slice(lb), jr = journalRecords(loser).slice(jb);
  if (c.content !== win) throw new Error(`cloud ended with "${c.content}", not the newer edit`);
  if (!notes.length) throw new Error(`converged on the newer edit but no WatchConflicts notice reached the loser (journal records: ${jr.length})`);
  if (!jr.some((r) => r.includes(lose))) throw new Error(`the loser's older text is not in its journal (${jr.length} new records)`);
  return `cloud="${c.content}" v${c.version}; ${loserDev} notice=${JSON.stringify(notes)}; the older text "${lose}" is in ${loserDev}'s journal`;
}
await step("11a", "two people, offline: M edits while cut off, O edits meanwhile, M reconnects => newer edit wins, M's older edit journaled + notice", "sync", () => conflict(dM, "m", dO, "offline"));
await step("11b", "two people, stale push: O's older write is held, M's newer edit lands first (version OCC) => M wins, O's older edit journaled + notice", "sync", () => conflict(dO, "o", dM, "held"));

let mNote = "", cloudCountBeforeRemoval = 0, tombstonesBefore = 0;
await step("13", "M edits, then O removes M (RemovePerson): cloud marks M removed, nothing deleted", "sync", async () => {
  const n = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "note by M before removal" });
  mNote = n.nodeId; await until("M's note in cloud", async () => cloudNode(mNote), 25000);
  cloudCountBeforeRemoval = (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n;
  tombstonesBefore = (await q(`select count(*)::int n from ${SCHEMA}.nodes where is_deleted`))[0].n;
  const r = await dO.client.call("sync", "RemovePerson", { email: M.email });
  const row = (await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  if (r.outcome !== "removed" || row?.status !== "removed") throw new Error(`expected removed, got outcome=${r.outcome} identity=${JSON.stringify(row)}`);
  return `outcome=${r.outcome}; cloud identity ${JSON.stringify(row)}; M's note stays in the cloud`;
});

// ADR: a chat that never synced is the person's own and survives the wipe. M's push is refused now, so a chat made
// right after the removal can never have reached the cloud.
await step("13b", "M creates an AI chat right after the removal (it can never sync)", "core", async () => {
  const n = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "local chat of M", properties: JSON.stringify({ agent: "e2e" }) });
  mAiChat = n.nodeId; await sleep(3000);
  if (await cloudNode(mAiChat)) throw new Error("the chat reached the cloud although M was removed");
  return `${mAiChat.slice(0, 8)} is local and unsynced`;
});

await step("14", "M's daemon applies the removed state: wipes workspace data, keeps the local AI chat (detected within 5 minutes or on a rejected write)", "sync", async () => {
  await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M writes after removal" }).catch(() => {});
  const wiped = await until("M wipe", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).then(() => null, (e: any) => (e.grpc?.code === 5 ? true : null)), 7 * 60000, 3000).catch(() => false);
  if (!wiped) throw new Blocked(`M still holds the workspace node 7 minutes after removal; last status ${dM.lastState()} "${dM.statuses.at(-1)?.detail}"`, "sync (removal wipe)");
  const chat = await dM.client.call("node", "GetNode", { nodeId: mAiChat }).then(() => true, () => false);
  if (!chat) throw new Error("the local AI chat was wiped");
  const sts = [...new Set(dM.statuses.map((x) => `${x.state}${x.detail ? ":" + x.detail : ""}`))].slice(-3);
  return `workspace node gone, local AI chat kept; M statuses: ${JSON.stringify(sts)}`;
});

await step("14b", "M is re-added (AddPerson) and signs in again: readmitted, clean rebind, no data resurrection", "sync", async () => {
  const wipedNote = await dM.client.call("node", "GetNode", { nodeId: mNote }).then(() => false, () => true);
  const a = await dO.client.call("sync", "AddPerson", { email: M.email, role: "member" });
  const row0 = (await q(`select status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  // "Sign out and unbind" lifts the sticky removed state (daemon contract), then M signs in again.
  await dM.client.call("sync", "SignOut");
  await dM.client.call("sync", "BindTenant", { tenantSchema: "" }).catch(() => {});
  const bound = await bindAs(dM, M, "M (readmitted)");
  const row = (await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  const idents = (await q(`select count(*)::int n from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0].n;
  await until("M catches up", async () => (await content(dM, oNode)) !== undefined && (await content(dM, oNode)) !== null, 120000, 2000);
  await sleep(8000);
  const [cnt] = await q(`select count(*)::int n from ${SCHEMA}.nodes`), [tomb] = await q(`select count(*)::int n from ${SCHEMA}.nodes where is_deleted`);
  const chatLocal = await dM.client.call("node", "GetNode", { nodeId: mAiChat }).then(() => true, () => false);
  const chatCloud = await cloudNode(mAiChat);
  if (row?.status !== "active" || idents !== 1) throw new Error(`cloud identity after readmission: ${JSON.stringify(row)} (rows for M: ${idents})`);
  if (tomb.n !== tombstonesBefore) throw new Error(`tombstones in the cloud changed ${tombstonesBefore} -> ${tomb.n}`);
  if (cnt.n < cloudCountBeforeRemoval) throw new Error(`cloud lost nodes: ${cloudCountBeforeRemoval} -> ${cnt.n}`);
  if (!chatLocal) throw new Error("the unsynced AI chat is gone after readmission");
  return `AddPerson=${a.outcome}; identity ${row0?.status} -> ${row.status} (1 row); ${bound}; M's local copy of its own earlier note was wiped=${wipedNote}; cloud nodes ${cloudCountBeforeRemoval} -> ${cnt.n}, tombstones ${tomb.n} (unchanged), local AI chat kept (reached the cloud after readmission: ${!!chatCloud})`;
});

// Can O's identity write in the workspace right now, as the database sees it (RLS helper under the authenticated role)?
const dbCanWrite = async () => (await pg.begin(async (tx) => {
  await tx`select set_config('request.jwt.claims', ${JSON.stringify({ sub: O.id, role: "authenticated" })}, true)`;
  await tx.unsafe("set local role authenticated");
  return await tx.unsafe(`select ${SCHEMA}.user_can_write_node('${DEFAULT_COLLECTION}', '${O.id}'::uuid) as ok`);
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
  return `workspace_state=${st.status}; write gate before=${before} during=${during}; O's write stayed local; operator role cannot read tables`;
});

const suspendedAt = Date.now(); dO.markNow();
await step("15b", "daemon reports the suspended state and stops pushing (detected within 5 minutes)", "sync", async () => {
  const seen = await until("suspended state", async () => (dO.statuses.slice(dO.mark).find((x) => x.state === "SUBSCRIPTION_EXPIRED" || /suspend/i.test(x.detail ?? "")) ?? null), 7 * 60000, 3000).catch(() => null);
  if (seen) return `state=${seen.state} "${seen.detail}" after ${Math.round((Date.now() - suspendedAt) / 1000)}s`;
  throw new Blocked(`the cloud refuses the writes but, 7 minutes later, the daemon still reports "${dO.lastState()}"`, "sync (suspension)");
});

let reactivatedAt = 0;
await step("16a", "operator reactivates: the database accepts writes again", "cloud", async () => {
  await asRole("nodespace_operator", `select ${SCHEMA}.reactivate_tenant()`); reactivatedAt = Date.now();
  if (!(await dbCanWrite())) throw new Error("user_can_write_node is still false after reactivate_tenant()");
  return "write gate open again";
});

await step("16b", "sync resumes by itself (suspended-state poll, every 5 minutes): the write made during the suspension lands", "sync", async () => {
  await until("held write", async () => cloudNode(suspendedNode), 7 * 60000, 3000).catch(() => { throw new Blocked("the write made during the suspension had still not reached the cloud 7 minutes after reactivation", "sync (suspension)"); });
  const fresh = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "written after resume" });
  await until("fresh write", async () => cloudNode(fresh.nodeId), 30000);
  return `held write landed ${Math.round((Date.now() - reactivatedAt) / 1000)}s after reactivation; a fresh write lands too`;
});
await step("17", "after the whole run the cloud holds no chat-family row and no built-in (seeded) row", "cloud", async () => {
  const fam = await q(`select id, node_type from ${SCHEMA}.nodes where lower(node_type) like 'ai-chat%'`);
  const seeded = await q(`select id, node_type from ${SCHEMA}.nodes where properties::text like '%\\_seed%'`);
  if (fam.length || seeded.length) throw new Error(`chat-family=${JSON.stringify(fam)} seeded=${JSON.stringify(seeded)}`);
  const [n] = await q(`select count(*)::int n from ${SCHEMA}.nodes`);
  return `0 chat-family rows, 0 seeded rows among ${n.n} cloud nodes`;
});
}

try { await main(); } finally {
  console.log("\n" + table());
  await Bun.write(`${process.env.E2E ?? "/private/tmp/e2e"}/results.md`, table() + "\n");
  for (const d of [dO, dM]) await d.stop().catch(() => {});
  await pg.close();
}
process.exit(results.some((r) => r.status === "FAIL") ? 1 : results.some((r) => r.status === "BLOCKED") ? 3 : 0);
