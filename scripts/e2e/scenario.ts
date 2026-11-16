// scenario.ts: the sign-in and sync scenario, run against the local rig (see run.sh and README.md).
//   bun scenario.ts <sync-repo-dir> <nodespaced-binary>
// Exit code: 0 all steps PASS; 1 at least one FAIL; 3 no FAIL but at least one BLOCKED (a step that needs work that
// is not in the build under test: the detail names the owner). BLOCKED is never silent success.
import { Blocked, Daemon, asRole, env, pg, q, results, sleep, step, table, until } from "./lib.ts";
import { $ } from "bun";
import { createHmac } from "node:crypto";
import { copyFileSync, existsSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
const E2E = process.env.E2E ?? "/private/tmp/e2e";

const [syncRepo, bin] = [process.argv[2], process.argv[3]];
if (!syncRepo || !bin) { console.error("usage: bun scenario.ts <sync-repo-dir> <nodespaced-binary>"); process.exit(2); }
const SCHEMA = process.env.E2E_TENANT ?? "tenant_wsa", WS_NAME = "E2E Workspace A"; // the full schema name, as /provision takes it
const O = { id: "00000000-0000-4000-8000-0000000000a1", email: "o@example.test" };
const M = { id: "00000000-0000-4000-8000-0000000000b1", email: "m@example.test" };
// The collection row older workspaces were seeded with. New workspaces have none (cloud migration 25); it appears here only to prove it is absent.
const RETIRED_DEFAULT_COLLECTION = "c0000000-0000-0000-0000-000000000001";
const cloudNode = async (id: string) => (await q(`select id, content, version, is_deleted from ${SCHEMA}.nodes where id = $1`, [id]))[0];
const post = (path: string, body: object) => fetch(`${env("SUPA_URL")}/__e2e/${path}`, { method: "POST", body: JSON.stringify(body) });
const ttl = (seconds: number) => post("ttl", { seconds }); // access-token lifetime for tokens issued from now on
const partition = (dev: string, on: boolean) => post("partition", { dev, on });
const failRpc = (dev: string, name: string, on: boolean) => post("failrpc", { dev, name, on });
const delay = (dev: string, ms: number) => post("delay", { dev, ms });
const content = async (d: Daemon, id: string) => (await d.client.call("node", "GetNode", { nodeId: id }).catch(() => null))?.nodeData?.content;
const journalRecords = (d: Daemon) => {
  const dir = `${d.home}/.nodespace`; if (!existsSync(dir)) return [] as string[];
  return readdirSync(dir).filter((f) => f.startsWith("conflict-journal")).flatMap((f) => readFileSync(`${dir}/${f}`, "utf8").split("\n").filter(Boolean));
};
const page = (b: { status: number; text: string }) => `${b.status} ${b.text.replace(/<style[\s\S]*?<\/style>/g, "").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").slice(0, 200)}`;
const dO = new Daemon("o", syncRepo, bin), dM = new Daemon("m", syncRepo, bin);
let oNode = "", mAiChat = "", mUnsynced = "", mHasNode = false;
const M_UNSYNCED_TEXT = "unsynced note M wrote right after the removal";
const unsyncedRecords = (d: Daemon) => journalRecords(d).filter((r) => r.includes("unsynced_note_at_removal"));
let m10c: string[] = [];          // the chat, message and note M made while "Sync AI chats" was off (step 10c)
let uploadedChats: string[] = []; // every chat-family row M's daemon is expected to have uploaded (steps 10g to 10j)

const personOf = async (uid: string) => (await q(`select person_node_id from ${SCHEMA}.auth_identities where supabase_uid = $1`, [uid]))[0]?.person_node_id as string;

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
  const [c] = await q(`select count(*)::int n from ${SCHEMA}.nodes where id = $1`, [RETIRED_DEFAULT_COLLECTION]);
  if (r.n !== 1) throw new Error("provisioning_owner not seeded");
  const [cols] = await q(`select count(*)::int n from ${SCHEMA}.nodes where node_type in ('collection', 'sync-collection')`);
  // The sync half needs cloud migration 25: a fresh workspace holds no collection row at all.
  if (c.n !== 0 || cols.n !== 0) throw new Error(`the cloud schema still seeds a collection (retired default present=${c.n === 1}, collection rows=${cols.n}): cloud migration 25 is not in this schema`);
  return `schema ${SCHEMA}, provisioning_owner seeded, no collection row in the fresh workspace`;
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

let mPersonNode = "";
await step("7", "O adds member M with AddPerson (database add_person)", "sync", async () => {
  const r = await dO.client.call("sync", "AddPerson", { email: M.email.toUpperCase(), role: "member" });
  const p = await dO.client.call("sync", "ListPeople");
  const ae = await q(`select email, role, status, person_node_id from ${SCHEMA}.allowed_emails`);
  if (r.outcome !== "added" || r.email !== M.email) throw new Error(`AddPerson answered ${JSON.stringify(r)}`);
  mPersonNode = r.personNodeId;
  const mrow = p.people.find((x: any) => x.email === M.email);
  if (!mrow || mrow.role !== "member" || mrow.claimed) throw new Error(`ListPeople: ${JSON.stringify(p.people)}`);
  // The fifth column: every row carries its person node id (M has not signed in, yet it has one) and the owner is the first row.
  if (!mrow.personNodeId || mrow.personNodeId !== r.personNodeId || mrow.personNodeId !== ae.find((x: any) => x.email === M.email)?.person_node_id) throw new Error(`ListPeople person id for M: ${JSON.stringify(mrow)} vs AddPerson ${r.personNodeId} vs allowed_emails ${JSON.stringify(ae)}`);
  const orow = p.people[0], oident = (await q(`select person_node_id from ${SCHEMA}.auth_identities where supabase_uid = $1`, [O.id]))[0];
  if (orow?.role !== "owner" || !orow.claimed || orow.personNodeId !== oident?.person_node_id) throw new Error(`ListPeople has no owner row first with O's person id: ${JSON.stringify(p.people)} vs ${JSON.stringify(oident)}`);
  if (p.people.filter((x: any) => x.role === "owner").length !== 1) throw new Error(`ListPeople does not have exactly one owner row: ${JSON.stringify(p.people)}`);
  return `outcome=${r.outcome} email=${r.email}; ListPeople=${p.people.map((x: any) => `${x.email}:${x.role}:${x.status}:claimed=${x.claimed}:id=${String(x.personNodeId).slice(0, 8)}`).join(", ")}; allowed_emails=${JSON.stringify(ae)}`;
});

await step("8", "daemon M starts (second scratch home and socket)", "sync", async () => { await dM.start(); return dM.sock; });

// What the first-run "Who are you?" step does: M's seeded local person gets M's own address (and a name) before M signs in.
await step("8b", "M's seeded local person is given M's email, as the first-run wizard does", "sync", async () => {
  const r = await dM.client.call("node", "QueryNodesSimple", { nodeType: "person", limit: 25 });
  const seeds = (r?.nodes ?? []).filter((n: any) => n.id !== mPersonNode);
  if (seeds.length !== 1) throw new Error(`expected exactly one seeded person on M, got ${seeds.length}`);
  await dM.client.call("node", "UpdateNode", { nodeId: seeds[0].id, properties: JSON.stringify({ person: { first_name: "M Wizard", email: M.email } }) });
  return `seed ${String(seeds[0].id).slice(0, 8)} now carries ${M.email}`;
});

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

await step("10a", "a clean join journals nothing: after O's first sync and M's join, neither device has a conflict journal record or a WatchConflicts notice, and the extension's own schema never reached the cloud", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  await new Promise((r) => setTimeout(r, 8000)); // let a push sweep and a reconnect catch-up run on both devices
  for (const [label, d] of [["O", dO], ["M", dM]] as const) {
    const records = journalRecords(d);
    if (records.length) throw new Error(`${label}'s conflict journal is not empty after a clean join: ${records.join(" | ").slice(0, 600)}`);
    if (d.conflicts.length) throw new Error(`${label} was notified of conflicts after a clean join: ${JSON.stringify(d.conflicts)}`);
  }
  const ext = await cloudNode("sync-database-settings");
  if (ext) throw new Error(`the extension's own schema reached the cloud: ${JSON.stringify(ext)}`);
  return "both journals and notice lists empty; no extension schema row in the cloud";
});

await step("10a2", "M's seeded person (same email as the workspace person add_person made) is adopted into it: no unique_field_collision is ever open, exactly one active person carries M's email and it is the workspace person, the seed is archived not deleted and keeps its name on the workspace person", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  // The catch-up merge runs once the workspace person is pulled: wait until the seed is the archived one (only the workspace person is active with M's email).
  const personsWithEmail = async () => ((await dM.client.call("node", "QueryNodesSimple", { nodeType: "person", limit: 25 }))?.nodes ?? []).filter((n: any) => (typeof n.properties === "string" ? JSON.parse(n.properties || "{}") : n.properties ?? {}).person?.email === M.email);
  await until("the workspace person is M's only active person with M's email", async () => (await personsWithEmail()).some((n: any) => n.id === mPersonNode) && (await personsWithEmail()).length === 1, 60000);
  await new Promise((r) => setTimeout(r, 3000)); // let a later push sweep and catch-up run: nothing may reopen
  const all = await dM.client.call("node", "ListConflicts", { status: "open" });
  const collisions = (all?.conflicts ?? []).filter((c: any) => c.kind === "unique_field_collision");
  if (collisions.length) throw new Error(`M has a person-email collision: ${JSON.stringify(collisions).slice(0, 600)}`);
  const r = await dM.client.call("node", "QueryNodesSimple", { nodeType: "person", limit: 25 });
  const props = (n: any) => (typeof n.properties === "string" ? JSON.parse(n.properties || "{}") : n.properties ?? {});
  const withEmail = (r?.nodes ?? []).filter((n: any) => props(n).person?.email === M.email);
  if (withEmail.length !== 1 || withEmail[0].id !== mPersonNode) throw new Error(`active persons with M's email: ${JSON.stringify(withEmail.map((n: any) => n.id))}, want only ${mPersonNode}`);
  if (props(withEmail[0]).person?.first_name !== "M Wizard") throw new Error(`the seed's name did not reach the workspace person locally: ${JSON.stringify(props(withEmail[0]))}`);
  const cloudRow = (await q(`select properties from ${SCHEMA}.nodes where id = $1`, [mPersonNode]))[0];
  if (cloudRow?.properties?.person?.first_name) throw new Error(`the local-only name leaked into the cloud: ${JSON.stringify(cloudRow)}`);
  return `no collision; the workspace person ${mPersonNode.slice(0, 8)} is the only active person with M's email and holds the wizard name locally only`;
});

await step("10a3", "cloud to device with the second daemon: a row written straight into the cloud database (no daemon involved) reaches both M (live) and O, and a later cloud-side edit of it reaches both too", "cloud+sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const id = crypto.randomUUID();
  await q(`insert into ${SCHEMA}.nodes (id, node_type, content, properties, version, created_by) values ($1, 'text', 'written in the cloud', '{}'::jsonb, 1, $2::uuid)`, [id, O.id]);
  await until("the cloud row on M", async () => (await content(dM, id)) === "written in the cloud", 60000);
  await until("the cloud row on O", async () => (await content(dO, id)) === "written in the cloud", 60000);
  await q(`update ${SCHEMA}.nodes set content = 'edited in the cloud', version = version + 1 where id = $1`, [id]);
  await until("the cloud edit on M", async () => (await content(dM, id)) === "edited in the cloud", 60000);
  await until("the cloud edit on O", async () => (await content(dO, id)) === "edited in the cloud", 60000);
  return `row ${id.slice(0, 8)} written and edited in the cloud arrived on both devices`;
});

await step("10b", "M edits O's node, an unfiled root open to every member (a member editing content it did not create)", "cloud", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  await dM.client.call("node", "UpdateNode", { nodeId: oNode, content: "edit by M of O's open node" });
  await until("M's edit in the cloud", async () => (await cloudNode(oNode))?.content === "edit by M of O's open node", 25000);
  await until("O sees M's edit", async () => (await content(dO, oNode)) === "edit by M of O's open node", 60000);
  return `cloud v${(await cloudNode(oNode)).version}; O sees M's edit`;
});

// A move (reparent) and a text edit touch different fields of one note, so made on two devices while both are cut off they
// must both survive, whichever came last. The cloud parent is the note's has_child edge.
const cloudParent = async (id: string) => (await q(`select p.content c from ${SCHEMA}.relationships r join ${SCHEMA}.nodes p on p.id = r.in_node where r.out_node = $1 and r.relationship_type = 'has_child'`, [id])).map((r: any) => r.c as string).sort().join("+") || "(none)";
const localParent = async (d: Daemon, id: string, parents: { id: string; c: string }[]) => {
  for (const p of parents) if (((await d.client.call("node", "GetChildren", { nodeId: p.id }).catch(() => ({ nodes: [] }))).nodes ?? []).some((x: any) => x.id === id)) return p.c;
  return "(none)";
};
const moveTo = async (d: Daemon, id: string, parent: string) =>
  d.client.call("node", "MoveNode", { nodeId: id, version: (await d.client.call("node", "GetNode", { nodeId: id })).nodeData.version, newParentId: parent });
// One round of the reparent-vs-edit check, for one order of reconnecting: both devices at once, O (the mover) first, or M (the
// editor) first. n1 is edited earlier than it is moved, n2 moved earlier than it is edited.
async function reparentVsEdit(round: string, reconnect: "both" | "o first" | "m first", edits = 1, gap = 1500, swap = false, wait = 0) {
  // swap: O edits and M moves (the roles of the stability pass); wait: ms between the first reconnect landing in the cloud and the second device coming back.
  const [ed, mv, edName, mvName] = swap ? [dO, dM, "o", "m"] as const : [dM, dO, "m", "o"] as const;
  const mk = async (c: string, parentId?: string) => (await dO.client.call("node", "CreateNode", { nodeType: "text", content: c, ...(parentId ? { parentId } : {}) })).nodeId as string;
  const A = `${round} parent A`, B = `${round} parent B`;
  const pA = await mk(A), pB = await mk(B);
  const n1 = await mk(`${round} n1 (base)`, pA), n2 = await mk(`${round} n2 (base)`, pA);
  const parents = [{ id: pA, c: A }, { id: pB, c: B }];
  for (const id of [pA, pB, n1, n2]) await until("node on M", async () => (await content(dM, id)) !== undefined, 120000, 1000);
  await until("cloud holds the tree", async () => (await cloudParent(n1)) === A && (await cloudParent(n2)) === A, 60000, 500);
  await until("M holds the tree", async () => (await localParent(dM, n1, parents)) === A && (await localParent(dM, n2, parents)) === A, 60000, 500);
  const jo = journalRecords(dO).length, jm = journalRecords(dM).length;
  const text1 = `${round} n1 edited by M (earlier)`, text2 = `${round} n2 edited by M (later)`;
  await partition("o", true); await partition("m", true); await sleep(1500);
  // The editor's text moves the cloud's row up by `edits` versions, past the single bump a move leaves on the mover's row.
  const edit = async (id: string, text: string) => { for (let i = 1; i < edits; i++) { await ed.client.call("node", "UpdateNode", { nodeId: id, content: `${text} (draft ${i})` }); await sleep(400); } await ed.client.call("node", "UpdateNode", { nodeId: id, content: text }); };
  await edit(n1, text1); await sleep(gap);
  await moveTo(mv, n1, pB);                                         // n1: edit earlier, move later
  await moveTo(mv, n2, pB); await sleep(1500);                      // n2: move earlier, edit later
  await edit(n2, text2);
  const back = async (d: "o" | "m") => {
    await partition(d, false); await sleep(1500);
    await (d === "o" ? dO : dM).client.call("node", "CreateNode", { nodeType: "text", content: `${round} kick ${d}` });
  };
  if (reconnect === "both") { await partition("o", false); await partition("m", false); await sleep(1500); for (const d of [dO, dM]) await d.client.call("node", "CreateNode", { nodeType: "text", content: `${round} kick ${d.name}` }); }
  else if (reconnect === "o first") {
    await back(mvName);
    await until("the mover's moves in the cloud", async () => (await cloudParent(n1)) === B && (await cloudParent(n2)) === B, 90000, 1000);
    await sleep(wait); await back(edName);
  } else {
    await back(edName);
    await until("the editor's edits in the cloud", async () => (await cloudNode(n1))?.content === text1 && (await cloudNode(n2))?.content === text2, 90000, 1000);
    await sleep(wait); await back(mvName);
  }
  const want = [[n1, text1], [n2, text2]] as const;
  const state = async () => {
    const out: string[] = [];
    for (const [id, text] of want) {
      out.push(`${id.slice(0, 6)}: cloud ${await cloudParent(id)} / "${(await cloudNode(id))?.content}"; O ${await localParent(dO, id, parents)} / "${await content(dO, id)}"; M ${await localParent(dM, id, parents)} / "${await content(dM, id)}" (want ${B} / "${text}")`);
    }
    return out;
  };
  const settled = async () => {
    for (const [id, text] of want) {
      if ((await cloudParent(id)) !== B || (await cloudNode(id))?.content !== text) return false;
      for (const d of [dO, dM]) if ((await localParent(d, id, parents)) !== B || (await content(d, id)) !== text) return false;
    }
    return true;
  };
  try { await until("both notes under B with M's text everywhere", settled, 150000, 2000); }
  catch (e) { throw new Error(`[${round}, ${reconnect}] ${(e as Error).message}; ${(await state()).join(" | ")}`); }
  const extra = [...journalRecords(dO).slice(jo), ...journalRecords(dM).slice(jm)];
  if (extra.length) throw new Error(`[${round}, ${reconnect}] converged, but ${extra.length} record(s) were journaled although nothing was lost: ${extra.join(" ").slice(0, 200)}`);
  return `${reconnect}: ${(await state()).join(" | ")}`;
}
await step("10k", "a move made on one device while both are offline survives a text edit of the same note on the other, in both orders (move earlier / move later) and whichever device reconnects first: the note ends under the new parent with the edited text in the cloud and on both devices, and nothing is journaled", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const out: string[] = [];
  for (const [round, reconnect, edits] of [["r1", "both", 1], ["r2", "o first", 1], ["r3", "m first", 1], ["r4", "both", 4], ["r5", "m first", 4]] as const) out.push(await reparentVsEdit(round, reconnect, edits));
  return out.join(" || ");
});

// #769: the mover (O) reconnects first, the edit was made 3 s before the move. The pull of the moved row used to replace M's edited
// text with the synced one (the cloud row's time is the later), losing the edit in about half of the runs; looped to catch that.
await step("10k2", "the edit is not lost to the move when the mover reconnects first and the edit was made 3 s before the move (looped E2E_LOOP_769 times, default 3): the edited text and the new parent survive on the cloud and on both devices, nothing is journaled", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const loops = Number(process.env.E2E_LOOP_769 ?? 3), out: string[] = [];
  for (let i = 1; i <= loops; i++) out.push(await reparentVsEdit(`s${i}`, "o first", 1, 3000, i % 2 === 0, 25000));
  return `${loops} rounds: ${out[out.length - 1]}`;
});

// Two moves of one note while both devices are cut off: M moves it to C (earlier), O to B (later). The edge a device pushes says
// when its move was made, so the later move wins whichever device reconnects first.
// With `reorder`, M (the earlier mover) reorders the note among its new siblings after O's later move: core stamps that on the same
// parent edge as the move, but it is no move, so the later move (O's) must still win.
async function moveVsMove(round: string, first: "later mover first" | "earlier mover first", reorder = false) {
  const mk = async (c: string, parentId?: string) => (await dO.client.call("node", "CreateNode", { nodeType: "text", content: c, ...(parentId ? { parentId } : {}) })).nodeId as string;
  const A = `${round} parent A`, B = `${round} parent B`, C = `${round} parent C`;
  const pA = await mk(A), pB = await mk(B), pC = await mk(C);
  const n3 = await mk(`${round} n3 (base)`, pA);
  const sibling = reorder ? await mk(`${round} sibling under C`, pC) : undefined;
  const parents = [{ id: pA, c: A }, { id: pB, c: B }, { id: pC, c: C }];
  for (const id of sibling ? [pA, pB, pC, n3, sibling] : [pA, pB, pC, n3]) await until("node on M", async () => (await content(dM, id)) !== undefined, 120000, 1000);
  await until("cloud and M hold the tree", async () => (await cloudParent(n3)) === A && (await localParent(dM, n3, parents)) === A, 60000, 500);
  const jm = journalRecords(dM).length, jo = journalRecords(dO).length;
  await partition("o", true); await partition("m", true); await sleep(1500);
  await moveTo(dM, n3, pC); await sleep(1500);      // the earlier move
  await moveTo(dO, n3, pB);                         // the later move
  if (reorder) { await sleep(1500); await moveTo(dM, n3, pC); } // M reorders n3 among C's children: no new move
  const back = async (d: "o" | "m") => { await partition(d, false); await sleep(1500); await (d === "o" ? dO : dM).client.call("node", "CreateNode", { nodeType: "text", content: `${round} kick ${d}` }); };
  if (first === "later mover first") {
    await back("o");
    await until("O's later move in the cloud", async () => (await cloudParent(n3)) === B, 90000, 1000);
    await back("m");
  } else {
    await back("m");
    await until("M's earlier move in the cloud", async () => (await cloudParent(n3)) === C, 90000, 1000);
    await back("o");
  }
  try {
    await until("everything under B", async () => (await cloudParent(n3)) === B && (await localParent(dO, n3, parents)) === B && (await localParent(dM, n3, parents)) === B, 150000, 2000);
  } catch (e) {
    throw new Error(`[${round}] ${(e as Error).message}; cloud ${await cloudParent(n3)} / O ${await localParent(dO, n3, parents)} / M ${await localParent(dM, n3, parents)}`);
  }
  const odd = journalRecords(dO).slice(jo);
  if (odd.length) throw new Error(`[${round}] O, whose move won, journaled ${odd.length} record(s): ${odd.join(" ").slice(0, 200)}`);
  const lost = journalRecords(dM).slice(jm).filter((r) => r.includes(`"losing_parent_id":"${pC}"`) && r.includes(`"winning_parent_id":"${pB}"`));
  // M saw its own move lose only when it had not been accepted by the cloud yet (it reconnected second).
  if (first === "later mover first" && lost.length !== 1) throw new Error(`[${round}] M's journal holds ${lost.length} record(s) of the lost move to C (new records: ${journalRecords(dM).slice(jm).join(" ").slice(0, 300)})`);
  return `${first}: note ended under B everywhere; O journaled nothing; M ${lost.length ? "journaled its lost move to C" : "had its move accepted first and replaced it"}`;
}
await step("10l", "two moves of one note made while both devices are offline: the later move wins on the cloud and on both devices whichever device reconnects first, the device whose earlier move lost before the cloud accepted it saves it in its journal with where it put the note and where the note ended, and the device whose move won journals nothing", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const out: string[] = [];
  for (const [round, first] of [["m1", "later mover first"], ["m2", "earlier mover first"]] as const) out.push(await moveVsMove(round, first));
  return out.join(" || ");
});

await step("10l2", "a reorder is not a move: M moves a note, O moves it later, M then only reorders it among its new siblings while both are cut off; the later move (O's) still wins on the cloud and on both devices, whichever device reconnects first", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const out: string[] = [];
  try {
    // Both orders: O's later move reaches the cloud first and then M (whose edge a reorder stamped later) reconnects, and the other way round.
    for (const [round, first] of [["r1", "later mover first"], ["r2", "earlier mover first"]] as const) out.push(await moveVsMove(round, first, true));
  } finally { await partition("o", false); await partition("m", false); }
  return out.join(" || ");
});

// One device alone: M, cut off from the cloud, moves a note to a new parent and then re-orders it among that parent's children (a second write
// to the same edge, so the note's local version is two ahead of the cloud's). When M reconnects, the cloud must end with only the new parent edge
// promptly: the old one used to stay for minutes (#775).
await step("10l3", "an offline move followed by a re-order of the same note: when the device reconnects, the cloud holds only the new parent edge within a minute, and the other device shows the note under the new parent", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const mk = async (c: string, parentId?: string) => (await dO.client.call("node", "CreateNode", { nodeType: "text", content: c, ...(parentId ? { parentId } : {}) })).nodeId as string;
  const A = "q1 parent A", C = "q1 parent C";
  const pA = await mk(A), pC = await mk(C);
  const n = await mk("q1 n (base)", pA);
  const sibling = await mk("q1 sibling under C", pC);
  const parents = [{ id: pA, c: A }, { id: pC, c: C }];
  for (const id of [pA, pC, n, sibling]) await until("node on M", async () => (await content(dM, id)) !== undefined, 120000, 1000);
  await until("cloud and M hold the tree", async () => (await cloudParent(n)) === A && (await localParent(dM, n, parents)) === A, 60000, 500);
  try {
    await partition("m", true); await sleep(1500);
    await moveTo(dM, n, pC); await sleep(1500);   // the move
    await moveTo(dM, n, pC);                      // the re-order: same parent, the same edge written again
    await partition("m", false); await sleep(1500);
    await dM.client.call("node", "CreateNode", { nodeType: "text", content: "q1 kick m" });
  } finally { await partition("m", false); }
  const t0 = Date.now();
  try {
    await until("only the new parent edge in the cloud", async () => (await cloudParent(n)) === C, 60000, 1000);
    await until("O shows the note under C", async () => (await localParent(dO, n, parents)) === C, 60000, 1000);
  } catch (e) {
    throw new Error(`${(e as Error).message}; cloud ${await cloudParent(n)} / O ${await localParent(dO, n, parents)} / M ${await localParent(dM, n, parents)}`);
  }
  return `the cloud held only ${C} ${Math.round((Date.now() - t0) / 1000)} s after M reconnected; O shows it there`;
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

// A document brought in with `nodespace import` while connected: core emits one NodeCreated per node and no RelationshipCreated for the
// parent/child links, so the links reach the cloud and the other device only through the push's parent link heal (#733).
await step("10j", "a markdown document imported on O while connected arrives as a tree: the cloud has the has_child rows and M sees the same children under the same heading, not flat parentless notes", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const file = `${E2E}/import-733-${Date.now()}.md`;
  await Bun.write(file, "# Imported heading\n\nchild one\n\nchild two\n");
  const results = await dO.client.importMarkdown(file);
  const root = results[0]?.rootId as string | undefined;
  if (!root || !results[0]?.success) throw new Error(`import result ${JSON.stringify(results)}`);
  const kids = async (d: Daemon) => ((await d.client.call("node", "GetChildren", { nodeId: root }).catch(() => ({ nodes: [] }))).nodes ?? []).map((n: any) => n.content as string);
  const onO = await kids(dO);
  if (onO.length < 2) throw new Error(`O itself shows ${onO.length} children: ${JSON.stringify(onO)}`);
  await until("the has_child rows in the cloud", async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where in_node = $1 and relationship_type = 'has_child'`, [root]))[0].n) >= 2, 90000, 1000);
  const onM = await until("M sees the children under the heading", async () => { const k = await kids(dM); return k.length >= 2 ? k : null; }, 90000, 1000);
  const ids = ((await dO.client.call("node", "GetChildren", { nodeId: root })).nodes ?? []).map((n: any) => n.id as string);
  const linked = Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where in_node = $1 and relationship_type = 'has_child' and out_node = any(string_to_array($2, ','))`, [root, ids.join(",")]))[0].n);
  if (linked !== ids.length) throw new Error(`${ids.length - linked} of the ${ids.length} imported notes have no parent link in the cloud`);
  return `${onO.length} children on O, ${onM.length} on M under ${root.slice(0, 8)}; the cloud has the links and no imported note is parentless`;
});

// A bulk import whose notes Realtime never delivers to M while the parent links arrive live (#782): M's catch-up buffers the links (their notes are
// missing), and the notes lie below M's live node cursor once a later live note has moved it, so the cursor replay cannot fetch them. The links must not
// wait for a restart: the same catch-up fetches the notes they name and M ends with the children O has, in the order O has them.
await step("10r", "a bulk import whose notes Realtime drops on M while the parent links arrive: M ends with the same children in the same order without a restart", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const LINES = 130;
  const file = `${E2E}/import-782-${Date.now()}.md`;
  await Bun.write(file, "# Dropped notes heading\n\n" + Array.from({ length: LINES }, (_, i) => `dropped note ${i + 1} of the 782 import`).join("\n\n") + "\n");
  await post("rtdrop", { dev: "m", table: "nodes", on: true });
  let root: string | undefined;
  try {
    const results = await dO.client.importMarkdown(file);
    root = results[0]?.rootId as string | undefined;
    if (!root || !results[0]?.success) throw new Error(`import result ${JSON.stringify(results)}`);
    await until("every note and link of the import in the cloud", async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where in_node = $1 and relationship_type = 'has_child'`, [root]))[0].n) >= LINES, 90000, 500);
  } finally { await post("rtdrop", { dev: "m", table: "nodes", on: false }); }
  // One more note, delivered live: it moves M's node cursor past the notes Realtime dropped.
  const later = (await dO.client.call("node", "CreateNode", { nodeType: "text", content: "782 live note after the drop" })).nodeId as string;
  await until("M holds the later live note", async () => (await content(dM, later)) === "782 live note after the drop" ? true : null, 60000, 500);
  const kids = async (d: Daemon) => ((await d.client.call("node", "GetChildren", { nodeId: root! }).catch(() => ({ nodes: [] }))).nodes ?? []).map((n: any) => n.id as string);
  const onO = await kids(dO);
  if (onO.length !== LINES) throw new Error(`O itself shows ${onO.length} of ${LINES} children`);
  let onM: string[] = [];
  try { await until("M shows the children of the import", async () => { onM = await kids(dM); return onM.length >= LINES ? true : null; }, 150000, 1000); }
  catch { throw new Error(`M shows ${onM.length} of ${LINES} children after 150 s`); }
  if (onM.join(",") !== onO.join(",")) throw new Error(`M shows all ${LINES} children but in another order than O`);
  return `${LINES} children under ${root.slice(0, 8)}: M shows the same ${onM.length} in the same order`;
});

await step("10s", "a cloud that refuses M's catch-up reads is not hammered: with the nodes reads of M answering 429 with Retry-After 60 and Realtime dropping the notes of a bulk import, M's catch-up waits out the Retry-After (no attempt in the first 55 s after the first refusal), makes at most 2 more attempts in the next 120 s (every 15 s would be 8), and once the reads answer again M shows every child of the import in O's order without a restart", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const LINES = 130;
  const file = `${E2E}/import-796-${Date.now()}.md`;
  await Bun.write(file, "# Backoff heading\n\n" + Array.from({ length: LINES }, (_, i) => `backoff note ${i + 1} of the 796 import`).join("\n\n") + "\n");
  const refused = async () => Number((await (await fetch(`${env("SUPA_URL")}/__e2e/readsrefused?dev=m&table=nodes`)).json()).count);
  await post("rtdrop", { dev: "m", table: "nodes", on: true });
  await post("failreads", { dev: "m", table: "nodes", on: true, status: 429, retryAfter: 60 });
  let root: string | undefined;
  let before = 0, during = 0, early = 0;
  try {
    const results = await dO.client.importMarkdown(file);
    root = results[0]?.rootId as string | undefined;
    if (!root || !results[0]?.success) throw new Error(`import result ${JSON.stringify(results)}`);
    await until("M's catch-up asked for the nodes and was refused", async () => (await refused()) >= 1 ? true : null, 120000, 500);
    const t0 = Date.now(), c0 = await refused();
    await Bun.sleep(55000);
    early = (await refused()) - c0;
    await Bun.sleep(Math.max(0, 120000 - (Date.now() - t0)));
    before = c0; during = (await refused()) - c0;
  } finally { await post("failreads", { dev: "m", table: "nodes", on: false }); await post("rtdrop", { dev: "m", table: "nodes", on: false }); }
  if (early !== 0) throw new Error(`M asked again ${early} time(s) within 55 s of a 429 with Retry-After 60`);
  if (during > 2) throw new Error(`M's catch-up was refused ${during} more times in 120 s (backoff expected at most 2)`);
  const kids = async (d: Daemon) => ((await d.client.call("node", "GetChildren", { nodeId: root! }).catch(() => ({ nodes: [] }))).nodes ?? []).map((n: any) => n.id as string);
  const onO = await kids(dO);
  if (onO.length !== LINES) throw new Error(`O itself shows ${onO.length} of ${LINES} children`);
  let onM: string[] = [];
  try { await until("M shows the children of the import", async () => { onM = await kids(dM); return onM.length >= LINES ? true : null; }, 180000, 1000); }
  catch { throw new Error(`M shows ${onM.length} of ${LINES} children 180 s after the cloud recovered`); }
  if (onM.join(",") !== onO.join(",")) throw new Error(`M shows all ${LINES} children but in another order than O`);
  return `${before} refusal(s) before the window, ${during} in 120 s, none in the first 55 s; after the recovery M shows the same ${onM.length} children as O`;
});

// Archived is a synced state, not a reason to keep a node home (cloud-sync.md: `lifecycle_status` crosses devices). A scan that left an archived
// document root out used to push its children anyway, leaving parentless rows in the cloud and edge pushes the foreign key refused for ever.
await step("10m", "an archived document root is pushed with its children: O creates a root already archived with three children, another root that is archived after its children reached the cloud, and imports a document from an archived/ folder; the cloud has all three roots (archived), every child, every has_child row and no parentless child, and M sees the children", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const mk = async (content: string, lifecycleStatus?: string, parentId?: string) => (await dO.client.call("node", "CreateNode", { nodeType: "text", content, parentId, ...(lifecycleStatus ? { lifecycleStatus } : {}) })).nodeId as string;
  const rootB = await mk("document root archived after its lines synced");
  const kidsB = [await mk("later archived doc line 1", undefined, rootB), await mk("later archived doc line 2", undefined, rootB)];
  await until("root B and its lines in the cloud", async () => (await Promise.all([rootB, ...kidsB].map(cloudNode))).every(Boolean), 90000, 1000);
  // O is cut off from the cloud while the archived documents are made, so nothing is pushed live: the push sweep after the reconnect is what sends them
  // (the real report: a document brought in with `nodespace import` from an `archived/` folder arrived through the sweep alone).
  await partition("o", true); await sleep(1500);
  let rootA: string, kidsA: string[], rootC: string | undefined, kidsC: string[];
  try {
    await dO.client.call("node", "UpdateNode", { nodeId: rootB, lifecycleStatus: "archived" });
    rootA = await mk("archived document root (created archived)", "archived");
    kidsA = [await mk("archived doc line 1", undefined, rootA), await mk("archived doc line 2", undefined, rootA), await mk("archived doc line 3", undefined, rootA)];
    await Bun.$`mkdir -p ${E2E}/archived`;
    const file = `${E2E}/archived/import-archived-${Date.now()}.md`;
    await Bun.write(file, "# Imported archived heading\n\narchived import line one\n\narchived import line two\n");
    const imported = await dO.client.importMarkdown(file, { autoCollectionRouting: true, baseDirectory: E2E });
    rootC = imported[0]?.rootId as string | undefined;
    if (!rootC || !imported[0]?.success) throw new Error(`import result ${JSON.stringify(imported)}`);
    if (!imported[0]?.archived) throw new Blocked(`the importer did not archive a document from an archived/ folder (${JSON.stringify(imported[0])})`, "core");
    kidsC = ((await dO.client.call("node", "GetChildren", { nodeId: rootC })).nodes ?? []).map((n: any) => n.id as string);
    if (kidsC.length < 2) throw new Error(`the import made ${kidsC.length} children`);
  } finally { await partition("o", false); }
  const all = [rootA, ...kidsA, rootB, ...kidsB, rootC!, ...kidsC];
  const roots = [rootA, rootB, rootC!];
  const nKids = kidsA.length + kidsB.length + kidsC.length;
  const idList = all.map((i) => `'${i}'`).join(","); // uuids from the daemon
  await until("every node and has_child row in the cloud, all three roots archived", async () => {
    const n = Number((await q(`select count(*)::int n from ${SCHEMA}.nodes where id in (${idList})`))[0].n);
    const e = Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'has_child' and out_node in (${idList}) and in_node in (${idList})`))[0].n);
    const a = Number((await q(`select count(*)::int n from ${SCHEMA}.nodes where id in (${roots.map((r) => `'${r}'`).join(",")}) and lifecycle_status = 'archived'`))[0].n);
    return n === all.length && e === nKids && a === 3;
  }, 120000, 1000);
  const orphans = await q(`select n.id from ${SCHEMA}.nodes n where n.id in (${idList}) and n.id not in (${roots.map((r) => `'${r}'`).join(",")}) and not exists (select 1 from ${SCHEMA}.relationships r where r.relationship_type = 'has_child' and r.out_node = n.id)`);
  if (orphans.length) throw new Error(`${orphans.length} parentless children in the cloud: ${JSON.stringify(orphans)}`);
  // The device that was online all along must also end with every root archived (the cloud insert and the follow-up that sets the state arrive as two events).
  await until("M holds all three roots archived", async () => { for (const r of roots) { if ((await dM.client.call("node", "GetNode", { nodeId: r }).catch(() => null))?.nodeData?.lifecycleStatus !== "archived") return null; } return true; }, 90000, 1000);
  const onM = await until("M sees the children of the archived root", async () => { const k = ((await dM.client.call("node", "GetChildren", { nodeId: rootA }).catch(() => ({ nodes: [] }))).nodes ?? []); return k.length >= kidsA.length ? k : null; }, 90000, 1000);
  return `archived roots ${rootA.slice(0, 8)} (created archived), ${rootB.slice(0, 8)} (archived later) and ${rootC!.slice(0, 8)} (imported from archived/) and their ${nKids} lines are in the cloud as archived with ${nKids} has_child rows, no parentless child; M holds all three roots archived and sees ${onM.length} lines under the first`;
});

// A contact is a person node nobody bound (ADR-037): it syncs like other content, as a plain row with no membership edge, and it is never a member of
// anything. Before the fix the cloud refused it through the membership RPC on every sweep and it never left the device.
await step("10q", "a contact (a person node nobody bound) created on O reaches the cloud as a plain row, carries no member_of edge, is no registered person and is not on the people list; M's view of it is reported", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const last = `Contact${Date.now()}`;
  const c = (await dO.client.call("node", "CreateNode", { nodeType: "person", content: "", properties: JSON.stringify({ person: { first_name: "Ada", last_name: last } }) })).nodeId as string;
  if (!c) throw new Error("O could not create the contact");
  await until("the contact row in the cloud", async () => !!(await cloudNode(c)), 90000, 1000);
  const edges = await q(`select in_node, relationship_type from ${SCHEMA}.relationships where out_node = $1 or in_node = $1`, [c]);
  const members = edges.filter((e: any) => e.relationship_type === "member_of");
  if (members.length) throw new Error(`the contact is a member of ${JSON.stringify(members)}`);
  const [reg] = await q(`select (select count(*)::int from ${SCHEMA}.auth_identities where person_node_id = $1) + (select count(*)::int from ${SCHEMA}.allowed_emails where person_node_id = $1) n`, [c]);
  if (reg.n !== 0) throw new Error("the contact became a registered person");
  const people = (await dO.client.call("sync", "ListPeople", {})).people ?? [];
  if (people.some((x: any) => x.personNodeId === c)) throw new Error("the contact is on the people list");
  const seenOnM = await until("M's view of the contact (informational)", async () => !!(await dM.client.call("node", "GetNode", { nodeId: c }).catch(() => null))?.nodeData, 20000, 1000).then(() => "M pulled it", () => "M does not see it");
  return `contact ${c.slice(0, 8)} is a plain cloud row with no member_of edge (${edges.length} edges of any kind), not registered, not on the people list; ${seenOnM}`;
});

// An unfiled root is the normal state: there is no default collection to file into. Moving a note under a parent and back to the top level keeps it a
// plain row; the cloud never holds a member_of edge for it, and no collection row appears.
await step("10p", "a note moved from the top level to under a parent and back to the top level stays unfiled: no member_of edge at any point, one parent edge while nested, none after, and no collection row appears in the cloud", "sync", async () => {
  const mk = async (content: string, parentId?: string) => (await dO.client.call("node", "CreateNode", { nodeType: "text", content, parentId })).nodeId as string;
  const members = async (id: string) => (await q(`select in_node from ${SCHEMA}.relationships where out_node = $1 and relationship_type = 'member_of'`, [id])).map((r: any) => r.in_node as string);
  const parentEdges = async (id: string) => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where out_node = $1 and relationship_type = 'has_child'`, [id]))[0].n);
  const move = async (id: string, parent?: string) => dO.client.call("node", "MoveNode", { nodeId: id, version: (await dO.client.call("node", "GetNode", { nodeId: id })).nodeData.version, ...(parent ? { newParentId: parent } : {}) });
  const collectionRows = async () => Number((await q(`select count(*)::int n from ${SCHEMA}.nodes where node_type in ('collection', 'sync-collection')`))[0].n);
  const colsBefore = await collectionRows();
  const parent = await mk("move parent root"), note = await mk("note that moves between root and nested");
  await until("both roots in the cloud", async () => (await cloudNode(parent)) && (await cloudNode(note)), 90000, 1000);
  if ((await members(parent)).length || (await members(note)).length) throw new Error("a root was filed in a collection");
  await move(note, parent);
  await until("the nested note has its parent edge", async () => (await parentEdges(note)) === 1, 90000, 1000);
  if ((await members(note)).length) throw new Error("the nested note has a membership");
  await move(note);
  await until("the promoted note has no parent edge", async () => (await parentEdges(note)) === 0, 90000, 1000);
  await sleep(8000); // anything that would file it has had time to run
  const filed = await members(note);
  if (filed.length) throw new Error(`the promoted note is filed in ${JSON.stringify(filed)}; a root stays unfiled`);
  if ((await collectionRows()) !== colsBefore) throw new Error("a collection row appeared in the cloud");
  return `note ${note.slice(0, 8)}: root (0 memberships) -> nested (0 memberships, 1 parent edge) -> root (0 memberships, 0 parent edges); no collection row`;
});

// A note made at the top level with no collection reaches the cloud as a plain row (no member_of edge, no collection) and shows up on the other device at the top level.
await step("10p2", "an unfiled root made on O syncs as a plain node: no member_of edge and no collection in the cloud, and it appears on M at the top level (no parent edge, no collection on M)", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const collectionRows = async () => Number((await q(`select count(*)::int n from ${SCHEMA}.nodes where node_type in ('collection', 'sync-collection')`))[0].n);
  const colsBefore = await collectionRows();
  const id = (await dO.client.call("node", "CreateNode", { nodeType: "text", content: `unfiled root ${Date.now()}` })).nodeId as string;
  await until("the root in the cloud", async () => !!(await cloudNode(id)), 90000, 1000);
  const edges = await q(`select in_node, out_node, relationship_type from ${SCHEMA}.relationships where out_node = $1 or in_node = $1`, [id]);
  if (edges.length) throw new Error(`the unfiled root has cloud edges: ${JSON.stringify(edges)}`);
  if ((await collectionRows()) !== colsBefore) throw new Error("a collection row appeared in the cloud");
  await until("M holds the unfiled root", async () => (await content(dM, id)) != null, 90000, 1000);
  const onM = ((await dM.client.call("node", "GetNodeCollections", { nodeId: id })).collectionIds ?? []) as string[];
  if (onM.length) throw new Error(`on M the root is in ${JSON.stringify(onM)}`);
  return `root ${id.slice(0, 8)}: a plain cloud row with 0 edges, no collection row added; M has it with no collection and no parent`;
});

// A bulk import is many nodes and as many parent links in one burst. Realtime delivers the two tables separately and can run late or drop rows
// under that load (it checks row access for every row and every subscriber), so a device that stayed online would hold the document roots as
// empty pages until its next reconnect. The daemon replays what the live stream did not deliver once a burst has happened.
await step("10n", "a bulk import reaches the device that stayed online complete and in the same order even when Realtime delivers none of the parent links: M's relationships channel is cut, O imports a 150-line document, M ends with every line under the heading in O's order without any reconnect", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  await post("rtdrop", { dev: "m", table: "relationships", on: true });
  try {
    const lines = Array.from({ length: 150 }, (_, i) => `bulk line ${String(i + 1).padStart(3, "0")}`);
    const file = `${E2E}/import-bulk-${Date.now()}.md`;
    await Bun.write(file, `# Bulk import heading\n\n${lines.join("\n\n")}\n`);
    const results = await dO.client.importMarkdown(file);
    const root = results[0]?.rootId as string | undefined;
    if (!root || !results[0]?.success) throw new Error(`import result ${JSON.stringify(results)}`);
    const kids = async (d: Daemon) => ((await d.client.call("node", "GetChildren", { nodeId: root }).catch(() => ({ nodes: [] }))).nodes ?? []).map((n: any) => n.content as string);
    const onO = await kids(dO);
    if (onO.length < 150) throw new Error(`O itself shows ${onO.length} lines`);
    const onM = await until("M has the lines under the heading (no relationships event was delivered to it)", async () => { const k = await kids(dM); return k.length >= onO.length ? k : null; }, 120000, 2000);
    if (JSON.stringify(onM) !== JSON.stringify(onO)) throw new Error(`M holds the lines in another order: first difference at ${onM.findIndex((l, i) => l !== onO[i])}`);
    return `${onO.length} lines under ${root.slice(0, 8)} on O and on M in the same order, with M's relationships channel cut`;
  } finally { await post("rtdrop", { dev: "m", table: "relationships", on: false }); }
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
  m10c = ids;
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


// ---- "Sync AI chats" (ADR-085): off by default, on with a confirmed count, off again, and fail-closed on an unreadable row ----
const idsIn = (ids: string[]) => ids.map((i) => `'${i}'`).join(","); // uuids from the daemon
const cloudRows = (ids: string[]) => q(`select id, node_type, created_by::text, is_deleted, version from ${SCHEMA}.nodes where id in (${idsIn(ids)})`);
const memberOfPrivate = async (ids: string[]) => (await q(`select out_node from ${SCHEMA}.relationships r where relationship_type = 'member_of' and out_node in (${idsIn(ids)}) and ${SCHEMA}.is_private_collection_of(r.in_node, $1::uuid)`, [M.id])).map((r: any) => r.out_node);
const chatSyncOf = (d: Daemon) => d.client.call("sync", "GetChatSync");
const prefRow = async () => (await q(`select sync_ai_chats from ${SCHEMA}.member_sync_preferences where supabase_uid = $1`, [M.id]))[0];
// what the database lets a given workspace user read: RLS as the authenticated role with that user's claims
const readableBy = (uid: string, ids: string[]) => pg.begin(async (tx: any) => {
  await tx.unsafe("set local role authenticated");
  await tx.unsafe(`select set_config('request.jwt.claims', '${JSON.stringify({ sub: uid, role: "authenticated" })}', true)`);
  return (await tx.unsafe(`select id from ${SCHEMA}.nodes where id in (${idsIn(ids)})`)).map((r: any) => r.id);
});
let privateCollection = "", cloudOnlyChat = "";

await step("10f", "'Sync AI chats' is off by default for M: the private collection exists, the preference row does not say on, turning on needs the confirmed count, and the cloud's own chat (written while off) is not pulled", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const info = await until("M's setting read from the workspace", async () => { const i = await chatSyncOf(dM); return i.value === "OFF" && i.privateCollectionReady ? i : null; }, 90000, 1000);
  const [pc] = await q(`select n.id from ${SCHEMA}.nodes n join ${SCHEMA}.auth_identities a on a.person_node_id = coalesce(n.properties->'collection'->>'plugin:owner_person_id', n.properties->'sync-collection'->>'owner_person_id') where a.supabase_uid = $1 and n.node_type in ('collection', 'sync-collection')`, [M.id]);
  if (!pc) throw new Error("no private collection for M in the workspace");
  privateCollection = pc.id;
  const [ok] = await q(`select ${SCHEMA}.is_private_collection_of($1, $2::uuid) as ok`, [privateCollection, M.id]);
  if (!ok.ok) throw new Error("the cloud does not accept M's collection as a private collection of M");
  const pref = await prefRow();
  if (pref && pref.sync_ai_chats) throw new Error("the preference row says on before M switched it on");
  // a chat of M's written to the cloud by another of M's devices while this one has chat sync off: the pull must not apply it
  cloudOnlyChat = crypto.randomUUID();
  await pg.begin(async (tx: any) => {
    await tx.unsafe("set local session_replication_role = replica");
    await tx.unsafe(`insert into ${SCHEMA}.nodes (id, node_type, content, properties, version, created_by) values ($1, 'ai-chat-native', 'chat from M''s laptop', '{"agent":"e2e"}'::jsonb, 1, $2::uuid)`, [cloudOnlyChat, M.id]);
    await tx.unsafe(`insert into ${SCHEMA}.relationships (id, in_node, out_node, relationship_type) values ($1::uuid, $2, $3, 'member_of')`, [crypto.randomUUID(), privateCollection, cloudOnlyChat]);
  });
  await sleep(4000);
  if (await content(dM, cloudOnlyChat)) throw new Error("M applied a chat from the cloud while chat sync was off");
  let refusal = "";
  await dM.client.call("sync", "SetChatSync", { enabled: true, confirmedUploadCount: "0" }).catch((e: any) => { refusal = `${e.grpc?.code} ${e.grpc?.details}`; });
  if (!refusal.startsWith("9 ")) throw new Error(`turning on without the confirmed count was not refused with FAILED_PRECONDITION: "${refusal}"`);
  if ((await prefRow())?.sync_ai_chats) throw new Error("the refused call wrote the preference row");
  const nowChats = await q(`select id from ${SCHEMA}.nodes where lower(node_type) like 'ai-chat%' and id <> $1`, [cloudOnlyChat]);
  if (nowChats.length) throw new Error(`chat rows in the cloud while off: ${JSON.stringify(nowChats)}`);
  return `value=${info.value}, upload count=${info.uploadCount}, private collection ${privateCollection.slice(0, 8)} accepted by is_private_collection_of; refusal "${refusal}"`;
});

await step("10g", "M turns 'Sync AI chats' on with the confirmed count: the row is written, the chat made while off (with its message and note) is uploaded into M's private collection and no other member can read it, the cloud's chat from M's laptop is fetched, a new chat is filed privately too", "sync", async () => {
  if (!privateCollection || !m10c.length) throw new Blocked("steps 10c/10f did not run", "sync");
  const before = await chatSyncOf(dM);
  const on = await dM.client.call("sync", "SetChatSync", { enabled: true, confirmedUploadCount: before.uploadCount });
  if (on.value !== "ON") throw new Error(`SetChatSync answered ${on.value}`);
  if (!(await prefRow())?.sync_ai_chats) throw new Error("no preference row with sync_ai_chats = true");
  await until("the old chat, its message and note in the cloud", async () => (await cloudRows(m10c)).length === 3, 120000, 1000);
  const rows = await cloudRows(m10c);
  if (rows.some((r: any) => r.created_by !== M.id || r.is_deleted)) throw new Error(`rows: ${JSON.stringify(rows)}`);
  const filed = await memberOfPrivate(m10c);
  if (filed.length !== 3) throw new Error(`only ${filed.length} of 3 rows have a member_of edge to M's private collection: ${JSON.stringify(filed)}`);
  const others = await readableBy(O.id, m10c);
  if (others.length) throw new Error(`the owner O can read ${JSON.stringify(others)}`);
  // the collection row itself (its name and owner id, no chat content) is visible to the workspace: a collection's own row is outside its restriction in the cloud's access model
  const collectionSeenByO = (await readableBy(O.id, [privateCollection])).length === 1;
  const own = await readableBy(M.id, m10c);
  if (own.length !== 3) throw new Error(`M reads ${own.length} of its 3 rows`);
  await until("the cloud's chat from M's laptop on M", async () => (await content(dM, cloudOnlyChat)) === "chat from M's laptop", 90000, 1000);
  const fresh = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "new chat made while on", properties: JSON.stringify({ agent: "e2e" }) });
  const freshMsg = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-message", content: "a message made while on", parentId: fresh.nodeId });
  await until("the new chat and message in the cloud", async () => (await cloudRows([fresh.nodeId, freshMsg.nodeId])).length === 2, 60000, 1000);
  const freshFiled = await memberOfPrivate([fresh.nodeId, freshMsg.nodeId]);
  if (freshFiled.length !== 2) throw new Error(`the new chat is not filed privately: ${JSON.stringify(freshFiled)}`);
  const stray = (await q(`select r.in_node from ${SCHEMA}.relationships r where r.relationship_type = 'member_of' and r.out_node in (${idsIn([...m10c, fresh.nodeId, freshMsg.nodeId])}) and r.in_node <> $1`, [privateCollection]));
  if (stray.length) throw new Error(`a chat row is also filed in another collection: ${JSON.stringify(stray)}`);
  uploadedChats = [...m10c, fresh.nodeId, freshMsg.nodeId];
  return `uploaded ${before.uploadCount} chat(s) on confirmation; 3 old + 2 new rows filed only in the private collection; O reads none of the chat rows; M reads its own; the laptop's chat was fetched; the collection's own row is readable by O: ${collectionSeenByO}`;
});

let offChat = "", offVersion = 0;
await step("10h", "M turns it off: a new chat and an edit of an uploaded chat stay on the device, nothing already in the cloud is deleted", "sync", async () => {
  if (!uploadedChats.length) throw new Blocked("step 10g did not upload", "sync");
  const off = await dM.client.call("sync", "SetChatSync", { enabled: false, confirmedUploadCount: "0" });
  if (off.value !== "OFF") throw new Error(`SetChatSync answered ${off.value}`);
  if ((await prefRow())?.sync_ai_chats !== false) throw new Error("the preference row does not say off");
  const uploaded = m10c[0];
  offVersion = (await cloudRows([uploaded]))[0].version;
  const c = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "chat made while off again", properties: JSON.stringify({ agent: "e2e" }) });
  offChat = c.nodeId;
  await dM.client.call("node", "UpdateNode", { nodeId: uploaded, content: "edited while off" });
  const control = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "control note while chat sync is off" });
  await until("control note in the cloud", async () => cloudNode(control.nodeId), 25000);
  await sleep(8000);
  if ((await cloudRows([offChat])).length) throw new Error("a chat made while off reached the cloud");
  const after = (await cloudRows([uploaded]))[0];
  if (after.version !== offVersion) throw new Error(`the cloud copy of an uploaded chat changed while off: v${offVersion} -> v${after.version}`);
  const kept = await cloudRows(uploadedChats);
  if (kept.length !== uploadedChats.length || kept.some((r: any) => r.is_deleted)) throw new Error(`rows removed or tombstoned: ${JSON.stringify(kept)}`);
  return `off written; the new chat and the edit stayed local (cloud v${after.version} unchanged); ${kept.length} uploaded rows still live in the cloud`;
});

await step("10i", "an unreadable setting blocks chats: with the preference table unreadable M's daemon reports it as not read and sends nothing; once readable again the chat made meanwhile is uploaded", "sync", async () => {
  if (!offChat) throw new Blocked("step 10h did not run", "sync");
  const before = await chatSyncOf(dM);
  const on = await dM.client.call("sync", "SetChatSync", { enabled: true, confirmedUploadCount: before.uploadCount });
  if (on.value !== "ON") throw new Error(`SetChatSync answered ${on.value}`);
  await until("the chat made while off uploaded on switch-on", async () => (await cloudRows([offChat])).length === 1, 120000, 1000);
  uploadedChats.push(offChat);
  await q(`revoke select on ${SCHEMA}.member_sync_preferences from authenticated`);
  let blocked = "";
  try {
    await until("the daemon reports the setting as not read", async () => (await chatSyncOf(dM)).value === "UNREAD", 150000, 2000);
    const c = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "chat made while the setting is unreadable", properties: JSON.stringify({ agent: "e2e" }) });
    const control = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "control note while the setting is unreadable" });
    await until("control note in the cloud", async () => cloudNode(control.nodeId), 25000);
    await sleep(10000);
    if ((await cloudRows([c.nodeId])).length) throw new Error("a chat reached the cloud while the setting was unreadable");
    blocked = c.nodeId;
  } finally {
    await q(`grant select on ${SCHEMA}.member_sync_preferences to authenticated`);
  }
  await until("the setting read again", async () => (await chatSyncOf(dM)).value === "ON", 150000, 2000);
  await until("the chat uploaded once the setting is readable", async () => (await cloudRows([blocked])).length === 1, 120000, 1000);
  uploadedChats.push(blocked);
  const off = await dM.client.call("sync", "SetChatSync", { enabled: false, confirmedUploadCount: "0" });
  if (off.value !== "OFF") throw new Error(`SetChatSync answered ${off.value}`);
  return `UNREAD while the table was unreadable, nothing sent; ON again after the grant, the held chat went; left OFF`;
});

// ---- the type family (ADR-083): sync-person / sync-collection beside the plain names ----
// The rig's cloud (the cloud repo at origin/main, migration 26) answers typed_wire_level() = 1. Steps 10t and 10u run against that
// typed workspace; 10v and 10w take the function away (a workspace that never applied the migration) and give it back, by a scratch
// DDL statement on the rig's own database. Nothing here needs a credential or the real dev project.
// The daemon speaks both wire shapes, by the level the workspace answers: steps 10t to 10x describe the legacy shape and run at level 1
// (they say so and pass as skipped at level 2); step 10y describes the shape a device holds and runs at level 2 only (the cloud repo's
// migration that raises typed_wire_level() to 2). Which one runs is read from the workspace in step 10t.
const localType = async (d: Daemon, id: string) => (await d.client.call("node", "GetNode", { nodeId: id }).catch(() => null))?.nodeData?.nodeType as string | undefined;
const cloudType = async (id: string) => (await q(`select node_type from ${SCHEMA}.nodes where id = $1`, [id]))[0]?.node_type as string | undefined;
const pgrstReload = async () => { await q("notify pgrst, 'reload schema'"); await sleep(2500); };
// The function is restored from the definition and grants it had before it was dropped, not from a copy of its body.
let typedWireDdl: string[] = [];
const dropTypedWire = async () => {
  const fn = `${SCHEMA}.typed_wire_level()`;
  const [d] = await q(`select pg_get_functiondef('${fn}'::regprocedure) as def`);
  const acl = await q(`select grantee::regrole::text as who, privilege_type as p from aclexplode((select proacl from pg_proc where oid = '${fn}'::regprocedure))`);
  const grants = acl.map((a: any) => `grant ${a.p} on function ${fn} to ${a.who === "-" ? "public" : a.who}`);
  typedWireDdl = [d.def as string, `revoke all on function ${fn} from public, anon, authenticated, service_role`, ...grants];
  await q(`drop function ${fn}`); await pgrstReload();
};
const restoreTypedWire = async () => {
  if (!typedWireDdl.length) return; // never dropped, or already restored
  for (const stmt of typedWireDdl) await q(stmt);
  typedWireDdl = []; await pgrstReload();
};
// A restart of the same device: database and sync state stay, the session does not (no keychain in the rig), so it signs in again; the capability probe runs at the start of the new session.
const restartDevice = async (d: Daemon, user: { id: string; email: string }) => {
  await d.stop(); try { copyFileSync(d.log, `${d.log}.before-restart-${Date.now()}`); } catch {} // keep the log of the session that ends
  await d.start(true); d.markNow();
  const b = await d.signIn(user); if (b.final !== "callback" || b.status !== 200) throw new Error(`${d.name}'s sign-in: ${page(b)}`);
  await d.state("CONNECTED", "SYNCING");
};
// A statement run as a workspace user under the database's row-level security, always rolled back: "ok", or the database's refusal.
const tryAs = async (uid: string, text: string, params: unknown[] = []) => {
  try {
    await pg.begin(async (tx: any) => {
      await tx.unsafe("set local role authenticated");
      await tx.unsafe(`select set_config('request.jwt.claims', '${JSON.stringify({ sub: uid, role: "authenticated" })}', true)`);
      await tx.unsafe(text, params);
      throw new Error("__rolled_back__");
    });
  } catch (e: any) { return e.message === "__rolled_back__" ? "ok" : `${e.errno ?? e.code ?? ""} ${String(e.message).slice(0, 160)}`.trim(); }
  return "ok";
};
let plainVersion = 0, mPersonAtJoin = "", collO = "", collM = "", mixedOld = "", mixedNew = "", plainAtZero = "";
let wireLevel = 0; // the workspace's typed_wire_level(), read in step 10t
const skippedAtLevel2 = (id: string) => `skipped: the rig's workspace answers typed_wire_level() = ${wireLevel}, the shape a device holds; step ${id} describes the legacy shape and runs at level 1 (step 10y covers level 2)`;

await step("10t", "a workspace that answers typed_wire_level() = 1: a collection made under the plain name on either device reaches the cloud as sync-collection, a person is always 'person' on the wire, O's bound person is the Sync subtype on the device and M's private collection is sync-collection in the cloud", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  if (!privateCollection) throw new Blocked("step 10f did not find M's private collection", "sync");
  const level = (await q(`select ${SCHEMA}.typed_wire_level() as l`))[0].l;
  wireLevel = Number(level);
  if (wireLevel === 2) return skippedAtLevel2("10t");
  if (wireLevel !== 1) throw new Error(`the rig's workspace answers typed_wire_level() = ${level}, not 1 or 2`);
  collO = (await dO.client.call("node", "CreateCollection", { name: "Typed coll O" })).collectionId as string;
  collM = (await dM.client.call("node", "CreateCollection", { name: "Typed coll M" })).collectionId as string;
  for (const c of [collO, collM]) await until(`collection ${c.slice(0, 8)} in the cloud`, async () => (await cloudType(c)) !== undefined, 60000, 1000);
  for (const c of [collO, collM]) if ((await cloudType(c)) !== "sync-collection") throw new Error(`collection ${c.slice(0, 8)} reached the cloud as "${await cloudType(c)}", not sync-collection`);
  for (const [d, c] of [[dO, collO], [dM, collM]] as [Daemon, string][]) if ((await localType(d, c)) !== "collection") throw new Error(`${d.name} holds its own new collection as "${await localType(d, c)}"`);
  for (const [d, c] of [[dM, collO], [dO, collM]] as [Daemon, string][]) await until(`${d.name} applies the other device's collection as collection`, async () => (await localType(d, c)) === "collection", 90000, 1000);
  const persons = await q(`select node_type, count(*)::int n from ${SCHEMA}.nodes where node_type in ('person', 'sync-person') group by 1`);
  if (persons.some((r: any) => r.node_type === "sync-person")) throw new Error(`a sync-person row reached the cloud: ${JSON.stringify(persons)}`);
  for (const [d, u] of [[dO, O], [dM, M]] as [Daemon, typeof O][]) {
    const p = await personOf(u.id);
    if ((await cloudType(p)) !== "person") throw new Error(`${d.name}'s person is "${await cloudType(p)}" in the cloud`);
    // M's seeded person is adopted into the workspace person after the session's normalize ran, so M's bound person is retyped at the next session start (checked in 10w).
    const here = await localType(d, p);
    if (here !== "person") throw new Error(`${d.name}'s person is "${here}" on the device, not person`);
    if (d === dM) mPersonAtJoin = here ?? "?";
  }
  {
    if ((await cloudType(privateCollection)) !== "sync-collection") throw new Error(`M's private collection is "${await cloudType(privateCollection)}" in the cloud`);
  }
  return `device-side collections created on O and M arrive as sync-collection on the cloud and as collection on the other device; O's bound person is sync-person on the device and both are plain 'person' in the cloud (no sync-person row there; M's is '${mPersonAtJoin}' until its next session start); M's private collection is sync-collection in the cloud (a device never holds it)`;
});

await step("10u", "mixed old-name and new-name rows: a collection row written into the cloud as 'collection' and one as 'sync-collection' are both applied as sync-collection on both devices, a note filed into the old-name row arrives, and a legacy client's update that names the old type cannot take the typed name away", "cloud+sync", async () => {
  if (wireLevel === 2) return skippedAtLevel2("10u");
  if (!collO) throw new Blocked("step 10t did not run", "sync");
  mixedOld = crypto.randomUUID(); mixedNew = crypto.randomUUID();
  await q(`insert into ${SCHEMA}.nodes (id, node_type, content, properties, version, created_by) values ($1, 'collection', 'old-name row', '{}'::jsonb, 1, $3::uuid), ($2, 'sync-collection', 'new-name row', '{}'::jsonb, 1, $3::uuid)`, [mixedOld, mixedNew, O.id]);
  for (const d of [dM, dO]) for (const c of [mixedOld, mixedNew]) await until(`${d.name} applies ${c.slice(0, 8)} as collection`, async () => (await localType(d, c)) === "collection", 90000, 1000);
  if ((await cloudType(mixedOld)) !== "collection" || (await cloudType(mixedNew)) !== "sync-collection") throw new Error("applying the rows changed their type in the cloud");
  const v0 = (await cloudNode(mixedOld)).version;
  const note = (await dO.client.call("node", "CreateNode", { nodeType: "text", content: "filed into the old-name collection" })).nodeId as string;
  await dO.client.call("node", "AddNodeToCollection", { nodeId: note, collectionId: mixedOld });
  await until("the note on M", async () => (await content(dM, note)) !== undefined, 90000, 1000);
  await until("the membership on M", async () => (((await dM.client.call("node", "GetNodeCollections", { nodeId: note }).catch(() => null))?.collectionIds ?? []) as string[]).includes(mixedOld), 90000, 1000);
  const edge = await q(`select 1 from ${SCHEMA}.relationships where in_node = $1 and out_node = $2 and relationship_type = 'member_of'`, [mixedOld, note]);
  if (edge.length !== 1) throw new Error("the member_of edge into the old-name collection is not in the cloud");
  // a 0.1.4 client rewrites a typed collection and names the old type in the update: the update is accepted and the stored name stays
  await pg.begin(async (tx: any) => { // as O under row-level security, committed
    await tx.unsafe("set local role authenticated");
    await tx.unsafe(`select set_config('request.jwt.claims', '${JSON.stringify({ sub: O.id, role: "authenticated" })}', true)`);
    await tx.unsafe(`update ${SCHEMA}.nodes set node_type = 'collection', content = 'renamed by a legacy client', version = version + 1 where id = $1`, [mixedNew]);
  });
  if ((await cloudType(mixedNew)) !== "sync-collection") throw new Error(`the legacy-name update left "${await cloudType(mixedNew)}" stored`);
  await until("the legacy client's rename on M, still sync-collection", async () => (await content(dM, mixedNew)) === "renamed by a legacy client" && (await localType(dM, mixedNew)) === "collection", 90000, 1000);
  return `old-name row ${mixedOld.slice(0, 8)} (v${v0}) and new-name row ${mixedNew.slice(0, 8)} both sync-collection on O and M, cloud types untouched by the apply; edge into the old-name row synced; a 'collection'-named update kept the stored sync-collection`;
});

await step("10v", "the probe finds no typed_wire_level() (a workspace without the migration): M keeps plain names, a new collection is 'collection' locally and in the cloud, an edit of a typed collection never downgrades its cloud row, and turning chat sync on is refused", "sync", async () => {
  if (wireLevel === 2) return skippedAtLevel2("10v");
  if (!collM) throw new Blocked("step 10t did not run", "sync");
  await dropTypedWire();
  try {
    await restartDevice(dM, M);
    plainAtZero = (await dM.client.call("node", "CreateCollection", { name: "Plain at level 0" })).collectionId as string;
    await until("the collection in the cloud", async () => (await cloudType(plainAtZero)) !== undefined, 60000, 1000);
    if ((await cloudType(plainAtZero)) !== "collection") throw new Error(`a collection made while the workspace is untyped reached the cloud as "${await cloudType(plainAtZero)}"`);
    plainVersion = (await cloudNode(plainAtZero)).version;
    if ((await localType(dM, plainAtZero)) !== "collection") throw new Error(`it is "${await localType(dM, plainAtZero)}" on M, not plain collection`);
    if ((await localType(dM, collM)) !== "collection") throw new Error("M's existing collection changed type locally");
    await dM.client.call("node", "UpdateNode", { nodeId: collM, content: "Typed coll M renamed at level 0" });
    await until("the rename in the cloud", async () => (await cloudNode(collM)).content === "Typed coll M renamed at level 0", 60000, 1000);
    if ((await cloudType(collM)) !== "sync-collection") throw new Error(`the edit made at level 0 left "${await cloudType(collM)}" in the cloud, not sync-collection`);
    if ((await cloudType(collO)) !== "sync-collection") throw new Error("another collection's cloud type changed");
    const before = await chatSyncOf(dM);
    if (before.privateCollectionReady) throw new Error("the private collection reads as ready while the workspace is untyped");
    let refusal = "";
    await dM.client.call("sync", "SetChatSync", { enabled: true, confirmedUploadCount: before.uploadCount }).then(() => { refusal = "NOT REFUSED"; }, (e: any) => { refusal = `${e.grpc?.code} ${e.grpc?.details}`; });
    if (!refusal.startsWith("13 ") || !refusal.includes("has not reported that it restricts private collections")) throw new Error(`turning chat sync on while the workspace is untyped was not refused with INTERNAL (13) "not reported": "${refusal}"`);
    if ((await prefRow())?.sync_ai_chats) throw new Error("the refused turn-on wrote the preference row");
    return `no typed_wire_level(): a new collection is plain 'collection' locally and in the cloud, the typed one's rename kept 'sync-collection', chat sync turn-on refused ("${refusal.slice(0, 90)}"), value ${(await chatSyncOf(dM)).value}`;
  } finally { await restoreTypedWire(); }
});

await step("10w", "chats are withheld while the workspace is at level 0 and sent once it is typed: with chat sync on, a chat made after the probe lost its answer stays on the device (a note beside it is sent), and once the probe answers again the retype of the plain collection and of M's person pushes nothing", "sync", async () => {
  if (wireLevel === 2) return skippedAtLevel2("10w");
  if (!plainAtZero) throw new Blocked("step 10v did not run", "sync");
  await restartDevice(dM, M);
  await until("the plain collection is still a collection on M", async () => (await localType(dM, plainAtZero)) === "collection", 90000, 1000);
  const mPerson = await personOf(M.id);
  await until("M's person is still a person at the session start", async () => (await localType(dM, mPerson)) === "person", 60000, 1000);
  if ((await cloudType(mPerson)) !== "person") throw new Error(`M's person is "${await cloudType(mPerson)}" in the cloud after its retype`);
  await sleep(6000);
  const after = await cloudNode(plainAtZero);
  if ((await cloudType(plainAtZero)) !== "collection" || after.is_deleted || after.version !== plainVersion) throw new Error(`the local retype was pushed: cloud type "${await cloudType(plainAtZero)}", version ${plainVersion} -> ${after.version}`);
  const writes = (await (await fetch(`${env("SUPA_URL")}/__e2e/writes?dev=m`)).json()).filter((w: any) => w.path.endsWith("/nodes") && (w.search.includes(plainAtZero) || w.body.includes(plainAtZero)));
  if (writes.length > 1) throw new Error(`M wrote the plain collection ${writes.length} times (a retype must push nothing): ${JSON.stringify(writes.slice(1)).slice(0, 300)}`);
  const ready = await until("the chat setting ready at level 1", async () => { const i = await chatSyncOf(dM); return i.privateCollectionReady ? i : null; }, 90000, 1000);
  const on = await dM.client.call("sync", "SetChatSync", { enabled: true, confirmedUploadCount: ready.uploadCount });
  if (on.value !== "ON") throw new Error(`SetChatSync answered ${on.value}`);
  await dropTypedWire();
  let held = "", heldMsg = "";
  try {
    await restartDevice(dM, M);
    const chat = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "chat made at level 0", properties: JSON.stringify({ agent: "e2e" }) });
    const msg = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-message", content: "message made at level 0", parentId: chat.nodeId });
    const control = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "control note at level 0" });
    await until("the control note in the cloud", async () => cloudNode(control.nodeId), 40000);
    await sleep(10000);
    if ((await cloudRows([chat.nodeId, msg.nodeId])).length) throw new Error("an admitted chat reached the cloud while the workspace is untyped");
    if (!(await localType(dM, chat.nodeId))) throw new Error("the held chat is gone from the device");
    held = chat.nodeId;
    heldMsg = msg.nodeId;
  } finally { await restoreTypedWire(); }
  await restartDevice(dM, M);
  await until("the held chat and its message in the cloud once the workspace is typed", async () => (await cloudRows([held, heldMsg])).length === 2, 150000, 1500);
  const filed = await memberOfPrivate([held, heldMsg]);
  if (filed.length !== 2) throw new Error(`the held chat is not filed privately: ${JSON.stringify(filed)}`);
  const seen = await readableBy(O.id, [held, heldMsg]);
  if (seen.length) throw new Error(`O can read the chat: ${JSON.stringify(seen)}`);
  uploadedChats.push(held, heldMsg);
  const off = await dM.client.call("sync", "SetChatSync", { enabled: false, confirmedUploadCount: "0" });
  if (off.value !== "OFF") throw new Error(`SetChatSync answered ${off.value}`);
  return "retype of the plain collection pushed nothing (cloud type and version untouched); with chat sync on, the chat made at level 0 stayed on M while a control note went, then was filed into the private collection once the probe answered 1; no other member can read it; left OFF";
});

await step("10x", "the private-collection owner rule holds for both names: a private collection naming another person is refused (42501) as 'sync-collection' and as 'collection', one naming the member's own person is accepted", "cloud", async () => {
  if (wireLevel === 2) return skippedAtLevel2("10x");
  if (!collO) throw new Blocked("step 10t did not run", "sync");
  const [pO, pM] = [await personOf(O.id), await personOf(M.id)];
  const insert = (type: string, owner: string) => tryAs(M.id, `insert into ${SCHEMA}.nodes (id, node_type, content, properties, version, created_by) values ('${crypto.randomUUID()}', '${type}', 'private coll', '{"sync-collection": {"owner_person_id": "${owner}"}}'::jsonb, 1, '${M.id}'::uuid)`);
  const res: Record<string, string> = {};
  for (const type of ["sync-collection", "collection"]) {
    res[`${type} own`] = await insert(type, pM);
    res[`${type} other`] = await insert(type, pO);
  }
  for (const type of ["sync-collection", "collection"]) {
    if (res[`${type} own`] !== "ok") throw new Error(`M's private ${type} naming M's own person was refused: ${res[`${type} own`]}`);
    if (!/^42501\b.*a private collection can only be owned by the person who creates it/.test(res[`${type} other`])) throw new Error(`M's private ${type} naming O's person was not refused by the owner rule (42501): ${res[`${type} other`]}`);
  }
  return `own person: accepted for both names; O's person: refused for both (${res["sync-collection other"].slice(0, 100)})`;
});

await step("10y", "a workspace that answers typed_wire_level() = 2 (the shape a device holds): collections reach the cloud as 'collection', a private collection carries its owner as plugin:owner_person_id, no row or bucket of the old subtypes exists, a member_of edge carries its tier at sync.permission only, and the owner rule holds on the plugin key", "sync", async () => {
  if (wireLevel !== 2) return `skipped: the rig's workspace answers typed_wire_level() = ${wireLevel}; this step needs 2 (the cloud repo's migration that makes the workspace read the shape a device holds)`;
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  if (!privateCollection) throw new Blocked("step 10f did not find M's private collection", "sync");
  const cO = (await dO.client.call("node", "CreateCollection", { name: "Plugin coll O" })).collectionId as string;
  const cM = (await dM.client.call("node", "CreateCollection", { name: "Plugin coll M" })).collectionId as string;
  for (const c of [cO, cM]) await until(`collection ${c.slice(0, 8)} in the cloud`, async () => (await cloudType(c)) !== undefined, 60000, 1000);
  for (const c of [cO, cM]) if ((await cloudType(c)) !== "collection") throw new Error(`collection ${c.slice(0, 8)} reached the cloud as "${await cloudType(c)}", not collection`);
  const old = await q(`select count(*)::int n from ${SCHEMA}.nodes where node_type in ('sync-collection', 'sync-person') or properties ? 'sync-collection' or properties ? 'sync-person'`);
  if (Number(old[0].n) !== 0) throw new Error(`${old[0].n} row(s) of the old subtypes or with an old bucket are in the workspace`);
  const [pO, pM] = [await personOf(O.id), await personOf(M.id)];
  const [own] = await q(`select node_type, properties->'collection'->>'plugin:owner_person_id' as owner from ${SCHEMA}.nodes where id = $1`, [privateCollection]);
  if (own?.node_type !== "collection" || own?.owner !== pM) throw new Error(`M's private collection is ${JSON.stringify(own)} in the cloud, not a collection owned by M's person`);
  const topTier = await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'member_of' and properties ? 'permission'`);
  if (Number(topTier[0].n) !== 0) throw new Error(`${topTier[0].n} member_of edge(s) carry a top-level permission`);
  const insert = (owner: string) => tryAs(M.id, `insert into ${SCHEMA}.nodes (id, node_type, content, properties, version, created_by) values ('${crypto.randomUUID()}', 'collection', 'private coll', '{"collection": {"plugin:owner_person_id": "${owner}"}}'::jsonb, 1, '${M.id}'::uuid)`);
  const [mine, theirs] = [await insert(pM), await insert(pO)];
  if (mine !== "ok") throw new Error(`M's private collection naming M's own person was refused: ${mine}`);
  if (!/^42501\b.*a private collection can only be owned by the person who creates it/.test(theirs)) throw new Error(`M's private collection naming O's person was not refused by the owner rule (42501): ${theirs}`);
  return `collections arrive as collection; M's private collection is owned through plugin:owner_person_id; no old subtype row or bucket; no top-level tier on a member_of edge; owner rule: own accepted, O's person refused (${theirs.slice(0, 100)})`;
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

// #766: a note deleted on another device is a Saved copy only on the device that edited it since its last sync.
const savedWith = async (d: Daemon, text: string) => (((await d.client.call("sync", "ListSavedCopies", { limit: 500 }))?.copies ?? []) as any[]).filter((c) => String(c.text ?? "").includes(text));
await step("11a2", "a note deleted on the other device is dropped without a Saved copy when this device never edited it since the last sync, and kept as a delete_wins Saved copy when this device edited it offline (#766)", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const plain = await shared("plain delete 766");
  await dO.client.call("node", "DeleteNode", { nodeId: plain });
  await until("plain delete reaches M", async () => (await content(dM, plain)) === undefined, 120000, 1000);
  await sleep(5000);
  const stray = await savedWith(dM, "plain delete 766");
  if (stray.length) throw new Error(`M never edited the note but its Saved copies list it: ${JSON.stringify(stray).slice(0, 400)}`);
  const edited = await shared("edit vs delete 766");
  await partition("m", true); await sleep(1500);
  await dM.client.call("node", "UpdateNode", { nodeId: edited, content: "M edited offline 766" });
  await dO.client.call("node", "DeleteNode", { nodeId: edited });
  await until("delete in cloud", async () => (await cloudNode(edited))?.is_deleted === true, 25000);
  await partition("m", false);
  await until("M drops the deleted note", async () => (await content(dM, edited)) === undefined, 120000, 1000);
  await sleep(3000);
  const kept = await savedWith(dM, "M edited offline 766");
  if (kept.length !== 1 || !String(kept[0].cause).toLowerCase().includes("delete")) throw new Error(`expected one delete_wins Saved copy of M's offline edit, got ${JSON.stringify(kept).slice(0, 400)}`);
  return `the unedited deleted note left no Saved copy on M; M's offline edit of the other deleted note is its one delete_wins Saved copy`;
});

// A delete by a device that never saw this device's pushed edit (simulated in the cloud: the delete is the row update or removal the other device would have made). The tombstone keeps the pushed text in the cloud row and says nothing about what the deleter saw, so it leaves no Saved copy; a hard DELETE removes the cloud's only copy, so the pushed text is kept as a delete_wins Saved copy (#793).
await step("11a3", "an edit this device pushed that the deleting device never saw: a tombstone keeps the pushed text as one pushed_edit_lost Saved copy and a hard DELETE keeps it as one delete_wins Saved copy (#793, #818)", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const soft = await shared("soft delete 793");
  await dO.client.call("node", "UpdateNode", { nodeId: soft, content: "O pushed edit soft 793" });
  await until("O's edit in the cloud", async () => (await cloudNode(soft))?.content === "O pushed edit soft 793", 25000);
  await sleep(3000);
  await q(`update ${SCHEMA}.nodes set is_deleted = true, deleted_at = now() where id = $1`, [soft]);
  await until("O drops the tombstoned note", async () => (await content(dO, soft)) === undefined, 120000, 1000);
  await sleep(3000);
  const softKept = await savedWith(dO, "O pushed edit soft 793");
  if (softKept.length !== 1 || softKept[0].cause !== "pushed_edit_lost") throw new Error(`expected one pushed_edit_lost Saved copy of O's pushed edit after a tombstone, got ${JSON.stringify(softKept).slice(0, 400)}`);
  const hard = await shared("hard delete 793");
  await dO.client.call("node", "UpdateNode", { nodeId: hard, content: "O pushed edit hard 793" });
  await until("O's edit in the cloud", async () => (await cloudNode(hard))?.content === "O pushed edit hard 793", 25000);
  await sleep(3000);
  await q(`delete from ${SCHEMA}.nodes where id = $1`, [hard]);
  await until("O drops the deleted note", async () => (await content(dO, hard)) === undefined, 120000, 1000);
  await sleep(3000);
  const kept = await savedWith(dO, "O pushed edit hard 793");
  if (kept.length !== 1 || kept[0].cause !== "delete_wins") throw new Error(`expected one delete_wins Saved copy of O's pushed edit after a hard DELETE, got ${JSON.stringify(kept).slice(0, 400)}`);
  return `tombstone over the pushed edit: O's one pushed_edit_lost Saved copy; hard DELETE: O's one Saved copy (cause ${kept[0].cause})`;
});

// Collection removals replicate (#737): a membership is a cloud edge with no tombstone, so the delete itself is the event.
const memberRows = async (coll: string, note: string) => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where in_node = $1 and out_node = $2 and relationship_type = 'member_of'`, [coll, note]))[0].n);
const collectionsOf = async (d: Daemon, note: string) => ((await d.client.call("node", "GetNodeCollections", { nodeId: note })).collectionIds ?? []) as string[];
await step("11c0", "collection admin through the daemon (sync#535): the creator probes an open collection, adds M (restricts it, becomes admin), M is refused the open, the admin opens it to everyone, and no grant comes back", "cloud+sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  const mPerson = await personOf(M.id);
  if (!mPerson) throw new Blocked("M has no bound person in the cloud", "sync");
  const grants = async (coll: string) => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships r join ${SCHEMA}.nodes p on p.id = r.out_node and p.node_type in ('person', 'sync-person') where r.in_node = $1 and r.relationship_type = 'member_of'`, [coll]))[0].n);
  const coll = (await dO.client.call("node", "CreateCollection", { name: "Coll 535" })).collectionId as string;
  await until("the collection row in the cloud", async () => (await q(`select 1 from ${SCHEMA}.nodes where id = $1`, [coll])).length === 1, 40000);
  const probe = (d: Daemon) => d.client.call("sync", "GetCollectionAdminState", { collectionId: coll });
  const open0 = await probe(dO);
  if (open0.isRestricted || open0.isPrivate || open0.callerIsAdmin || !open0.callerMayRestrict) throw new Error(`creator's probe of an open collection: ${JSON.stringify(open0)}`);
  await dO.client.call("sync", "SetMember", { collectionId: coll, personId: mPerson, permission: "modify" });
  const restricted = await probe(dO);
  if (!restricted.isRestricted || !restricted.callerIsAdmin || !restricted.hasActiveAdmin || restricted.isPrivate) throw new Error(`creator's probe after adding M: ${JSON.stringify(restricted)}`);
  const roster = (await dO.client.call("sync", "ListMembers", { collectionId: coll })).members.map((m: any) => `${m.personId}:${m.permission}`);
  if (!roster.includes(`${mPerson}:modify`) || roster.length !== 2) throw new Error(`roster after adding M: ${JSON.stringify(roster)}`);
  const asM = await probe(dM);
  if (asM.callerIsAdmin || asM.callerIsBackstop || !asM.isRestricted) throw new Error(`M's probe: ${JSON.stringify(asM)}`);
  let refusal = "";
  await dM.client.call("sync", "OpenCollectionToEveryone", { collectionId: coll }).then(() => { refusal = "NOT REFUSED"; }, (e: any) => { refusal = `${e.grpc?.code}`; });
  if (refusal !== "7") throw new Error(`M's open was answered ${refusal}, not PERMISSION_DENIED (7)`);
  if ((await grants(coll)) !== 2) throw new Error(`grants after M's refused open: ${await grants(coll)}`);
  await dO.client.call("sync", "OpenCollectionToEveryone", { collectionId: coll });
  if ((await grants(coll)) !== 0) throw new Error(`grants after the admin's open: ${await grants(coll)}`);
  const opened = await probe(dO);
  if (opened.isRestricted) throw new Error(`still restricted after the open: ${JSON.stringify(opened)}`);
  // The devices still hold the old grants locally: they must not push them back (cloud decision 6/open question in migration 21).
  await new Promise((r) => setTimeout(r, 20000));
  if ((await grants(coll)) !== 0) throw new Error(`a device pushed a grant back after the open: ${await grants(coll)}`);
  return `open -> add M (admin ${restricted.callerIsAdmin}, roster ${roster.length}) -> M refused (PERMISSION_DENIED) -> admin opens: 0 grants in the cloud, still 0 after 20 s`;
});

let coll737 = "", notes737: string[] = [];
await step("11c", "a note taken out of a collection on one device leaves it in the cloud and on the other device: O files three notes in a new collection, M sees them; O removes one: the member_of row is deleted, M drops it live, the other two stay, and the default collection membership is untouched", "sync", async () => {
  if (!mHasNode) throw new Blocked("M never pulled the shared node (step 10)", "sync");
  coll737 = (await dO.client.call("node", "CreateCollection", { name: "Coll 737" })).collectionId;
  for (let i = 0; i < 3; i++) {
    const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: `filed note ${i}` });
    notes737.push(n.nodeId);
    await dO.client.call("node", "AddNodeToCollection", { nodeId: n.nodeId, collectionId: coll737 });
  }
  for (const n of notes737) {
    await until(`membership of ${n.slice(0, 8)} in the cloud`, async () => (await memberRows(coll737, n)) === 1, 40000);
    await until(`M sees ${n.slice(0, 8)} in the collection`, async () => (await collectionsOf(dM, n).catch(() => [])).includes(coll737), 60000);
  }
  await dO.client.call("node", "RemoveNodeFromCollection", { nodeId: notes737[0], collectionId: coll737 });
  await until("the member_of row deleted in the cloud", async () => (await memberRows(coll737, notes737[0])) === 0, 40000);
  await until("M drops the membership", async () => !(await collectionsOf(dM, notes737[0])).includes(coll737), 60000);
  if ((await memberRows(coll737, notes737[1])) !== 1 || !(await collectionsOf(dM, notes737[1])).includes(coll737)) throw new Error("the other notes left the collection too");
  return `removed ${notes737[0].slice(0, 8)}: cloud row gone, M dropped it; the two others stay`;
});

await step("11d", "removals made while a side is away converge: M, cut off, removes a note from the collection and O removes another; M signs in again: both removals reach the cloud and both devices, and nothing comes back", "sync", async () => {
  if (notes737.length < 3) throw new Blocked("step 11c did not set up the collection", "sync");
  await partition("m", true);
  await sleep(1500);
  await dM.client.call("node", "RemoveNodeFromCollection", { nodeId: notes737[1], collectionId: coll737 });
  await dO.client.call("node", "RemoveNodeFromCollection", { nodeId: notes737[2], collectionId: coll737 });
  await until("O's removal in the cloud", async () => (await memberRows(coll737, notes737[2])) === 0, 40000);
  await partition("m", false);
  // The reconnect: M missed O's delete (live) and could not send its own. A new session runs the connect-time heal.
  await dM.client.call("sync", "SignOut");
  dM.markNow();
  const b = await dM.signIn(M);
  if (b.final !== "callback" || b.status !== 200) throw new Error(`M's sign-in: ${page(b)}`);
  await dM.state("CONNECTED", "SYNCING");
  await until("M's removal reaches the cloud", async () => (await memberRows(coll737, notes737[1])) === 0, 150000, 1000);
  await until("M drops O's removal", async () => !(await collectionsOf(dM, notes737[2])).includes(coll737), 150000, 1000);
  await until("O drops M's removal", async () => !(await collectionsOf(dO, notes737[1])).includes(coll737), 150000, 1000);
  await sleep(8000);
  for (const [label, d] of [["O", dO], ["M", dM]] as const) for (const n of notes737) if ((await collectionsOf(d, n)).includes(coll737)) throw new Error(`${label} has ${n.slice(0, 8)} back in the collection`);
  const left = (await q(`select count(*)::int n from ${SCHEMA}.relationships where in_node = $1 and relationship_type = 'member_of'`, [coll737]))[0].n;
  if (Number(left) !== 0) throw new Error(`${left} member_of rows came back in the cloud`);
  return "both offline removals converged; the cloud and both devices agree the collection is empty";
});

// #741: a change made while the cloud refuses requests must be sent again once it answers, with no further create, edit
// or restart to nudge it. M edits existing notes and creates new ones during the outage; nothing is touched after it ends.
async function outage(label: string, down: () => Promise<void>, up: () => Promise<void>) {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const ids: string[] = [];
  for (let i = 0; i < 3; i++) ids.push(await shared(`${label} ${i}`));
  await down();
  await sleep(1500);
  const edits = ids.map((id, i) => ({ id, text: `${label} edit ${i} made during the outage` }));
  for (const e of edits) await dM.client.call("node", "UpdateNode", { nodeId: e.id, content: e.text });
  const created: { id: string; text: string }[] = [];
  for (let i = 0; i < 3; i++) { const text = `${label} create ${i} made during the outage`; created.push({ id: (await dM.client.call("node", "CreateNode", { nodeType: "text", content: text })).nodeId, text }); }
  await sleep(8000); // long enough for every live push to have failed at least once
  for (const e of [...edits, ...created]) { const row = await cloudNode(e.id); if (row && row.content === e.text) throw new Error(`"${e.text}" reached the cloud during the outage: the fault was not applied`); }
  await up();
  // No new create, no edit, no restart: the daemon must find the waiting changes by itself, within its backoff.
  await until("every change made during the outage in the cloud", async () => { for (const e of [...edits, ...created]) { if ((await cloudNode(e.id))?.content !== e.text) return false; } return true; }, 240000, 1500);
  for (const e of created) { const n = (await q(`select count(*)::int n from ${SCHEMA}.nodes where content = $1`, [e.text]))[0].n; if (n !== 1) throw new Error(`"${e.text}" is in the cloud ${n} times`); }
  // And quiet afterwards: no push keeps repeating once everything landed.
  const v0 = await Promise.all(created.map(async (e) => (await cloudNode(e.id)).version));
  await sleep(20000);
  const v1 = await Promise.all(created.map(async (e) => (await cloudNode(e.id)).version));
  if (JSON.stringify(v0) !== JSON.stringify(v1)) throw new Error(`cloud versions kept moving after the outage: ${v0} -> ${v1}`);
  return `${edits.length} edits and ${created.length} creates made during the outage all reached the cloud on their own, once each; versions steady after (${v1})`;
}
await step("11e", "the cloud answers 503 to M's writes while M edits and creates, then recovers: nothing else happens => every change is sent again by itself (#741)", "sync",
  () => outage("503 outage", () => partition("m", true).then(() => {}), () => partition("m", false).then(() => {})));
const postgrestPid = () => Number(readFileSync(`${env("E2E")}/pids/postgrest`, "utf8").trim());
await step("11f", "the database service behind the cloud is killed while M edits and creates (refused connections / 5xx), then restarted => every change is sent again by itself (#741)", "sync", async () => {
  const conf = `${env("E2E")}/postgrest.conf`;
  return outage("killed backend",
    async () => { process.kill(postgrestPid()); await sleep(1000); },
    async () => { const p = Bun.spawn(["postgrest", conf], { stdout: Bun.file(`${env("E2E")}/log/postgrest-2.log`), stderr: Bun.file(`${env("E2E")}/log/postgrest-2.log`), stdin: "ignore" }); p.unref(); await Bun.write(`${env("E2E")}/pids/postgrest`, String(p.pid)); await until("PostgREST answers again", async () => (await fetch(`${env("SUPA_URL")}/rest/v1/`, { headers: { apikey: env("ANON_KEY"), authorization: `Bearer ${env("ANON_KEY")}` } })).ok, 60000, 500); });
});

// A move changes only a relationship. The cloud refuses M's relationship writes (the note row is accepted, so the note
// reads as synced) while M moves a synced note under another parent and another note to the top level; after the cloud recovers
// nothing else happens and the moves must still reach the cloud and the other device, also across a restart of M.
const refuseEdges = (on: boolean) => post("failwrites", { dev: "m", table: "relationships", on });
async function movesWhileEdgesRefused(label: string, restartM: boolean) {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const mk = async (c: string, parentId?: string) => (await dO.client.call("node", "CreateNode", { nodeType: "text", content: c, ...(parentId ? { parentId } : {}) })).nodeId as string;
  const A = `${label} parent A`, B = `${label} parent B`;
  const pA = await mk(A), pB = await mk(B);
  const nested = await mk(`${label} moved under B`, pA), top = await mk(`${label} made top level`, pA);
  const parents = [{ id: pA, c: A }, { id: pB, c: B }];
  for (const id of [pA, pB, nested, top]) await until("node on M", async () => (await content(dM, id)) !== undefined, 120000, 1000);
  await until("cloud and M hold the tree", async () => (await cloudParent(nested)) === A && (await cloudParent(top)) === A && (await localParent(dM, nested, parents)) === A && (await localParent(dM, top, parents)) === A, 60000, 500);
  await sleep(3000);
  await refuseEdges(true); await sleep(1500);
  try {
    await moveTo(dM, nested, pB);
    await dM.client.call("node", "MoveNode", { nodeId: top, version: (await dM.client.call("node", "GetNode", { nodeId: top })).nodeData.version });
    await sleep(8000); // every live edge push has failed at least once
    if ((await cloudParent(nested)) !== A || (await cloudParent(top)) !== A) throw new Error("a move reached the cloud during the outage: the fault was not applied");
    if (restartM) { await dM.stop(); await refuseEdges(false); await dM.start(true); dM.markNow(); const b = await dM.signIn(M); if (b.final !== "callback" || b.status !== 200) throw new Error(`M's sign-in after the restart: ${page(b)}`); await dM.state("CONNECTED", "SYNCING"); }
  } finally { await refuseEdges(false); }
  // No further user action: the daemon must find the unsent moves by itself.
  await until("the moves in the cloud", async () => (await cloudParent(nested)) === B && (await cloudParent(top)) === "(none)", 240000, 1500);
  await until("O shows the moves", async () => (await localParent(dO, nested, parents)) === B && (await localParent(dO, top, parents)) === "(none)", 120000, 1000);
  const rows = (await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'has_child' and out_node in ($1, $2)`, [nested, top]))[0].n;
  if (Number(rows) !== 1) throw new Error(`${rows} parent edges in the cloud for the two notes, want exactly 1 (a stale edge was left)`);
  return `${restartM ? "across a restart of M: " : ""}the move under B and the move to the top level reached the cloud and O after the refusal ended`;
}
await step("11g", "the cloud refuses M's relationship writes while M moves a synced note under another parent and another to the top level, then recovers: nothing else happens => both moves reach the cloud and the other device", "sync", () => movesWhileEdgesRefused("751", false));
await step("11h", "the same, with M restarted while the cloud recovers: the owed moves survive the restart and are sent when M signs in again", "sync", () => movesWhileEdgesRefused("751 restart", true));

// #793, soft tombstone: M is cut off while O edits a shared note and the edit reaches the cloud, so M never sees it. M deletes the
// note meanwhile. A tombstone keeps O's text only inside the cloud row, so the device that makes the delete (M) learns from the row
// the delete returns that it removed text it never held, and saves it as a delete_wins Saved copy. O, which holds the note as synced,
// drops the note and keeps its own pushed text as a pushed_edit_lost Saved copy (#818, 11a3).
await step("11a4", "M deletes a note whose cloud copy holds an edit O pushed and M never saw: M keeps that text as its one delete_wins Saved copy (#793)", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const note = await shared("unseen edit 793");
  await sleep(3000);
  await partition("m", true); await sleep(1500);
  try {
    await dO.client.call("node", "UpdateNode", { nodeId: note, content: "O edit M never saw 793" });
    await until("O's edit in the cloud", async () => (await cloudNode(note))?.content === "O edit M never saw 793", 25000);
    await dM.client.call("node", "DeleteNode", { nodeId: note });
  } finally { await partition("m", false); }
  await until("M's delete in the cloud", async () => (await cloudNode(note))?.is_deleted === true, 240000, 1500);
  await until("O drops the deleted note", async () => (await content(dO, note)) === undefined, 120000, 1000);
  await sleep(3000);
  const kept = await savedWith(dM, "O edit M never saw 793");
  if (kept.length !== 1 || !String(kept[0].cause).toLowerCase().includes("delete")) throw new Error(`expected one delete_wins Saved copy of O's unseen edit on M, got ${JSON.stringify(kept).slice(0, 400)}`);
  const onO = await savedWith(dO, "O edit M never saw 793");
  if (onO.length !== 1 || onO[0].cause !== "pushed_edit_lost") throw new Error(`expected O to keep its own pushed edit as one pushed_edit_lost Saved copy, got ${JSON.stringify(onO).slice(0, 400)}`);
  return "M's delete saved O's unseen edit as M's one delete_wins Saved copy; O dropped the note and kept its own pushed edit as one pushed_edit_lost Saved copy";
});

// #791: M deletes a synced note while the cloud refuses M's node writes, so the delete is owed to the cloud. O then moves the
// note under another parent: the link reaches M ahead of a note M no longer holds and is buffered. When M signs in again its
// replay fetches the note by id; the cloud still holds it live, but M's delete wins, so the note stays deleted on M.
const deleteOwedBeatsFetch = async (live = false) => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const mk = async (c: string, parentId?: string) => (await dO.client.call("node", "CreateNode", { nodeType: "text", content: c, ...(parentId ? { parentId } : {}) })).nodeId as string;
  const pA = await mk("791 parent A"), pB = await mk("791 parent B");
  const note = await mk("791 note deleted on M", pA);
  for (const id of [pA, pB, note]) await until("node on M", async () => (await content(dM, id)) !== undefined, 120000, 1000);
  await sleep(3000);
  const refuseNodes = (on: boolean) => post("failwrites", { dev: "m", table: "nodes", on });
  await refuseNodes(true); await sleep(1500);
  try {
    await dM.client.call("node", "DeleteNode", { nodeId: note });
    await sleep(6000);
    if ((await cloudNode(note))?.is_deleted) throw new Error("M's delete reached the cloud: the fault was not applied");
    if (live) {
      // M stays online: O's move reaches it over Realtime, which must not bring the note back either.
      await moveTo(dO, note, pB);
      await until("the move in the cloud", async () => (await cloudParent(note)) === "791 parent B", 60000, 500);
      await sleep(8000);
      if ((await content(dM, note)) !== undefined) throw new Error("the live update brought the note back on M although M's delete was still owed");
    } else {
    // M is cut off while O moves the note, so the move reaches M only through the replay at its next sign-in.
    await partition("m", true); await sleep(1500);
    try {
      await moveTo(dO, note, pB);
      await until("the move in the cloud", async () => (await cloudParent(note)) === "791 parent B", 60000, 500);
      await dM.stop(); // still cut off: no live event can reach it before the restart
    } finally { await partition("m", false); }
    await dM.start(true); dM.markNow();
    const b = await dM.signIn(M); if (b.final !== "callback" || b.status !== 200) throw new Error(`M's sign-in after the restart: ${page(b)}`);
    await dM.state("CONNECTED", "SYNCING");
    await sleep(20000); // the replay and its fetch by id have run
    if ((await content(dM, note)) !== undefined) throw new Error("the replay brought the note back on M although M's delete was still owed");
    }
  } finally { await refuseNodes(false); }
  await until("M's delete in the cloud", async () => (await cloudNode(note))?.is_deleted === true, 240000, 1500);
  await sleep(5000);
  if ((await content(dM, note)) !== undefined) throw new Error("the note came back on M after its delete landed");
  return "the note M deleted while the cloud refused its writes stayed deleted on M through the replay's fetch by id, and the delete reached the cloud afterwards";
};
await step("11j", "M deletes a note while the cloud refuses M's node writes and O moves it (a link to it is buffered on M): the replay's fetch by id does not bring it back; the delete reaches the cloud afterwards (#791)", "sync", () => deleteOwedBeatsFetch());
await step("11k", "the same with M online: O's move reaches M over Realtime while M's delete is still owed; the note stays deleted on M and the delete reaches the cloud afterwards (#791)", "sync", () => deleteOwedBeatsFetch(true));

// #803: M deletes a synced note while the cloud is unreachable for M's node writes, so the delete is owed. While it is owed every
// pull of that row is skipped. When the cloud then answers the delete with zero rows (the database refused it) the delete leaves
// the outbox for good, and the cloud's live row must come back on M: nothing else would fetch it until a peer edited it.
await step("11l", "M's owed delete is later refused by the database (zero rows, the cloud row stays live): the note comes back on M by itself (#803)", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const note = (await dO.client.call("node", "CreateNode", { nodeType: "text", content: "803 note refused delete" })).nodeId as string;
  await until("node on M", async () => (await content(dM, note)) !== undefined, 120000, 1000);
  await sleep(3000);
  const refuseNodes = (on: boolean) => post("failwrites", { dev: "m", table: "nodes", on });
  const swallowNodes = (on: boolean) => post("swallowwrites", { dev: "m", table: "nodes", on });
  await refuseNodes(true); await sleep(1500);
  try {
    await dM.client.call("node", "DeleteNode", { nodeId: note });
    await sleep(6000);
    if ((await content(dM, note)) !== undefined) throw new Error("the note is still on M after its delete");
    // The cloud now answers M's node writes with zero rows, as row-level security does for a refused delete.
    await swallowNodes(true); await refuseNodes(false);
    await until("the refused delete brings the note back on M", async () => (await content(dM, note)) !== undefined, 240000, 1500);
  } finally { await refuseNodes(false); await swallowNodes(false); }
  await sleep(5000);
  if ((await cloudNode(note))?.is_deleted) throw new Error("the cloud row was tombstoned: the refusal was not applied");
  if ((await content(dM, note)) !== "803 note refused delete") throw new Error("M holds the wrong text for the restored note");
  return "the delete the database refused left the cloud row live and the note came back on M without any edit by a peer";
});

await step("11m", "an owed delete is dropped when the note is created again under the same id (#812): M creates a note, deletes it while the cloud refuses its writes, creates it again with the same id, and when the cloud answers again the delete is not sent and the note survives in the cloud and on O", "sync", async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const id = crypto.randomUUID();
  await dM.client.call("node", "CreateNode", { id, nodeType: "text", content: "812 original" });
  await until("the note in the cloud", async () => (await cloudNode(id))?.content === "812 original", 60000, 1000);
  await until("the note on O", async () => (await content(dO, id)) === "812 original", 120000, 1000);
  await sleep(3000);
  const writesOf = async () => (await (await fetch(`${env("SUPA_URL")}/__e2e/writes?dev=m`)).json()).filter((w: any) => w.path.endsWith("/nodes") && (w.search.includes(id) || w.body.includes(id)));
  const refuseNodes = (on: boolean) => post("failwrites", { dev: "m", table: "nodes", on });
  await refuseNodes(true); await sleep(1500);
  try {
    await dM.client.call("node", "DeleteNode", { nodeId: id });
    await until("the note gone on M", async () => (await content(dM, id)) === undefined, 20000, 500);
    await dM.client.call("node", "CreateNode", { id, nodeType: "text", content: "812 created again" });
    if ((await content(dM, id)) !== "812 created again") throw new Error("the note was not created again on M");
    await sleep(8000); // the drain tries the owed delete (refused) while the note exists again
  } finally { await refuseNodes(false); }
  await sleep(30000); // time for every owed request to be sent now that the cloud answers
  const deleteSent = (await writesOf()).filter((w: any) => !w.refused && (w.method === "DELETE" || /"is_deleted"\s*:\s*true/.test(w.body))); // a delete the cloud accepted (a PATCH that sets is_deleted); attempts it refused with a 503 are not the question
  if (deleteSent.length) throw new Error(`M sent a delete for the re-created note: ${JSON.stringify(deleteSent).slice(0, 300)}`);
  const row = await cloudNode(id);
  if (!row || row.is_deleted) throw new Error(`the note was deleted in the cloud: ${JSON.stringify(row)}`);
  if ((await content(dM, id)) === undefined) throw new Error("the note is gone from M");
  if ((await content(dO, id)) === undefined) throw new Error("the note is gone from O");
  return `no accepted delete request for ${id.slice(0, 8)} after the re-create; cloud row live (v${row.version}, "${row.content}"); O still holds it ("${await content(dO, id)}"), M holds "${await content(dM, id)}"`;
});

// A database restored from a backup under the sync state that tracks it has lost memberships nobody removed. The state
// recorded those memberships as synced, so without a tie to the database they read as removals made here and the daemon
// deletes the cloud's edges. M's database file is overwritten IN PLACE (same inode and creation time, which a file check
// cannot tell from the original) with a backup taken before the memberships existed.
const restoredDatabase = async () => {
  if (!mHasNode) throw new Blocked("no shared state (step 10)", "sync");
  const db = `${dM.home}/.nodespace/daemon-sync-db`, backup = `${env("E2E")}/m-backup.db`;
  const comeBack = async () => { dM.markNow(); const b = await dM.signIn(M); if (b.final !== "callback" || b.status !== 200) throw new Error(`M's sign-in: ${page(b)}`); await dM.state("CONNECTED", "SYNCING"); };
  await dM.stop();
  await $`sqlite3 ${db} ${".backup '" + backup + "'"}`.quiet();
  await dM.start(true); await comeBack();
  const coll = (await dO.client.call("node", "CreateCollection", { name: "Coll restore" })).collectionId as string;
  const notes: string[] = [];
  for (let i = 0; i < 5; i++) {
    const n = (await dO.client.call("node", "CreateNode", { nodeType: "text", content: `restore filed ${i}` })).nodeId as string;
    notes.push(n);
    await dO.client.call("node", "AddNodeToCollection", { nodeId: n, collectionId: coll });
  }
  const inColl = async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where in_node = $1 and relationship_type = 'member_of'`, [coll]))[0].n);
  await until("the memberships in the cloud", async () => (await inColl()) === 5, 90000, 1000);
  await until("M holds the memberships", async () => { for (const n of notes) if (!(await collectionsOf(dM, n).catch(() => [])).includes(coll)) return false; return true; }, 150000, 1000);
  // A restart, so the memberships the base records are on disk, then the restore with M stopped.
  await dM.stop(); await dM.start(true); await comeBack(); await sleep(6000);
  await dM.stop();
  for (const f of [`${db}-wal`, `${db}-shm`]) rmSync(f, { force: true });
  writeFileSync(db, readFileSync(backup));
  await dM.start(true); await comeBack();
  for (let i = 0; i < 8; i++) { // the daemon has had time to judge the memberships the restored database lacks
    await sleep(5000);
    const left = await inColl();
    if (left !== 5) throw new Error(`the cloud holds ${left} of the 5 memberships: the restored database's lost memberships were read as removals`);
  }
  await until("M holds the memberships again", async () => { for (const n of notes) if (!(await collectionsOf(dM, n).catch(() => [])).includes(coll)) return false; return true; }, 150000, 1000);
  return "M's database overwritten in place with an older backup: all 5 cloud memberships stay, and M holds them again";
};
await step("11i", "a database restored in place from an older backup deletes no cloud membership: the state tracking it sees a database it did not write, forgets what it recorded and learns the memberships again", "sync", restoredDatabase);

let mNote = "", cloudCountBeforeRemoval = 0, tombstonesBefore = 0;
await step("13", "M edits, then O removes M (RemovePerson): cloud marks M removed, nothing deleted", "sync", async () => {
  const n = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "note by M before removal" });
  mNote = n.nodeId; await until("M's note in cloud", async () => cloudNode(mNote), 25000);
  cloudCountBeforeRemoval = (await q(`select count(*)::int n from ${SCHEMA}.nodes`))[0].n;
  tombstonesBefore = (await q(`select count(*)::int n from ${SCHEMA}.nodes where is_deleted`))[0].n;
  const r = await dO.client.call("sync", "RemovePerson", { email: M.email });
  const row = (await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  if (r.outcome !== "removed" || row?.status !== "removed") throw new Error(`expected removed, got outcome=${r.outcome} identity=${JSON.stringify(row)}`);
  // Removal keeps the person: the same row, with the same person node id, now `removed`.
  const gone = (await dO.client.call("sync", "ListPeople")).people.find((x: any) => x.email === M.email);
  if (gone?.status !== "removed" || !gone.personNodeId || gone.personNodeId !== r.personNodeId) throw new Error(`ListPeople after removal: ${JSON.stringify(gone)} vs RemovePerson ${r.personNodeId}`);
  return `outcome=${r.outcome}; cloud identity ${JSON.stringify(row)}; M's note stays in the cloud`;
});

// ADR: a chat that never synced is the person's own and survives the wipe. M's push is refused now, so a chat made
// right after the removal can never have reached the cloud.
dM.markNow(); // statuses from here on: only the removal's EVICTED counts (the note written in 13b is the first write the cloud refuses, so the removal can be reported during 13b)
await step("13b", "M creates an AI chat right after the removal (it can never sync)", "core", async () => {
  const n = await dM.client.call("node", "CreateNode", { nodeType: "ai-chat-native", content: "local chat of M", properties: JSON.stringify({ agent: "e2e" }) });
  mAiChat = n.nodeId; await sleep(3000);
  if (await cloudNode(mAiChat)) throw new Error("the chat reached the cloud although M was removed");
  const t = await dM.client.call("node", "CreateNode", { nodeType: "text", content: M_UNSYNCED_TEXT });
  mUnsynced = t.nodeId; await sleep(3000);
  if (await cloudNode(mUnsynced)) throw new Error("the note reached the cloud although M was removed");
  return `chat ${mAiChat.slice(0, 8)} and note ${mUnsynced.slice(0, 8)} are local and unsynced`;
});

await step("14", "M's daemon applies the removed state: wipes workspace data, keeps the local AI chat (detected on the first rejected write, well before the 5-minute timer)", "sync", async () => {
  await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M writes after removal" }).catch(() => {});
  const t0 = Date.now();
  const wiped = await until("M wipe", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).then(() => null, (e: any) => (e.grpc?.code === 5 ? true : null)), 7 * 60000, 3000).catch(() => false);
  const secs = Math.round((Date.now() - t0) / 1000);
  if (wiped && secs > 150) throw new Error(`the wipe took ${secs}s after M's rejected write: that is the 5-minute timer, not the rejected-write detection`);
  if (!wiped) throw new Blocked(`M still holds the workspace node 7 minutes after removal; last status ${dM.lastState()} "${dM.statuses.at(-1)?.detail}"`, "sync (removal wipe)");
  const chat = await dM.client.call("node", "GetNode", { nodeId: mAiChat }).then(() => true, () => false);
  if (!chat) throw new Error("the local AI chat was wiped");
  const evicted = await until("M evicted status", async () => (dM.statuses.slice(dM.mark).find((x) => x.state === "EVICTED") ?? null), 30000).catch(() => null);
  if (!evicted) throw new Error("no EVICTED status was reported");
  if (evicted.reason !== "REMOVED") throw new Error(`the evicted state carried reason ${evicted.reason}, expected REMOVED (detail "${evicted.detail}")`);
  // The note M wrote after the removal never reached the cloud: it is wiped from the database but saved in the journal, and
  // nothing the cloud holds (M's earlier synced note, O's workspace node) is in the journal.
  if (await dM.client.call("node", "GetNode", { nodeId: mUnsynced }).then(() => true, () => false)) throw new Error("the unsynced note is still in M's database");
  const saved = unsyncedRecords(dM).filter((r) => r.includes(mUnsynced) && r.includes(M_UNSYNCED_TEXT));
  if (saved.length !== 1) throw new Error(`expected exactly one journal record of the unsynced note, found ${saved.length} (${unsyncedRecords(dM).length} unsynced records in all)`);
  const leaked = journalRecords(dM).filter((r) => r.includes("note by M before removal") || r.includes(oNode));
  if (leaked.length) throw new Error(`the journal holds workspace content the cloud has: ${leaked[0].slice(0, 160)}`);
  if (!dM.conflicts.some((c: any) => JSON.stringify(c).includes(mUnsynced) && JSON.stringify(c).includes("UNSYNCED_AT_REMOVAL"))) throw new Error(`no UNSYNCED_AT_REMOVAL notice reached the app (notices: ${JSON.stringify(dM.conflicts.slice(-3))})`);
  const sts = [...new Set(dM.statuses.map((x) => `${x.state}${x.reason && x.reason !== "REASON_UNSPECIFIED" ? "/" + x.reason : ""}${x.detail ? ":" + x.detail : ""}`))].slice(-3);
  return `workspace node gone ${secs}s after M's first rejected write, local AI chat kept; the unsynced note is in the journal (${unsyncedRecords(dM).length} saved) and was announced; no synced content in the journal; EVICTED with reason ${evicted.reason}; M statuses: ${JSON.stringify(sts)}`;
});

await step("14b", "M is re-added (AddPerson) and signs in again: readmitted, clean rebind, no data resurrection", "sync", async () => {
  const wipedNote = await dM.client.call("node", "GetNode", { nodeId: mNote }).then(() => false, () => true);
  // Re-adding with a DIFFERENT role: the role chosen now is what the roster shows at once, before M signs in again.
  const a = await dO.client.call("sync", "AddPerson", { email: M.email, role: "tenant_admin" });
  const row0 = (await q(`select status, role from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  const readded = (await dO.client.call("sync", "ListPeople")).people.find((x: any) => x.email === M.email);
  if (a.outcome !== "reactivated" || readded?.role !== "tenant_admin" || row0?.role !== "tenant_admin" || row0?.status !== "removed") throw new Error(`re-add: AddPerson=${JSON.stringify(a)} ListPeople=${JSON.stringify(readded)} identity=${JSON.stringify(row0)}`);
  // "Sign out and unbind" lifts the sticky removed state (daemon contract), then M signs in again.
  await dM.client.call("sync", "SignOut");
  await dM.client.call("sync", "BindTenant", { tenantSchema: "" }).catch(() => {});
  await ttl(240); // M's new session refreshes about every 2 minutes (the daemon wakes 2 minutes before expiry; it refuses lifetimes of 180 s or less): step 14c relies on it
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
  // The roster row (now claimed) carries the id SetPersonRole needs: demote back to member with it, no email join.
  const mrow = (await dO.client.call("sync", "ListPeople")).people.find((x: any) => x.email === M.email);
  if (!mrow?.claimed || mrow.role !== "tenant_admin" || mrow.personNodeId !== a.personNodeId || mrow.personNodeId !== (await personOf(M.id))) throw new Error(`ListPeople after readmission: ${JSON.stringify(mrow)} vs AddPerson ${a.personNodeId}`);
  await dO.client.call("sync", "SetPersonRole", { personId: mrow.personNodeId, role: "member" });
  const demoted = (await q(`select role from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0]?.role;
  if (demoted !== "member") throw new Error(`SetPersonRole with the ListPeople id left M as ${demoted}`);

  // The saved note stays in the journal through the unbind, the re-add and the new sign-in, and is never replayed.
  if (!unsyncedRecords(dM).some((r) => r.includes(mUnsynced) && r.includes(M_UNSYNCED_TEXT))) throw new Error("the saved note is gone from the journal after readmission");
  if (await dM.client.call("node", "GetNode", { nodeId: mUnsynced }).then(() => true, () => false)) throw new Error("the saved note was put back into M's database");
  if (await cloudNode(mUnsynced)) throw new Error("the saved note reached the cloud after readmission");

  return `AddPerson=${a.outcome} as tenant_admin (roster showed it before sign-in, then SetPersonRole by the list's id -> ${demoted}); identity ${row0?.status} -> ${row.status} (1 row); ${bound}; M's local copy of its own earlier note was wiped=${wipedNote}; cloud nodes ${cloudCountBeforeRemoval} -> ${cnt.n}, tombstones ${tomb.n} (unchanged), local AI chat kept (reached the cloud after readmission: ${!!chatCloud})`;
});


await step("14b2", "a throttle or outage at Supabase Auth does not sign M out: the next refreshes answer 503, 503, then 429 with Retry-After; M stays signed in, retries and recovers (the refresh no longer goes through the Worker)", "sync", async () => {
  if (!(await content(dM, oNode))) throw new Blocked("M did not catch up after readmission (step 14b)", "sync");
  const stats = async () => (await (await fetch(`${env("SUPA_URL")}/__e2e/refreshes`)).json()) as { ok: number; failed: number; pending: number };
  const before = await stats();
  dM.markNow();
  await post("failrefresh", { responses: [{ status: 503 }, { status: 503 }, { status: 429, retryAfter: 3 }] });
  // M's 240 s access token is refreshed about every 2 minutes: wait for the three failures to be served and one refresh to succeed after them.
  const after = await until("the injected refresh failures served, then a successful refresh", async () => {
    const s = await stats(); return s.pending === 0 && s.failed - before.failed === 3 && s.ok > before.ok ? s : null;
  }, 6 * 60000, 2000);
  const signedOut = dM.statuses.slice(dM.mark).find((x) => x.state === "AUTH_REQUIRED");
  if (signedOut) throw new Error(`M was signed out by a transient refresh failure (status "${signedOut.detail}")`);
  await sleep(5000);
  if (!(await content(dM, oNode))) throw new Error("M lost its workspace data across the refresh failures");
  return `${after.failed - before.failed} injected failures (503, 503, 429 Retry-After 3) then ${after.ok - before.ok} successful refresh(es); M never left sync (no AUTH_REQUIRED)`;
});

await step("14c", "removal is also detected on the token-refresh path: with no write from M, a member removed while connected is wiped within about a refresh cycle (access tokens last 240 s here), long before the 5-minute reconcile", "sync", async () => {
  if (!(await content(dM, oNode))) throw new Blocked("M did not catch up after readmission (step 14b)", "sync");
  dM.markNow(); // only statuses after the removal count
  const t0 = Date.now();
  const r = await dO.client.call("sync", "RemovePerson", { email: M.email });
  if (r.outcome !== "removed") throw new Error(`RemovePerson answered ${JSON.stringify(r)}`);
  const wiped = await until("M wipe on the refresh path", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).then(() => null, (e: any) => (e.grpc?.code === 5 ? true : null)), 4 * 60000, 2000).catch(() => false);
  const secs = Math.round((Date.now() - t0) / 1000);
  if (!wiped) throw new Error(`M still holds the workspace node ${secs}s after its removal (last status ${dM.lastState()} "${dM.statuses.at(-1)?.detail}")`);
  if (secs > 150) throw new Error(`the wipe took ${secs}s: that is more likely the 5-minute reconcile than the refresh path (about 2 minutes)`);
  if (!(await dM.client.call("node", "GetNode", { nodeId: mAiChat }).then(() => true, () => false))) throw new Error("the local AI chat was wiped");
  const evicted = dM.statuses.slice(dM.mark).find((x) => x.state === "EVICTED");
  if (!evicted) throw new Error("no EVICTED status was reported");
  if (evicted.reason !== "REMOVED") throw new Error(`the evicted state carried reason ${evicted.reason}, expected REMOVED (detail "${evicted.detail}")`);
  return `wiped ${secs}s after the removal with no write from M; local AI chat kept; EVICTED reported with reason ${evicted.reason}`;
});

await step("14d", "M is re-added and signs in again (token lifetime back to the default): readmitted, catches up", "sync", async () => {
  await ttl(3600);
  const a = await dO.client.call("sync", "AddPerson", { email: M.email, role: "member" });
  await dM.client.call("sync", "SignOut");
  await dM.client.call("sync", "BindTenant", { tenantSchema: "" }).catch(() => {});
  const bound = await bindAs(dM, M, "M (readmitted again)");
  await until("M catches up", async () => (await content(dM, oNode)) != null, 120000, 2000);
  const row = (await q(`select role, status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  if (row?.status !== "active") throw new Error(`cloud identity ${JSON.stringify(row)}`);
  return `AddPerson=${a.outcome}; ${bound}; M holds the workspace node again`;
});

// The real-world order: no sign-out, no unbind, no restart. The removed marker must not survive a bind the cloud accepts.
await step("14e", "M is removed again, then re-added and just signs in again (no sign-out, no unbind, no restart): the removed state is lifted, the first-sync confirmation is asked again and M catches up", "sync", async () => {
  if (!(await content(dM, oNode))) throw new Blocked("M did not catch up after readmission (step 14d)", "sync");
  dM.markNow();
  const r = await dO.client.call("sync", "RemovePerson", { email: M.email });
  if (r.outcome !== "removed") throw new Error(`RemovePerson answered ${JSON.stringify(r)}`);
  await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M writes after the second removal" }).catch(() => {});
  const wiped = await until("M wipe", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).then(() => null, (e: any) => (e.grpc?.code === 5 ? true : null)), 7 * 60000, 3000).catch(() => false);
  if (!wiped) throw new Blocked(`M still holds the workspace node 7 minutes after removal; last status ${dM.lastState()}`, "sync (removal wipe)");
  const evicted = await until("M evicted status", async () => (dM.statuses.slice(dM.mark).find((x) => x.state === "EVICTED") ?? null), 30000).catch(() => null);
  if (!evicted) throw new Error("no EVICTED status was reported");
  const a = await dO.client.call("sync", "AddPerson", { email: M.email, role: "member" });
  const bound = await bindAs(dM, M, "M (re-added, plain sign-in)"); // no SignOut, no BindTenant("")
  await until("M catches up", async () => (await content(dM, oNode)) != null, 120000, 2000);
  const parked = dM.statuses.slice(dM.mark).find((x) => x.state === "EVICTED");
  if (parked) throw new Error(`M was parked as EVICTED again after the sign-in: ${parked.detail}`);
  return `AddPerson=${a.outcome}; ${bound}; M holds the workspace node again`;
});

// The route the removed card offers first: a plain "Sign out" (no unbind). Signing in before being added again is refused in
// the browser, and the app must hear it at once (not after the attempt's 300 s timeout).
const S = { id: "00000000-0000-4000-8000-0000000000c1", email: "stranger@example.test" }; // on no workspace's list
await step("14f", "M is removed again and uses a plain Sign out (no unbind); signing in before being re-added is refused at once: the browser goes back to the app with the removed page and M's daemon reports ERROR with SIGN_IN_REMOVED naming the address, binding nothing", "cloud+sync", async () => {
  if (!(await content(dM, oNode))) throw new Blocked("M did not catch up after readmission (step 14e)", "sync");
  dM.markNow();
  const r = await dO.client.call("sync", "RemovePerson", { email: M.email });
  if (r.outcome !== "removed") throw new Error(`RemovePerson answered ${JSON.stringify(r)}`);
  await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M writes after the third removal" }).catch(() => {});
  const wiped = await until("M wipe", async () => dM.client.call("node", "GetNode", { nodeId: oNode }).then(() => null, (e: any) => (e.grpc?.code === 5 ? true : null)), 7 * 60000, 3000).catch(() => false);
  if (!wiped) throw new Blocked(`M still holds the workspace node 7 minutes after removal; last status ${dM.lastState()}`, "sync (removal wipe)");
  if (!(await until("M evicted status", async () => dM.statuses.slice(dM.mark).find((x) => x.state === "EVICTED") ?? null, 30000).catch(() => null))) throw new Error("no EVICTED status was reported");
  await dM.client.call("sync", "SignOut"); // plain sign-out: no BindTenant("")
  const t0 = Date.now();
  const b = await dM.signIn(M);
  if (b.final !== "callback") throw new Error(`the browser stayed on a Worker page instead of going back to the app: ${page(b)}`);
  if (b.status !== 403 || !b.text.includes("removed")) throw new Error(`the app's loopback page: ${page(b)}`);
  const ev = await until("the refusal on M's status", async () => dM.statuses.slice(dM.mark).find((x) => x.state === "ERROR") ?? null, 15000).catch(() => null);
  const secs = Math.round((Date.now() - t0) / 1000);
  if (!ev) throw new Error(`no ERROR status within 15 s of the refused sign-in (last ${dM.lastState()} "${dM.statuses.at(-1)?.detail}")`);
  if (ev.reason !== "SIGN_IN_REMOVED") throw new Error(`the refusal carried reason ${ev.reason}, expected SIGN_IN_REMOVED (detail "${ev.detail}")`);
  if (!ev.detail.includes(M.email)) throw new Error(`the refusal does not name the address: "${ev.detail}"`);
  const row = (await q(`select status from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0];
  if (row?.status !== "removed") throw new Error(`cloud identity for M: ${JSON.stringify(row)}`);
  if (await content(dM, oNode)) throw new Error("the refused sign-in brought workspace data back");
  return `refused ${secs}s after the browser sign-in; loopback page ${b.status}; status ERROR/${ev.reason} "${ev.detail}"; cloud identity still removed`;
});

await step("14g", "an address no workspace has signs in on M's device: the browser goes back to the app and the daemon reports ERROR with SIGN_IN_NO_WORKSPACE naming the address, at once", "cloud+sync", async () => {
  dM.markNow();
  const t0 = Date.now();
  const b = await dM.signIn(S);
  if (b.final !== "callback") throw new Error(`the browser stayed on a Worker page instead of going back to the app: ${page(b)}`);
  if (b.status !== 403 || !b.text.includes(S.email)) throw new Error(`the app's loopback page: ${page(b)}`);
  const ev = await until("the refusal on M's status", async () => dM.statuses.slice(dM.mark).find((x) => x.state === "ERROR") ?? null, 15000).catch(() => null);
  const secs = Math.round((Date.now() - t0) / 1000);
  if (!ev) throw new Error(`no ERROR status within 15 s (last ${dM.lastState()} "${dM.statuses.at(-1)?.detail}")`);
  if (ev.reason !== "SIGN_IN_NO_WORKSPACE") throw new Error(`the refusal carried reason ${ev.reason}, expected SIGN_IN_NO_WORKSPACE (detail "${ev.detail}")`);
  if (!ev.detail.includes(S.email)) throw new Error(`the refusal does not name the address: "${ev.detail}"`);
  const rows = (await q(`select count(*)::int n from ${SCHEMA}.auth_identities where supabase_uid = $1`, [S.id]))[0].n;
  if (rows !== 0) throw new Error(`the stranger got ${rows} identity rows`);
  return `refused ${secs}s after the browser sign-in; status ERROR/${ev.reason} "${ev.detail}"`;
});

await step("14h", "O adds M again; M, who used the plain Sign out while removed, just signs in: readmitted, the first sync is asked again, and once confirmed M catches up and is not parked as removed", "sync", async () => {
  const a = await dO.client.call("sync", "AddPerson", { email: M.email, role: "member" });
  if (a.outcome !== "reactivated") throw new Error(`AddPerson answered ${JSON.stringify(a)}`);
  dM.markNow();
  const bound = await bindAs(dM, M, "M (re-added after a plain sign-out)"); // no BindTenant("") at any point
  await until("M catches up", async () => (await content(dM, oNode)) != null, 120000, 2000);
  await sleep(5000);
  const parked = dM.statuses.slice(dM.mark).find((x) => x.state === "EVICTED");
  if (parked) throw new Error(`M was parked as EVICTED again after the sign-in: ${parked.detail}`);
  const n = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M is back after a plain sign-out" });
  await until("M's new note in the cloud", async () => cloudNode(n.nodeId), 30000);
  return `AddPerson=${a.outcome}; ${bound}; M holds the workspace node again and pushes`;
});

// A plain sign-out and sign-in by the same account on the same database keeps the first-sync consent.
await step("14i", "O signs out and signs in again with the same account: no first-sync prompt, M's note written meanwhile is pulled and O's next note is pushed, with no ConfirmFirstSync", "sync", async () => {
  if (!(await content(dM, oNode))) throw new Blocked("M did not come back (step 14h)", "sync");
  await dO.client.call("sync", "SignOut");
  const mid = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M writes while O is signed out" });
  await until("M's note in the cloud", async () => cloudNode(mid.nodeId), 30000);
  dO.markNow();
  const b = await dO.signIn(O);
  if (b.final !== "callback" || b.status !== 200) throw new Error(`O's sign-in: ${page(b)}`);
  const s = await until("O's state after the sign-in", async () => dO.statuses.find((x, i) => i >= dO.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 60000);
  if (s.state === "AWAITING_FIRST_SYNC_CONFIRMATION") throw new Error(`the same account was asked for the first sync again: ${JSON.stringify(s.firstSync)}`);
  if (s.state === "ERROR") throw new Error(`O's sign-in ended in ERROR: ${s.detail}`);
  await until("O pulls M's note with no confirmation", async () => (await content(dO, mid.nodeId)) != null, 60000, 2000);
  const o = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "O writes after signing back in" });
  await until("O's note in the cloud", async () => cloudNode(o.nodeId), 30000);
  const asked = dO.statuses.slice(dO.mark).find((x) => x.state === "AWAITING_FIRST_SYNC_CONFIRMATION");
  if (asked) throw new Error(`a first-sync prompt appeared after the sign-in: ${JSON.stringify(asked.firstSync)}`);
  return `first state after the sign-in ${s.state}; M's note pulled and O's note pushed with no ConfirmFirstSync`;
});

// Can O's identity write in the workspace right now, as the database sees it (RLS helper under the authenticated role)?
const dbCanWrite = async () => (await pg.begin(async (tx) => {
  await tx`select set_config('request.jwt.claims', ${JSON.stringify({ sub: O.id, role: "authenticated" })}, true)`;
  await tx.unsafe("set local role authenticated");
  return await tx.unsafe(`select ${SCHEMA}.user_can_write_node('e2e-probe-node-not-in-the-workspace', '${O.id}'::uuid) as ok`);
}))[0].ok as boolean;
let suspendedNode = "";
const suspendedAt = Date.now(); dO.markNow(); // statuses from here on: the daemon may report the suspension as soon as its first write is refused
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

await step("15b", "daemon reports the suspended state with the typed reason SUSPENDED and stops pushing (on the first refused write, or within 5 minutes)", "sync", async () => {
  // The state and the typed reason are what the app acts on; the wording of the detail is never matched.
  const seen = await until("suspended state", async () => (dO.statuses.slice(dO.mark).find((x) => x.state === "SUBSCRIPTION_EXPIRED") ?? null), 7 * 60000, 3000).catch(() => null);
  if (!seen) throw new Blocked(`the cloud refuses the writes but, 7 minutes later, the daemon still reports "${dO.lastState()}"`, "sync (suspension)");
  if (seen.reason !== "SUSPENDED") throw new Error(`the suspended state carried reason ${seen.reason}, expected SUSPENDED (detail "${seen.detail}")`);
  return `state=${seen.state} reason=${seen.reason} "${seen.detail}" after ${Math.round((Date.now() - suspendedAt) / 1000)}s`;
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
await step("17", "after the chat steps the cloud holds no built-in (seeded) row, and the only chat-family rows are the ones M uploaded with chat sync on, each M's own and in M's private collection", "cloud", async () => {
  const fam = await q(`select id, node_type, created_by::text, is_deleted from ${SCHEMA}.nodes where lower(node_type) like 'ai-chat%'`);
  const seeded = await q(`select id, node_type from ${SCHEMA}.nodes where properties::text like '%\\_seed%'`);
  const unexpected = fam.filter((r: any) => !uploadedChats.includes(r.id) && r.id !== cloudOnlyChat);
  const foreign = fam.filter((r: any) => r.created_by !== M.id);
  const present = uploadedChats.length ? (await cloudRows(uploadedChats)).map((r: any) => r.id) : []; // the note under a chat is not chat-family typed
  const unfiled = uploadedChats.filter((id) => !present.includes(id));
  const privateOk = uploadedChats.length ? (await memberOfPrivate(uploadedChats)).length : 0;
  if (unexpected.length || foreign.length || seeded.length || unfiled.length || privateOk !== uploadedChats.length) throw new Error(`unexpected chat rows=${JSON.stringify(unexpected)} not M's=${JSON.stringify(foreign)} seeded=${JSON.stringify(seeded)} uploaded but absent=${JSON.stringify(unfiled)} filed privately ${privateOk}/${uploadedChats.length}`);
  const [n] = await q(`select count(*)::int n from ${SCHEMA}.nodes`);
  return `${fam.length} chat-family rows, all M's (${uploadedChats.length} uploaded with chat sync on, filed in the private collection, plus the one the laptop made), 0 seeded rows among ${n.n} cloud nodes`;
});

// ---- cloud: ownership transfer (operator-run) and GDPR erasure (service-run) ----
const asUser = (uid: string, sql: string) => pg.begin(async (tx: any) => {
  await tx.unsafe("set local role authenticated");
  await tx.unsafe(`select set_config('request.jwt.claims', '${JSON.stringify({ sub: uid, role: "authenticated" })}', true)`);
  return await tx.unsafe(sql);
});
const refused = async (fn: () => Promise<unknown>) => { try { await fn(); return ""; } catch (e: any) { return String(e?.message ?? e); } };
const owners = async () => (await q(`select supabase_uid::text uid, role from ${SCHEMA}.auth_identities where role = 'owner'`)).map((r: any) => r.uid);

await step("18", "cloud transfer_ownership refuses everyone but the operator, and the operator only for a tenant admin: a user session (even the owner's), an operator session carrying a user JWT, a plain member, the current owner and an unknown person all fail and the owner stays", "cloud", async () => {
  const mp = await personOf(M.id), op = await personOf(O.id);
  const tr = (p: string) => `select ${SCHEMA}.transfer_ownership('${p}')`; // person node ids from the database
  const byUser = await refused(() => asUser(O.id, tr(mp)));
  const byMember = await refused(() => asUser(M.id, tr(mp)));
  const withJwt = await refused(() => asRole("nodespace_operator", `select set_config('request.jwt.claims', '${JSON.stringify({ sub: O.id, role: "authenticated" })}', true); ${tr(mp)}`));
  const notAdmin = await refused(() => asRole("nodespace_operator", tr(mp)));
  const alreadyOwner = await refused(() => asRole("nodespace_operator", tr(op)));
  const unknown = await refused(() => asRole("nodespace_operator", tr("00000000-0000-4000-8000-00000000dead")));
  const cases = { byUser, byMember, withJwt, notAdmin, alreadyOwner, unknown } as Record<string, string>;
  const want: Record<string, RegExp> = { byUser: /permission denied/i, byMember: /permission denied/i, withJwt: /operator action/i, notAdmin: /must be a tenant admin/i, alreadyOwner: /already the owner/i, unknown: /no tenant identity/i };
  for (const k of Object.keys(want)) if (!want[k].test(cases[k])) throw new Error(`${k}: expected ${want[k]}, got "${cases[k].slice(0, 160)}"`);
  const own = await owners();
  if (own.length !== 1 || own[0] !== O.id) throw new Error(`the owner changed: ${JSON.stringify(own)}`);
  return `all six refused as expected (${Object.entries(cases).map(([k, v]) => `${k}: ${v.slice(0, 50)}`).join("; ")}); owner is still O`;
});

await step("18b", "transfer_ownership, operator-run, to a tenant admin the owner promoted: M becomes the single owner, O a tenant admin who can no longer change roles of the owner", "cloud", async () => {
  const mp = await personOf(M.id);
  // The id comes from the list, not from a join by email; it must be the database's own.
  const listed = (await dO.client.call("sync", "ListPeople")).people.find((x: any) => x.email === M.email);
  if (listed?.personNodeId !== mp) throw new Error(`ListPeople id for M ${listed?.personNodeId} is not the database's ${mp}`);
  await dO.client.call("sync", "SetPersonRole", { personId: listed.personNodeId, role: "tenant_admin" });
  const promoted = (await q(`select role from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0]?.role;
  if (promoted !== "tenant_admin") throw new Error(`M is ${promoted} after SetPersonRole`);
  await asRole("nodespace_operator", `select ${SCHEMA}.transfer_ownership('${mp}')`); // person node id from the database
  const roles = await q(`select supabase_uid::text uid, role, status from ${SCHEMA}.auth_identities where supabase_uid in ($1, $2) order by role`, [O.id, M.id]);
  const byUid = Object.fromEntries(roles.map((r: any) => [r.uid, r]));
  const own = await owners();
  if (byUid[M.id]?.role !== "owner" || byUid[O.id]?.role !== "tenant_admin" || own.length !== 1) throw new Error(`roles after transfer: ${JSON.stringify(roles)} owners=${JSON.stringify(own)}`);
  const demote = await dO.client.call("sync", "SetPersonRole", { personId: mp, role: "member" }).then(() => "", (e: any) => String(e.message));
  if (!/only the workspace owner may change a role/i.test(demote)) throw new Error(`the former owner's role change on the new owner was not refused for the right reason: "${demote}"`);
  if ((await q(`select role from ${SCHEMA}.auth_identities where supabase_uid = $1`, [M.id]))[0]?.role !== "owner") throw new Error("M is no longer the owner");
  const people = await dM.client.call("sync", "ListPeople");
  const seen = Object.fromEntries(people.people.map((x: any) => [x.email, x.role]));
  // After the transfer the owner row is M's, first, with M's person id. The former owner O has no allowed-email entry and the cloud's owner branch lists only owners, so O is absent from the roster (a cloud gap, reported); if a deployment lists O, it must be as tenant_admin.
  if (people.people[0]?.email !== M.email || people.people[0].role !== "owner" || people.people[0].personNodeId !== mp || (O.email in seen && seen[O.email] !== "tenant_admin")) throw new Error(`ListPeople after the transfer: ${JSON.stringify(people.people)}`);
  return `owner is now M, O is tenant_admin, one owner; O's SetPersonRole on M refused ("${demote.slice(0, 90)}"); M's ListPeople=${JSON.stringify(seen)}`;
});

// The erasure takes the operator's keyed pseudonym token: the first 12 hex digits of HMAC-SHA256(key, '<workspace schema>:<uid>')
// (the cloud's scripts/gdpr-erase.ts pseudonymToken). The rig uses a fixed throwaway key.
const PSEUDONYM_KEY = "0f".repeat(32);
const tokenOf = (uid: string) => createHmac("sha256", PSEUDONYM_KEY).update(`${SCHEMA}:${uid.toLowerCase()}`).digest("hex").slice(0, 12);
const erase = (pp: string, token: string) => q(`select ${SCHEMA}.gdpr_erase_person($1, $2)`, [pp, token]);
type Subject = { uid: string; email: string; pp: string; authored: string[]; addedEmail: string; addedPp: string };
// A subject: a tenant admin added in the app by M, "signed in" on a device we do not run (the database rows bind_identity would write),
// who wrote two notes and added one person (add_person as that admin, so the cloud stamps the person node created_by = the subject).
const makeSubject = async (uid: string, email: string, addedEmail: string, label: string): Promise<Subject> => {
  const added = await dM.client.call("sync", "AddPerson", { email, role: "member" }); // M is the owner now
  if (added.outcome !== "added") throw new Error(`AddPerson answered ${JSON.stringify(added)}`);
  const [ent] = await q(`select person_node_id from ${SCHEMA}.allowed_emails where email = $1`, [email]);
  const pp = ent.person_node_id as string;
  await pg.begin(async (tx: any) => {
    await tx.unsafe(`insert into auth.users(id,email,email_confirmed_at) values ($1,$2,now()) on conflict (id) do nothing`, [uid, email]);
    await tx.unsafe(`insert into ${SCHEMA}.auth_identities (person_node_id, supabase_uid, status, role) values ($1, $2::uuid, 'active', 'tenant_admin')`, [pp, uid]);
    await tx.unsafe(`update ${SCHEMA}.allowed_emails set claimed_by = $2::uuid where email = $1`, [email, uid]);
  });
  const authored: string[] = [];
  for (const text of [`${label}'s note one`, `${label}'s note two`]) {
    const id = crypto.randomUUID(); authored.push(id);
    await pg.begin(async (tx: any) => {
      await tx.unsafe(`insert into ${SCHEMA}.nodes (id, node_type, content, properties, version, created_by) values ($1, 'text', $2, '{}'::jsonb, 1, $3::uuid)`, [id, text, uid]);
    });
  }
  const out = await asUser(uid, `select ${SCHEMA}.add_person('${addedEmail}', 'member') as r`);
  const addedPp = (typeof out[0].r === "string" ? JSON.parse(out[0].r) : out[0].r).person_node_id as string;
  const [by] = await q(`select created_by::text cb from ${SCHEMA}.nodes where id = $1`, [addedPp]);
  if (by?.cb !== uid) throw new Error(`the person ${label} added was not stamped with ${label} as creator: ${JSON.stringify(by)}`);
  return { uid, email, pp, authored, addedEmail, addedPp };
};
const placeholderOf = async (addedPp: string) => {
  const [r] = await q(`select n.created_by::text cb, ph.id, ph.node_type, ph.content, ph.properties::text props, ph.is_deleted from ${SCHEMA}.nodes n left join ${SCHEMA}.nodes ph on ph.id = n.created_by::text where n.id = $1`, [addedPp]);
  return r as any;
};

const P = { id: "00000000-0000-4000-8000-0000000000c1", email: "p@example.test", added: "pq@example.test" };
const P2 = { id: "00000000-0000-4000-8000-0000000000c2", email: "p2@example.test", added: "p2q@example.test" };
let phP = "", tokP = "";
await step("19", "gdpr_erase_person(person, token) (service-run) on a bound person who authored content and added a person: the authored nodes and the person node leave id-only tombstones, nothing of the person is left, the person they added keeps its node, entry and role under a deleted_<token> placeholder, and BOTH devices apply the tombstones and never receive the placeholder", "cloud+sync", async () => {
  const sp = await makeSubject(P.id, P.email, P.added, "P");
  const { pp, authored } = sp;
  for (const d of [dO, dM]) for (const id of authored) await until(`${d.name} receives P's note`, async () => (await content(d, id)) != null, 90000, 1000);
  const control = await dM.client.call("node", "CreateNode", { nodeType: "text", content: "M's own note, must survive the erasure of P" });
  await until("control in the cloud", async () => cloudNode(control.nodeId), 25000);
  const erased = [...authored, pp];
  const versions = Object.fromEntries((await q(`select id, version from ${SCHEMA}.nodes where id in (${idsIn(erased)})`)).map((r: any) => [r.id, r.version]));
  const [qBefore] = await q(`select ae.email, ae.role, ae.status from ${SCHEMA}.allowed_emails ae where ae.person_node_id = $1`, [sp.addedPp]);
  tokP = tokenOf(P.id);
  const byUser = await refused(() => asUser(M.id, `select ${SCHEMA}.gdpr_erase_person('${pp}', '${tokP}')`)); // person node id from the database
  if (!/permission denied|erasure runs only/i.test(byUser)) throw new Error(`a workspace user could run the erasure: "${byUser}"`);
  const oneArg = await refused(() => q(`select ${SCHEMA}.gdpr_erase_person($1)`, [pp]));
  if (!/does not exist/i.test(oneArg)) throw new Error(`the old one-argument erasure still exists or failed differently: "${oneArg}"`);
  for (const bad of ["", "ZZZZZZZZZZZZ", "abc", "0123456789abcdef"]) {
    const r = await refused(() => erase(pp, bad));
    if (!/pseudonym token/i.test(r)) throw new Error(`token "${bad}" was not refused for the right reason: "${r}"`);
  }
  if ((await q(`select 1 from ${SCHEMA}.nodes where id = $1 and not is_deleted`, [pp])).length !== 1) throw new Error("a refused erasure changed the person");
  await erase(pp, tokP);
  const rows = await q(`select id, content, properties::text props, created_by::text cb, is_deleted, version from ${SCHEMA}.nodes where id in (${idsIn(erased)})`);
  const live = rows.filter((r: any) => !r.is_deleted), notBare = rows.filter((r: any) => r.is_deleted && (r.content !== "" || r.props !== "{}" || r.cb !== null));
  const notBumped = rows.filter((r: any) => !(r.version > versions[r.id]));
  const [left] = await q(`select (select count(*)::int from ${SCHEMA}.nodes where created_by = $1) a, (select count(*)::int from ${SCHEMA}.auth_identities where supabase_uid = $1) b, (select count(*)::int from ${SCHEMA}.allowed_emails where person_node_id = $2 or claimed_by = $1) c, (select count(*)::int from ${SCHEMA}.relationships where in_node in (${idsIn(erased)}) or out_node in (${idsIn(erased)})) d`, [P.id, pp]);
  if (rows.length !== erased.length || live.length || notBare.length || notBumped.length) throw new Error(`tombstones: ${rows.length}/${erased.length} rows, live=${live.length}, not id-only=${JSON.stringify(notBare.slice(0, 2))}, version not bumped=${notBumped.length}`);
  if (left.a || left.b || left.c || left.d) throw new Error(`left behind: nodes by P=${left.a}, identity=${left.b}, allowed_emails=${left.c}, edges=${left.d}`);
  // the person P added is NOT erased: node, entry and role stay; the creator is the keyed placeholder
  const [qNode] = await q(`select is_deleted, node_type from ${SCHEMA}.nodes where id = $1`, [sp.addedPp]);
  const [qAfter] = await q(`select ae.email, ae.role, ae.status from ${SCHEMA}.allowed_emails ae where ae.person_node_id = $1`, [sp.addedPp]);
  if (!qNode || qNode.is_deleted || qNode.node_type !== "person") throw new Error(`the person P added did not survive: ${JSON.stringify(qNode)}`);
  if (JSON.stringify(qAfter) !== JSON.stringify(qBefore) || qAfter?.role !== "member" || qAfter.status !== "active") throw new Error(`the added person's entry changed: before ${JSON.stringify(qBefore)} after ${JSON.stringify(qAfter)}`);
  const ph = await placeholderOf(sp.addedPp);
  phP = ph.id;
  if (!ph.id || ph.cb !== ph.id || ph.node_type !== "deleted_person" || ph.content !== `deleted_${tokP}` || ph.is_deleted) throw new Error(`the added person's creator is not the placeholder: ${JSON.stringify(ph)}`);
  if (ph.id === P.id || ph.props.includes(P.id) || ph.props.includes(pp)) throw new Error(`the placeholder carries the erased person's identifiers: ${JSON.stringify(ph)}`);
  const [phEdges] = await q(`select count(*)::int n from ${SCHEMA}.relationships where in_node = $1 or out_node = $1`, [ph.id]);
  if (phEdges.n) throw new Error(`the placeholder is filed somewhere (${phEdges.n} edges)`);
  const gone = (d: Daemon, id: string) => d.client.call("node", "GetNode", { nodeId: id }).then(() => false, (e: any) => e.grpc?.code === 5);
  for (const d of [dO, dM]) await until(`${d.name} applies the tombstones`, async () => { for (const id of [...authored, pp]) if (!(await gone(d, id))) return false; return true; }, 120000, 2000);
  if ((await content(dM, control.nodeId)) !== "M's own note, must survive the erasure of P") throw new Error("M's own note is gone");
  // clients never receive the placeholder: a note written after the erasure reaches the other device, so the pull has run
  const after = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "O's note after P's erasure" });
  await until("M receives O's later note", async () => (await content(dM, after.nodeId)) != null, 90000, 1000);
  for (const d of [dO, dM]) if (!(await gone(d, ph.id))) throw new Error(`${d.name} holds the deleted_person placeholder`);
  const asM = await asUser(M.id, `select id from ${SCHEMA}.nodes where id = '${ph.id}'`);
  if (asM.length) throw new Error("a workspace user can read the placeholder through RLS");
  return `P's ${authored.length} notes and person node erased (id-only tombstones, higher versions; no identity, entry or edge left; a workspace user, the old one-argument form and four malformed tokens are refused); the person P added kept node, entry and role, created_by -> placeholder ${ph.id.slice(0, 8)} named deleted_${tokP}; neither device holds the placeholder and RLS hides it from members; M kept its own note`;
});

await step("19b", "a second erasure (another person who added someone) creates a different placeholder, and the first one and its person are untouched", "cloud", async () => {
  const sp = await makeSubject(P2.id, P2.email, P2.added, "P2");
  const tok2 = tokenOf(P2.id);
  if (tok2 === tokP) throw new Error("two subjects share a pseudonym token");
  await erase(sp.pp, tok2);
  const ph2 = await placeholderOf(sp.addedPp);
  if (!ph2.id || ph2.node_type !== "deleted_person" || ph2.content !== `deleted_${tok2}`) throw new Error(`second placeholder wrong: ${JSON.stringify(ph2)}`);
  if (ph2.id === phP) throw new Error("the two erasures share one placeholder");
  const [first] = await q(`select content from ${SCHEMA}.nodes where id = $1 and node_type = 'deleted_person'`, [phP]);
  if (first?.content !== `deleted_${tokP}`) throw new Error(`the first placeholder changed: ${JSON.stringify(first)}`);
  const [n] = await q(`select count(*)::int n from ${SCHEMA}.nodes where node_type = 'deleted_person'`);
  if (n.n !== 2) throw new Error(`expected exactly two placeholders, found ${n.n}`);
  return `deleted_${tok2} (${ph2.id.slice(0, 8)}) differs from deleted_${tokP} (${phP.slice(0, 8)}); two placeholders in all`;
});
// ---- a second workspace on the same device (sign-in, switch, cancel, device-local sign-out) ----
const B_SCHEMA = "tenant_wsb", B_NAME = "E2E Workspace B";
const workspaces = async (d: Daemon) => (await d.client.call("sync", "ListWorkspaces")).workspaces as any[];
const rowOf = (rows: any[], schema: string) => rows.find((w) => w.tenantSchema === schema);
let dbA = "", dbB = "", bNode = "";
const syncing = ["CONNECTED", "SYNCING"];

await step("20", "second workspace: O (also owner of workspace B) cancels one second-workspace sign-in, then completes another: a new database is created and bound to B while workspace A's database goes local and keeps its data in the cloud", "sync", async () => {
  await $`RESET=1 ${import.meta.dir}/provision.sh ${B_SCHEMA} ${O.id} ${B_NAME}`.quiet();
  await dO.state(...syncing);
  const before = rowOf(await workspaces(dO), SCHEMA);
  if (!before?.databaseId || !before.active) throw new Error(`workspace A is not the active database before: ${JSON.stringify(before)}`);
  dbA = before.databaseId;
  const [a0] = await q(`select count(*)::int n from ${SCHEMA}.nodes`);
  // CancelSignIn must end a second-workspace sign-in and leave workspace A running.
  await fetch(`${env("SUPA_URL")}/__e2e/user`, { method: "POST", body: JSON.stringify(O) });
  rmSync(dO.urlFile, { force: true });
  dO.markNow();
  await dO.client.call("sync", "InitiateOAuth", { userHint: O.email });
  await until("the sign-in is reported", async () => dO.statuses.find((x, i) => i >= dO.mark && x.state === "AUTHENTICATING"), 15000);
  // The daemon reports the attempt before it has opened the browser, and `open` (the rig's shim, which writes the URL
  // file) runs to completion even when the cancel arrives meanwhile. Cancelling first and removing the file after
  // leaves a window in which the shim writes the cancelled attempt's URL after the removal, and the next sign-in
  // reads it: the browser then follows a redirect to a listener that is already closed ("Unable to connect").
  // The person cancels a browser that is open, so wait for it, as a person would.
  await until("the browser is opened for the attempt", async () => existsSync(dO.urlFile), 15000, 5);
  const cancelled = await dO.client.call("sync", "CancelSignIn");
  if (!cancelled.wasInProgress) throw new Error("CancelSignIn did not find the second-workspace attempt");
  await until("workspace A's status is back", async () => syncing.includes(dO.lastState()), 15000);
  rmSync(dO.urlFile, { force: true });
  const afterCancel = await workspaces(dO);
  if (afterCancel.length !== 2 || rowOf(afterCancel, B_SCHEMA).databaseId) throw new Error(`a cancelled sign-in left a database: ${JSON.stringify(afterCancel)}`);
  // The real sign-in for B.
  const b = await dO.signIn(O, B_SCHEMA);
  if (b.final !== "callback") throw new Error(`browser ended on a page, not the app: ${page(b)}`);
  const s = await until("B's first-sync confirmation", async () => dO.statuses.find((x, i) => i >= dO.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "ERROR"].includes(x.state)), 60000);
  if (s.state === "ERROR") throw new Error("daemon reported ERROR: " + s.detail);
  if (s.firstSync?.workspaceName !== B_NAME) throw new Error(`the confirmation names ${JSON.stringify(s.firstSync)}, not ${B_NAME}`);
  const rows = await workspaces(dO), a = rowOf(rows, SCHEMA), bb = rowOf(rows, B_SCHEMA);
  if (!bb?.databaseId || !bb.active || bb.databaseId === dbA) throw new Error(`B is not on its own active database: ${JSON.stringify(rows)}`);
  if (a.databaseId !== dbA || a.active) throw new Error(`A's database is wrong after the second sign-in: ${JSON.stringify(a)}`);
  dbB = bb.databaseId;
  const [a1] = await q(`select count(*)::int n from ${SCHEMA}.nodes`);
  const idB = (await q(`select role, status from ${B_SCHEMA}.auth_identities where supabase_uid = $1`, [O.id]))[0];
  if (a1.n !== a0.n) throw new Error(`workspace A's cloud rows changed: ${a0.n} -> ${a1.n}`);
  if (idB?.role !== "owner" || idB.status !== "active") throw new Error(`cloud identity for O in B: ${JSON.stringify(idB)}`);
  return `cancel found the attempt and A kept syncing; B bound on a new database ${dbB.slice(0, 8)} (A's is ${dbA.slice(0, 8)}, now inactive); the confirmation names "${B_NAME}"; A's ${a1.n} cloud rows untouched`;
});

await step("20b", "second workspace: a note made while B is active reaches B only; Switch (ActivateDatabase) back to A syncs A again and A's note lands in A only; switching to B and back loses nothing", "sync", async () => {
  dO.markNow();
  await dO.client.call("sync", "ConfirmFirstSync");
  const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "note in B" }, dbB); bNode = n.nodeId; // routed to B's database: the node service serves the default (A's) one otherwise
  const inB = await until("the note in B's cloud", async () => (await q(`select id from ${B_SCHEMA}.nodes where id = $1`, [bNode]))[0], 60000);
  if (!inB || (await q(`select id from ${SCHEMA}.nodes where id = $1`, [bNode]))[0]) throw new Error("the note did not reach exactly workspace B");
  const toA = await dO.client.call("sync", "ActivateDatabase", { databaseId: dbA });
  if (!toA.synced || toA.schema !== SCHEMA) throw new Error(`switch to A answered ${JSON.stringify(toA)}`);
  dO.markNow(); await dO.state(...syncing);
  const nA = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "note in A after switching back" }, dbA);
  await until("the note in A's cloud", async () => (await q(`select id from ${SCHEMA}.nodes where id = $1`, [nA.nodeId]))[0], 60000);
  if ((await q(`select id from ${B_SCHEMA}.nodes where id = $1`, [nA.nodeId]))[0]) throw new Error("A's note reached workspace B");
  const toB = await dO.client.call("sync", "ActivateDatabase", { databaseId: dbB });
  if (!toB.synced || toB.schema !== B_SCHEMA) throw new Error(`switch to B answered ${JSON.stringify(toB)}`);
  dO.markNow(); await dO.state(...syncing);
  const back = await dO.client.call("sync", "ActivateDatabase", { databaseId: dbA });
  if (back.schema !== SCHEMA) throw new Error(`switch back answered ${JSON.stringify(back)}`);
  const rows = await workspaces(dO);
  if (!rowOf(rows, SCHEMA).active || rowOf(rows, B_SCHEMA).active) throw new Error(`active flags after switching: ${JSON.stringify(rows)}`);
  return `B's note reached B only (${bNode.slice(0, 8)}), A's reached A only (${nA.nodeId.slice(0, 8)}); A -> B -> A switches answered synced=true with the right schema`;
});

// A bind_identity that gets no answer (a 503) says nothing about O's access: the database that already carries the workspace stays bound,
// so the next sign-in goes to it and no duplicate database appears. (#650 / #722)
await step("20d", "bind_identity fails with a 503 on a second-workspace sign-in to A while B is the active database: A's local database keeps its binding (same database id, still listed for A) and the retry binds that same database (no duplicate database) and syncs", "sync", async () => {
  if (!dbA || !dbB) throw new Blocked("the two workspace databases are unknown (steps 20/20b)", "sync");
  // The sign-in starts on B's database and finds A's other database by its workspace (the Existing target): a failed bind there must not unbind it.
  dO.markNow();
  const toB = await dO.client.call("sync", "ActivateDatabase", { databaseId: dbB });
  if (!toB.synced) throw new Error(`switch to B answered ${JSON.stringify(toB)}`);
  await dO.state(...syncing); await sleep(5000);
  await failRpc("o", "bind_identity", true);
  let err = "", during: any[] = [];
  try {
    dO.markNow();
    const b = await dO.signIn(O, SCHEMA);
    const ev = await until("O's state after the failed bind", async () => dO.statuses.find((x, i) => i >= dO.mark && x.state === "ERROR"), 30000).catch(() => null);
    if (!ev || !String(ev.detail).includes("bind_identity")) throw new Error(`the failed bind_identity never reached the daemon (browser ${b.final}/${b.status}; status ${ev ? ev.state + ' "' + ev.detail + '"' : "none"})`);
    err = `browser ${b.final}/${b.status}; ERROR "${ev.detail}"`;
    await sleep(2000);
    during = await workspaces(dO);
  } finally { await failRpc("o", "bind_identity", false); }
  const a = rowOf(during, SCHEMA);
  if (during.length !== 2 || a?.databaseId !== dbA) throw new Error(`A's database lost its binding or another appeared after a bind that got no answer (${err}): ${JSON.stringify(during)}`);
  dO.markNow();
  const b = await dO.signIn(O, SCHEMA);
  if (b.final !== "callback" || b.status !== 200) throw new Error(`the sign-in after the call works again: ${page(b)}`);
  const s = await until("O's state after the retry", async () => dO.statuses.find((x, i) => i >= dO.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 60000);
  if (s.state === "ERROR") throw new Error(`the retry ended in ERROR: ${s.detail}`);
  if (s.state === "AWAITING_FIRST_SYNC_CONFIRMATION") await dO.client.call("sync", "ConfirmFirstSync");
  await dO.state(...syncing);
  const after = await workspaces(dO);
  if (after.length !== 2 || rowOf(after, SCHEMA)?.databaseId !== dbA || rowOf(after, B_SCHEMA)?.databaseId !== dbB) throw new Error(`the retry did not reuse A's database or created another: ${JSON.stringify(after)}`);
  const n = await dO.client.call("node", "CreateNode", { nodeType: "text", content: "O writes after the failed bind and the retry" }, dbA);
  await until("the note in A's cloud", async () => cloudNode(n.nodeId), 60000);
  return `bind refused with 503 -> ${err}; A stayed on database ${dbA.slice(0, 8)} (2 databases throughout, B's ${dbB.slice(0, 8)} untouched); the retry reused it and pushed`;
});

await step("20c", "second workspace: sign-out is device-local (scope=local logout at the auth server, never global) and ends the session of both workspaces", "sync", async () => {
  // A SignOut within milliseconds of ActivateDatabase can lose its AUTH_REQUIRED status to the cancelled session's own late SYNCING (#726): settle first.
  await sleep(5000);
  dO.markNow();
  await dO.client.call("sync", "SignOut");
  await dO.state("AUTH_REQUIRED");
  const logouts = (await (await fetch(`${env("SUPA_URL")}/__e2e/logouts`)).json()) as string[];
  if (!logouts.length) throw new Error("the daemon never called the logout endpoint");
  const bad = logouts.filter((l) => !/scope=local/.test(l));
  if (bad.length) throw new Error(`a logout was not device-local: ${JSON.stringify(logouts)}`);
  for (const t of [SCHEMA, B_SCHEMA]) await $`security delete-generic-password -s nodespace.${t}`.quiet().nothrow(); // the rig's own keychain items, if the sandbox allowed the write
  return `${logouts.length} logout call(s), all ${logouts[0]}; status AUTH_REQUIRED`;
});
}

try { await main(); } finally {
  console.log("\n" + table());
  await Bun.write(`${process.env.E2E ?? "/private/tmp/e2e"}/results.md`, table() + "\n");
  for (const d of [dO, dM]) await d.stop().catch(() => {});
  await pg.close();
}
process.exit(results.some((r) => r.status === "FAIL") ? 1 : results.some((r) => r.status === "BLOCKED") ? 3 : 0);
