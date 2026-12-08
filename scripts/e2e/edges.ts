// edges.ts: typed edges and restricted collections across two devices, with no human sign-in.
//   bun edges.ts <sync-repo-dir> <nodespaced-binary>        (run.sh edges <sync-repo> <nodespaced>)
// O (owner) and M (member) are real debug daemons against the rig's real Postgres/PostgREST/Worker and the fake Supabase.
// It provisions its own fresh workspace (RESET), so it does not need scenario.ts to have run first. Steps:
//   a  an edge removed on O while M is cut off is gone on M after M's connection comes back
//   b  20 edges created back to back reach the other device
//   c  restricted collection: what M held before it was excluded stays on M and the cloud shows M nothing of the collection (CURRENT
//      BEHAVIOUR, pinned on purpose: when the board decides to wipe on exclusion, this step is the one to flip)
//   cx notes (and child notes) created in the restricted collection after M was excluded never reach M, and no edge row naming one is
//      readable as M: the daemon files a new root in the one insert that creates it (a first push names the collection the note is filed in)
//   cxs the same for notes created while O is cut off, which the connect-time sweep pushes when it is back
//   cxc child notes O writes under a note of the restricted collection never reach M: the daemon sends a child and its parent link in one insert
//       (the cloud's insert_node_with_parent); sent as a plain row and linked by a second write, M received them in between
//   cxcs the same through the sweep: a new note in the restricted collection with children and grandchildren, made while O is cut off
//   d  an edge M pushes into / onto a restricted collection it is no longer a member of is refused and the refusal is shown
// Exit code: 0 all steps PASS, 1 any FAIL, 3 no FAIL but a BLOCKED step. E2E_ONLY=0,1,2,a runs only the listed steps
// (0 to 2 are the setup); E2E_STOP_AFTER=<id> stops after one.
import { Blocked, Daemon, env, pg, q, results, sleep, step, table, until } from "./lib.ts";
import { $ } from "bun";

const [syncRepo, bin] = [process.argv[2], process.argv[3]];
if (!syncRepo || !bin) { console.error("usage: bun edges.ts <sync-repo-dir> <nodespaced-binary>"); process.exit(2); }
const SCHEMA = process.env.E2E_TENANT ?? "tenant_wsa";
const O = { id: "00000000-0000-4000-8000-0000000000a1", email: "o@example.test" };
const M = { id: "00000000-0000-4000-8000-0000000000b1", email: "m@example.test" };
const dO = new Daemon("o", syncRepo, bin), dM = new Daemon("m", syncRepo, bin);
const post = (path: string, body: object) => fetch(`${env("SUPA_URL")}/__e2e/${path}`, { method: "POST", body: JSON.stringify(body) });
const partition = (dev: string, on: boolean) => post("partition", { dev, on });

// ---- helpers ----
// `inCollection`: created in that collection in one call (the node and its membership leave together), not filed afterwards
const create = async (d: Daemon, nodeType: string, content: string, inCollection?: string) =>
  (await d.client.call("node", "CreateNode", { nodeType, content, ...(inCollection ? { collectionIds: [inCollection] } : {}) })).nodeId as string;
const link = (d: Daemon, from: string, name: string, to: string) => d.client.call("node", "CreateRelationship", { sourceId: from, relationshipName: name, targetId: to });
const unlink = (d: Daemon, from: string, name: string, to: string) => d.client.call("node", "DeleteRelationship", { sourceId: from, relationshipName: name, targetId: to });
// how many `name` edges leave `from` on this device (0 when it does not hold the node at all)
const held = async (d: Daemon, from: string, name: string) => Number((await d.client.call("node", "GetRelatedNodes", { nodeId: from, relationshipName: name, direction: "out" }).catch(() => ({ count: 0 }))).count ?? 0);
const has = async (d: Daemon, id: string) => (await d.client.call("node", "GetNode", { nodeId: id }).catch(() => null))?.nodeData ?? null;
// the edge between two nodes as the cloud holds it (either orientation: a reverse name is stored on the forward one)
const cloudEdges = async (a: string, b: string, type: string) =>
  Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = $3 and ((in_node = $1 and out_node = $2) or (in_node = $2 and out_node = $1))`, [a, b, type]))[0].n);
const inCloud = async (id: string) => (await q(`select 1 from ${SCHEMA}.nodes where id = $1 and not is_deleted`, [id])).length === 1;
// real row-level security: read a node as M's session would (the scratch Postgres runs the cloud's own policies)
const mCanRead = (id: string) => pg.begin(async (tx: any) => {
  await tx.unsafe(`set local role authenticated`);
  await tx.unsafe(`select set_config('request.jwt.claims', $1, true)`, [JSON.stringify({ sub: M.id, role: "authenticated" })]);
  return Number((await tx.unsafe(`select count(*)::int n from ${SCHEMA}.nodes where id = $1`, [id]))[0].n) === 1;
});
const personOf = async (uid: string) => (await q(`select person_node_id from ${SCHEMA}.auth_identities where supabase_uid = $1`, [uid]))[0]?.person_node_id as string;
const writesOf = async (dev: string, table: string) => ((await (await fetch(`${env("SUPA_URL")}/__e2e/writes?dev=${dev}`)).json()) as any[]).filter((w) => w.path.includes(`/${table}`) && w.method === "POST");
async function signInAndSettle(d: Daemon, who: typeof M) {
  const b = await d.signIn(who);
  if (b.final !== "callback" || b.status !== 200) throw new Error(`browser did not reach the app (${b.final} ${b.status})`);
  const s = await until(`${who.email} signed in`, async () => d.statuses.find((x, i) => i >= d.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 90000);
  if (s.state === "ERROR") throw new Error("daemon ERROR: " + s.detail);
  if (s.state === "AWAITING_FIRST_SYNC_CONFIRMATION") { d.markNow(); await d.client.call("sync", "ConfirmFirstSync"); }
  await until(`${who.email} connected`, async () => d.lastState() === "CONNECTED", 90000);
}
const settle = (d: Daemon) => until(`${d.name} connected`, async () => d.lastState() === "CONNECTED", 150000);

async function main() {
await step("0", "O and M start (scratch homes, no model) in a freshly provisioned workspace", "rig", async () => {
  for (const d of ["o", "m"]) await partition(d, false);
  await $`RESET=1 ${import.meta.dir}/provision.sh ${SCHEMA} ${O.id} "Edge scenarios"`.quiet();
  await dO.start(); await dM.start(); return `${dO.sock}, ${dM.sock}`;
});
await step("1", "O signs in (first bind, bound to the database it has) and confirms the first sync", "sync", async () => { await signInAndSettle(dO, O); });
await step("2", "O adds M; M signs in (a new empty database) and both are connected", "sync", async () => {
  await dO.client.call("sync", "AddPerson", { email: M.email, role: "member" });
  await signInAndSettle(dM, M);
  const probe = await create(dO, "text", "hello M");
  await until("M pulls O's first note", async () => has(dM, probe), 60000);
});

// ---- a: an edge removed while the other device's connection was gone ----
await step("a", "an edge removed on O while M is cut off is gone on M once M's connection is back (project->task and task blocks task)", "sync", async () => {
  const [proj, t1, t2, t3] = [await create(dO, "project", "project a"), await create(dO, "task", "task a1"), await create(dO, "task", "task a2"), await create(dO, "task", "task a3")];
  await link(dO, proj, "tasks", t1); await link(dO, t2, "blocks", t3);
  await until("M holds both edges", async () => (await held(dM, proj, "tasks")) === 1 && (await held(dM, t2, "blocks")) === 1, 90000);
  if ((await cloudEdges(proj, t1, "tasks")) !== 1 || (await cloudEdges(t2, t3, "blocks")) !== 1) throw new Error("the cloud does not hold both edges before the cut");
  await partition("m", true);                       // Realtime and REST of M refused from here
  await sleep(5000);
  await unlink(dO, proj, "tasks", t1); await unlink(dO, t2, "blocks", t3);
  await until("both edges deleted in the cloud", async () => (await cloudEdges(proj, t1, "tasks")) === 0 && (await cloudEdges(t2, t3, "blocks")) === 0, 60000);
  await sleep(60000);                               // past M's live connection: it has missed the deletes for good
  if ((await held(dM, proj, "tasks")) !== 1) throw new Error("M lost the edge while it was cut off (the cut did not hold)");
  dM.markNow(); await partition("m", false);
  const t0 = Date.now();
  await until("the edges are gone on M", async () => (await held(dM, proj, "tasks")) === 0 && (await held(dM, t2, "blocks")) === 0, 150000, 1000)
    .catch((e) => { throw new Error(`${e.message}: M still holds a removed edge (the removal reconcile did not run after the re-join)`); });
  if ((await held(dO, proj, "tasks")) !== 0) throw new Error("O unexpectedly holds the edge again");
  if ((await cloudEdges(proj, t1, "tasks")) !== 0) throw new Error("the removed edge came back in the cloud");
  return `both edges gone on M ${Math.round((Date.now() - t0) / 1000)}s after the cut ended, nodes kept on M (${!!(await has(dM, t1))}), not offered back to the cloud`;
});

// ---- b: a burst of edges ----
await step("b", "20 typed edges created back to back on O (project tasks) all reach the cloud and M", "sync", async () => {
  const N = 20, proj = await create(dO, "project", "project b"), tasks: string[] = [];
  for (let i = 0; i < N; i++) tasks.push(await create(dO, "task", `burst task ${i}`));
  await until("M holds the project and every task", async () => (await has(dM, proj)) && (await has(dM, tasks[N - 1])) && (await Promise.all(tasks.map((t) => has(dM, t)))).every(Boolean), 120000);
  const t0 = Date.now();
  for (const t of tasks) await link(dO, proj, "tasks", t);   // no waiting between the calls
  const sent = Date.now() - t0;
  await until("20 edges in the cloud", async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'tasks' and (in_node = $1 or out_node = $1)`, [proj]))[0].n) === N, 120000, 1000);
  await until("M holds 20 edges", async () => (await held(dM, proj, "tasks")) === N, 120000, 1000);
  return `${N} edges created in ${sent} ms, in the cloud and on M ${Math.round((Date.now() - t0) / 1000)}s after the first`;
});

// ---- c and d share one restricted collection ----
let coll = "", before = "", beforeTask = "", mTask = "", mPerson = "";
await step("c", "restricted collection, CURRENT BEHAVIOUR (to be decided by the board): what M held before it was excluded stays on M, while the cloud shows M nothing of the collection any more", "cloud+sync", async () => {
  mPerson = await personOf(M.id);
  if (!mPerson) throw new Blocked("M has no bound person in the cloud", "sync");
  coll = (await dO.client.call("node", "CreateCollection", { name: "Restricted c" })).collectionId;
  await until("the collection in the cloud", () => inCloud(coll), 60000);
  await dO.client.call("sync", "SetMember", { collectionId: coll, personId: mPerson, permission: "modify" });   // restricts it: O and M only
  const grant = async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'member_of' and in_node = $1 and out_node = $2`, [coll, mPerson]))[0].n);
  await until("M's grant in the cloud (the collection is restricted)", async () => (await grant()) === 1, 90000, 1000);   // membership changes are queued on the device
  before = await create(dO, "text", "filed before M was excluded", coll);
  beforeTask = await create(dO, "task", "task filed before M was excluded", coll);
  await until("M holds both notes filed before the exclusion", async () => (await has(dM, before)) && (await has(dM, beforeTask)), 90000);
  await dO.client.call("sync", "RemoveMember", { collectionId: coll, personId: mPerson });
  await until("M's grant gone in the cloud (M is excluded)", async () => (await grant()) === 0, 90000, 1000);
  const after = await create(dO, "text", "filed after M was excluded", coll);
  const control = await create(dO, "text", "control: unfiled, open to everyone");
  await until("the after-note and its membership in the cloud", async () => (await inCloud(after)) && Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'member_of' and in_node = $1 and out_node = $2`, [coll, after]))[0].n) === 1, 60000);
  await until("M receives the control note (sync is alive)", async () => has(dM, control), 90000);
  await sleep(15000);
  const rls = { before: await mCanRead(before), after: await mCanRead(after) };
  if (rls.before || rls.after) throw new Error(`the cloud still lets M read restricted rows: ${JSON.stringify(rls)}`);
  const kept = await has(dM, before);
  if (!kept || kept.content !== "filed before M was excluded") throw new Error(`M no longer holds the note it had before the exclusion: ${JSON.stringify(kept)}`);
  return `cloud RLS hides both notes from M; M keeps "${kept.content}" (the open question); control note arrived`;
});

const asM = <T>(fn: (tx: any) => Promise<T>) => pg.begin(async (tx: any) => {
  await tx.unsafe(`set local role authenticated`);
  await tx.unsafe(`select set_config('request.jwt.claims', $1, true)`, [JSON.stringify({ sub: M.id, role: "authenticated" })]);
  return fn(tx);
});
const list = (xs: string[]) => xs.map((i) => `'${i}'`).join(",");
const edgesNaming = (xs: string[]) => asM(async (tx) => Number((await tx.unsafe(`select count(*)::int n from ${SCHEMA}.relationships where in_node in (${list(xs)}) or out_node in (${list(xs)})`))[0].n));
let rootIds: string[] = [];
await step("cx", "notes O creates in the restricted collection after M was excluded never reach M (the daemon files each note in the one insert that creates it), and no edge row naming one is readable by M", "sync", async () => {
  if (!coll) throw new Blocked("step c did not set up the restricted collection", "sync");
  const N = 5;
  for (let i = 0; i < N; i++) rootIds.push(await create(dO, "text", `created in the restricted collection after the exclusion ${i}`, coll));
  const control = await create(dO, "text", "control after the restricted notes: unfiled, open to everyone");
  await until("every membership in the cloud", async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'member_of' and in_node = $1 and out_node in (${list(rootIds)})`, [coll]))[0].n) === N, 60000);
  await until("M receives the control note (sync is alive)", async () => has(dM, control), 90000);
  await sleep(20000);
  const arrived = (await Promise.all(rootIds.map((i) => has(dM, i)))).filter(Boolean).length;
  const readable = (await Promise.all(rootIds.map((i) => mCanRead(i)))).filter(Boolean).length;
  const edgesSeen = await edgesNaming(rootIds);
  if (readable) throw new Error(`the cloud lets M read ${readable} of the ${N} filed notes`);
  if (edgesSeen) throw new Error(`M's session reads ${edgesSeen} edge rows that name a restricted note`);
  if (arrived) throw new Error(`${arrived} of ${N} notes created in the restricted collection after M was excluded reached M`);
  return `none of ${N} notes reached M; M's session reads no edge row naming them; the control note arrived`;
});

// The same, through the sweep: notes made while O is cut off cannot be pushed live; the connect-time sweep sends them when O is back.
await step("cxs", "notes O creates in the restricted collection while it is cut off, pushed by the sweep when it is back, never reach M either", "sync", async () => {
  if (!coll) throw new Blocked("step c did not set up the restricted collection", "sync");
  const N = 5, ids: string[] = [];
  await partition("o", true);
  try {
    await sleep(5000);
    for (let i = 0; i < N; i++) ids.push(await create(dO, "text", `created while cut off, in the restricted collection ${i}`, coll));
    await sleep(5000);
    if ((await Promise.all(ids.map((i) => inCloud(i)))).some(Boolean)) throw new Error("a note reached the cloud while O was cut off (the cut did not hold)");
  } finally { await partition("o", false); }
  await until("every note and membership in the cloud", async () => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'member_of' and in_node = $1 and out_node in (${list(ids)})`, [coll]))[0].n) === N, 150000, 1000);
  const control = await create(dO, "text", "control after the cut: unfiled, open to everyone");
  await until("M receives the control note (sync is alive)", async () => has(dM, control), 90000);
  await sleep(20000);
  const arrived = (await Promise.all(ids.map((i) => has(dM, i)))).filter(Boolean).length;
  if (arrived) throw new Error(`${arrived} of ${N} notes pushed by the sweep reached M, which the collection excludes`);
  return `none of ${N} notes pushed after the cut reached M; the control note arrived`;
});

// A child note goes in with its parent link in one insert (the cloud's insert_node_with_parent), so nothing ever shows M the row without the
// restricted note above it. Sent as a plain row and linked by a second write, M received it in between (3 of 3 before the change).
const parentEdges = async (xs: string[]) => Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'has_child' and out_node in (${list(xs)})`))[0].n);
const childOf = async (d: Daemon, content: string, parentId: string) => (await d.client.call("node", "CreateNode", { nodeType: "text", content, parentId })).nodeId as string;
async function neverReachedM(ids: string[], what: string) {
  const control = await create(dO, "text", `control after the ${what}: unfiled, open to everyone`);
  await until("M receives the control note (sync is alive)", async () => has(dM, control), 90000);
  await sleep(20000);
  const arrived = (await Promise.all(ids.map((i) => has(dM, i)))).filter(Boolean).length;
  const readable = (await Promise.all(ids.map((i) => mCanRead(i)))).filter(Boolean).length;
  const edgesSeen = await edgesNaming(ids);
  if (readable || edgesSeen) throw new Error(`the cloud shows M ${readable} of the ${what} and ${edgesSeen} edge rows naming them`);
  if (arrived) throw new Error(`${arrived} of ${ids.length} ${what} reached M, which the collection excludes`);
  return `none of ${ids.length} ${what} reached M; M's session reads none of them and no edge row naming one; the control note arrived`;
}
await step("cxc", "child notes O writes under a note of the restricted collection after M was excluded never reach M (each goes in with its parent link, in one insert)", "sync", async () => {
  if (!rootIds.length) throw new Blocked("step cx did not create the restricted notes", "sync");
  const kids: string[] = [];
  for (let i = 0; i < 3; i++) kids.push(await childOf(dO, `child of a restricted note ${i}`, rootIds[i]));
  for (let i = 0; i < 2; i++) kids.push(await childOf(dO, `grandchild of a restricted note ${i}`, kids[0]));
  await until("every child and its parent link in the cloud", async () => (await parentEdges(kids)) === kids.length, 60000);
  return neverReachedM(kids, "child notes");
});

// The same, through the sweep: while O is cut off it creates a note in the restricted collection and a small tree under it; the connect-time
// sweep pushes the parent and its children together (a child waits for its parent within the sweep, it is never sent alone).
await step("cxcs", "a note and its children and grandchildren O creates in the restricted collection while it is cut off, pushed by the sweep when it is back, never reach M", "sync", async () => {
  if (!coll) throw new Blocked("step c did not set up the restricted collection", "sync");
  const tree: string[] = [];
  let top = "";
  await partition("o", true);
  try {
    await sleep(5000);
    top = await create(dO, "text", "made while cut off, in the restricted collection, with children", coll);
    for (let i = 0; i < 3; i++) tree.push(await childOf(dO, `child made while cut off ${i}`, top));
    for (let i = 0; i < 2; i++) tree.push(await childOf(dO, `grandchild made while cut off ${i}`, tree[i]));
    tree.push(await childOf(dO, "child of an earlier restricted note, made while cut off", rootIds[3] ?? rootIds[0]));
    await sleep(5000);
    if ((await Promise.all([top, ...tree].map((i) => inCloud(i)))).some(Boolean)) throw new Error("a note reached the cloud while O was cut off (the cut did not hold)");
  } finally { await partition("o", false); }
  await until("every note and parent link in the cloud", async () => (await inCloud(top)) && (await parentEdges(tree)) === tree.length, 150000, 1000);
  return neverReachedM([top, ...tree], "notes pushed by the sweep");
});

await step("d", "M's edge into the restricted collection and M's edge to a note inside it are refused by the cloud and the refusal is shown on M", "cloud+sync", async () => {
  if (!coll || !before) throw new Blocked("step c did not set up the restricted collection", "sync");
  mTask = await create(dM, "task", "M's own task");
  await until("M's task in the cloud", () => inCloud(mTask), 60000);
  // d1: a typed edge from M's task to a task inside the collection (M may no longer read or write that end)
  dM.markNow();
  await link(dM, mTask, "blocks", beforeTask);
  // d2: file M's own task into the restricted collection
  let d2 = "filed locally";
  await dM.client.call("node", "AddNodeToCollection", { nodeId: mTask, collectionId: coll }).catch((e: any) => { d2 = `refused locally (${String(e.message).slice(0, 80)})`; });
  const shown = await until("a refusal notice on M's status or conflicts", async () => {
    const s = dM.statuses.find((x, i) => i >= dM.mark && /not synced|refused|not allowed|access/i.test(String(x.detail)));
    return s ? `status: ${String(s.detail).slice(0, 160)}` : dM.conflicts.find((c) => c.cause === "RLS") ? "conflict notification cause RLS" : null;
  }, 120000, 1000).catch(() => null);
  const edges = await cloudEdges(mTask, beforeTask, "blocks");
  const member = Number((await q(`select count(*)::int n from ${SCHEMA}.relationships where relationship_type = 'member_of' and in_node = $1 and out_node = $2`, [coll, mTask]))[0].n);
  const attempts = (await writesOf("m", "relationships")).length;
  await sleep(20000);
  const attempts2 = (await writesOf("m", "relationships")).length;
  if (edges !== 0) throw new Error(`the cloud took M's typed edge into the restricted collection (${edges} row)`);
  if (member !== 0) throw new Error(`the cloud took M's membership edge into the restricted collection`);
  if (!shown) throw new Error("the cloud refused the edges but nothing was shown on M (no status notice, no RLS conflict notification)");
  if (attempts2 - attempts > 1) throw new Error(`M keeps retrying a refused edge (more than the one re-offer) (${attempts} -> ${attempts2} relationship writes in 20 s)`);
  return `cloud holds neither edge; M shows: ${shown}; ${attempts} relationship write attempts, at most one re-offer afterwards; d2 ${d2}`;
});
}

await main().catch((e) => { console.error("ERROR", e); results.push({ id: "-", step: "script", status: "FAIL", detail: String(e), owner: "rig" }); });
for (const d of [dO, dM]) await d.stop().catch(() => {});
console.log("\n" + table());
await pg.close?.();
const fails = results.filter((r) => r.status === "FAIL").length, blocked = results.filter((r) => r.status === "BLOCKED").length;
process.exit(fails ? 1 : blocked ? 3 : 0);
