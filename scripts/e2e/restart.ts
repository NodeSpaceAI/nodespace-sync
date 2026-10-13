// restart.ts: an idle restart is cheap and idempotent (issues #734 and #735).
//   bun restart.ts <sync-repo-dir> <nodespaced-binary>
// O and M share a workspace of N parents with children; both are fully synced and idle. M is stopped and
// started again (same home) and signs in again, with no edit anywhere. Asserts: the cloud's node and
// relationship sequence numbers do not move, O applies no remote change, and neither device's conflict
// journal gains a record. Exit code: 0 pass, 1 fail.
import { Daemon, env, pg, q, sleep, until } from "./lib.ts";
import { $ } from "bun";
import { existsSync, readdirSync, readFileSync } from "node:fs";

const [syncRepo, bin] = [process.argv[2], process.argv[3]];
if (!syncRepo || !bin) { console.error("usage: bun restart.ts <sync-repo-dir> <nodespaced-binary>"); process.exit(2); }
const SCHEMA = process.env.E2E_TENANT ?? "tenant_wsa";
const PARENTS = Number(process.env.RESTART_PARENTS ?? 30), CHILDREN = Number(process.env.RESTART_CHILDREN ?? 6);
const O = { id: "00000000-0000-4000-8000-0000000000a1", email: "o@example.test" };
const M = { id: "00000000-0000-4000-8000-0000000000b1", email: "m@example.test" };
const dO = new Daemon("o", syncRepo, bin), dM = new Daemon("m", syncRepo, bin);
const fails: string[] = [];
const check = (ok: boolean, what: string) => { console.log(`${ok ? "PASS" : "FAIL"}  ${what}`); if (!ok) fails.push(what); };
const journal = (d: Daemon) => {
  const dir = `${d.home}/.nodespace`; if (!existsSync(dir)) return [] as string[];
  return readdirSync(dir).filter((f) => f.startsWith("conflict-journal")).flatMap((f) => readFileSync(`${dir}/${f}`, "utf8").split("\n").filter(Boolean));
};
const seqs = async () => {
  const [n] = await q(`select coalesce(max(sync_seq),0)::bigint a, count(*)::int c from ${SCHEMA}.nodes`);
  const [r] = await q(`select coalesce(max(sync_seq),0)::bigint a from ${SCHEMA}.relationships`);
  return { nodes: Number(n.a), rels: Number(r.a), count: n.c as number };
};
const logCount = async (d: Daemon, pat: string) => (await Bun.file(d.log).text()).split("\n").filter((l) => l.includes(pat)).length;
async function signInAndSettle(d: Daemon, who: typeof M, confirm: boolean) {
  const b = await d.signIn(who);
  if (b.final !== "callback") throw new Error("browser did not reach the app");
  const s = await until("signed in", async () => d.statuses.find((x, i) => i >= d.mark && ["AWAITING_FIRST_SYNC_CONFIRMATION", "CONNECTED", "SYNCING", "ERROR"].includes(x.state)), 90000);
  if (s.state === "ERROR") throw new Error("daemon ERROR: " + s.detail);
  if (s.state === "AWAITING_FIRST_SYNC_CONFIRMATION") { if (!confirm) throw new Error("unexpected first-sync prompt on a re-sign-in"); d.markNow(); await d.client.call("sync", "ConfirmFirstSync"); }
}
const quiet = async (what: string) => { // the cloud sequence counters stop moving
  let last = JSON.stringify(await seqs()), same = 0;
  for (let i = 0; i < 120 && same < 6; i++) { await sleep(2500); const now = JSON.stringify(await seqs()); same = now === last ? same + 1 : 0; last = now; }
  console.log(`quiet (${what}): ${last}`);
};

try {
  await $`RESET=1 ${import.meta.dir}/provision.sh ${SCHEMA} ${O.id} "Restart check"`.quiet();
  await dO.start(); await signInAndSettle(dO, O, true);
  await dO.client.call("sync", "AddPerson", { email: M.email, role: "member" });
  await dM.start(); await signInAndSettle(dM, M, true);
  // O writes a tree: PARENTS roots with CHILDREN children each, then edits every third child.
  const kids: string[] = [];
  for (let p = 0; p < PARENTS; p++) {
    const par = await dO.client.call("node", "CreateNode", { nodeType: "text", content: `parent ${p}` });
    for (let c = 0; c < CHILDREN; c++) kids.push((await dO.client.call("node", "CreateNode", { nodeType: "text", content: `child ${p}.${c} text with *markdown* and [link](https://example.test/${c})`, parentId: par.nodeId })).nodeId);
  }
  const total = PARENTS * (1 + CHILDREN);
  await until(`M holds ${total} notes`, async () => { const [n] = await q(`select count(*)::int c from ${SCHEMA}.nodes`); return n.c >= total ? n : null; }, 180000);
  await until("M has pulled the tree", async () => (await dM.client.call("node", "GetNode", { nodeId: kids.at(-1) }).catch(() => null))?.nodeData, 180000);
  for (let i = 0; i < kids.length; i += 3) await dO.client.call("node", "UpdateNode", { nodeId: kids[i], content: `edited child ${i}` });
  await sleep(10000); await quiet("before restart");
  const before = await seqs(), appliedO = await logCount(dO, "applied remote change"), jO = journal(dO).length, jM = journal(dM).length;
  console.log(`before: ${JSON.stringify(before)}, O applied=${appliedO}, journals O=${jO} M=${jM}`);

  await dM.stop(); await dM.start(true); await signInAndSettle(dM, M, false);
  await sleep(45000); await quiet("after restart");
  const after = await seqs(), appliedO2 = await logCount(dO, "applied remote change");
  const sweep = (await Bun.file(dM.log).text()).split("\n").filter((l) => l.includes("unsynced push sweep: complete")).at(-1) ?? "(no sweep line)";
  console.log(`after:  ${JSON.stringify(after)}, O applied=${appliedO2}\nM sweep: ${sweep}`);
  check(after.nodes === before.nodes, `restart pushes no node (cloud node sync_seq ${before.nodes} -> ${after.nodes})`);
  check(after.rels === before.rels, `restart pushes no edge (cloud relationship sync_seq ${before.rels} -> ${after.rels})`);
  check(sweep === "(no sweep line)" || (/pushed=0 /.test(sweep) && /reconcile_pushed=0 /.test(sweep)), `the connect sweep writes no node (${sweep.replace(/^.*complete /, "")})`);
  check(appliedO2 === appliedO, `the peer applies nothing (${appliedO} -> ${appliedO2})`);
  check(journal(dM).length === jM, `M's conflict journal gains nothing (${jM} -> ${journal(dM).length})`);
  check(journal(dO).length === jO, `O's conflict journal gains nothing (${jO} -> ${journal(dO).length})`);
  // Rows a pull landed one version above the cloud's meet the cloud's next edit on a version tie; that edit
  // replaces the cloud's own previous text, which is not an edit of M's: nothing is set aside (#735).
  for (const id of kids) await dO.client.call("node", "UpdateNode", { nodeId: id, content: `second edit of ${id}` });
  await sleep(15000); await quiet("after O's second round of edits");
  check(journal(dM).length === jM, `M's conflict journal stays empty after O edits the same notes again (${journal(dM).length})`);
  const c = await dM.client.call("node", "GetNode", { nodeId: kids[0] });
  check(c.nodeData?.content === `second edit of ${kids[0]}`, "M holds O's latest edit");
} catch (e) { console.error("ERROR", e); fails.push(String(e)); }
finally { for (const d of [dO, dM]) await d.stop().catch(() => {}); await pg.close?.(); }
process.exit(fails.length ? 1 : 0);
