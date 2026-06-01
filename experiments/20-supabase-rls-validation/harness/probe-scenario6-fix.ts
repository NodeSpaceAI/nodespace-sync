#!/usr/bin/env bunx tsx
/**
 * Scenario 6 re-test: recursive RLS with auth.uid() passed as parameter.
 *
 * Tests whether moving auth.uid() out of the SECURITY DEFINER function body
 * and into the RLS policy expression fixes Realtime delivery for nested collections.
 *
 * Setup:
 *   Root Collection A (user is a member)
 *     └── Sub Collection A (has_child edge)
 *           └── Deep Node (member_of Sub Collection A)
 *
 * User A has collection_members grant on Root Collection A ONLY.
 * Expected: User A receives Realtime UPDATE event for Deep Node.
 */
import { createClient } from "@supabase/supabase-js";
import * as fs from "fs";
import * as path from "path";

const SUPABASE_URL = process.env.SUPABASE_URL!;
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY!;
const SUPABASE_SERVICE_KEY = process.env.SUPABASE_SERVICE_KEY!;

if (!SUPABASE_URL || !SUPABASE_ANON_KEY || !SUPABASE_SERVICE_KEY) {
  console.error("Missing required env vars");
  process.exit(1);
}

const SCHEMA = "test_tenant";
const COLLECTION_A = "aaaaaaaa-0000-0000-0000-000000000001";
const SUB_COLLECTION_A = "eeeeeeee-0000-0000-0000-000000000001";
const DEEP_NODE = "ffffffff-0000-0000-0000-000000000001";

const TS = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
const TRANSCRIPT_DIR = path.join(__dirname, "..", "transcripts");
fs.mkdirSync(TRANSCRIPT_DIR, { recursive: true });
const TRANSCRIPT_PATH = path.join(TRANSCRIPT_DIR, `scenario6-fix-${TS}.txt`);
const logStream = fs.createWriteStream(TRANSCRIPT_PATH);

function log(...args: unknown[]) {
  const line = args.map(String).join(" ");
  console.log(line);
  logStream.write(line + "\n");
}

function wait(ms: number) { return new Promise(r => setTimeout(r, ms)); }

async function main() {
  log(`# Scenario 6 fix probe — auth.uid() as parameter`);
  log(`# timestamp: ${new Date().toISOString()}`);
  log(`# transcript: ${TRANSCRIPT_PATH}`);
  log("");

  const admin = createClient(SUPABASE_URL, SUPABASE_SERVICE_KEY, {
    db: { schema: SCHEMA },
    auth: { persistSession: false },
  });

  // Verify the nested structure exists
  log("Verifying nested collection structure...");
  const { data: subColl } = await admin.from("nodes").select("id, content").eq("id", SUB_COLLECTION_A).single();
  const { data: deepNode } = await admin.from("nodes").select("id, content").eq("id", DEEP_NODE).single();
  const { data: hasChildEdge } = await admin.from("relationships")
    .select("id").eq("in_node", COLLECTION_A).eq("out_node", SUB_COLLECTION_A).eq("relationship_type", "has_child").single();
  const { data: memberOfEdge } = await admin.from("relationships")
    .select("id").eq("in_node", SUB_COLLECTION_A).eq("out_node", DEEP_NODE).eq("relationship_type", "member_of").single();

  log(`  Sub Collection A: ${subColl ? `found (${subColl.content})` : "MISSING"}`);
  log(`  Deep Node: ${deepNode ? `found (${deepNode.content})` : "MISSING"}`);
  log(`  has_child edge (Root→Sub): ${hasChildEdge ? "found" : "MISSING"}`);
  log(`  member_of edge (Sub→Deep): ${memberOfEdge ? "found" : "MISSING"}`);

  if (!subColl || !deepNode || !hasChildEdge || !memberOfEdge) {
    log("ERROR: Nested structure not found. Run 03-nested-collection-rls.sql first.");
    process.exit(1);
  }

  // Verify updated function signature
  log("\nVerifying function signature...");
  const { data: fnCheck, error: fnErr } = await admin.rpc("user_can_access_node", {
    node_id: DEEP_NODE,
    for_user_id: "00000000-0000-0000-0000-000000000000",
  });
  log(`  user_can_access_node(deep_node, null_user): ${fnErr ? `ERROR: ${fnErr.message}` : fnCheck}`);
  if (fnErr) {
    log("ERROR: Function signature mismatch — deploy updated function first.");
    process.exit(1);
  }

  // Create test user with grant on Root Collection A only
  const ts = Date.now();
  const email = `s6fix-${ts}@example.com`;
  const { data: u, error: ue } = await admin.auth.admin.createUser({
    email, password: "s6fix123", email_confirm: true,
  });
  if (ue || !u.user) throw new Error(`createUser failed: ${ue?.message}`);
  const userId = u.user.id;
  log(`\nCreated user ${userId}`);

  // Grant access to Root Collection A ONLY — no grant to Sub Collection A
  await admin.from("collection_members").insert({
    user_id: userId, collection_id: COLLECTION_A, permission: "read",
  });
  log(`Granted access to Root Collection A only (no direct grant to Sub Collection A)`);

  // Sign in
  const client = createClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
    db: { schema: SCHEMA }, auth: { persistSession: false },
  });
  const { data: sess, error: se } = await client.auth.signInWithPassword({ email, password: "s6fix123" });
  if (se || !sess.session) throw new Error(`signIn failed: ${se?.message}`);
  await client.realtime.setAuth(sess.session.access_token);
  log(`Signed in and set Realtime JWT`);

  // Verify SELECT access to deep node (tests the function in query context)
  log("\n── SELECT test ──");
  const { data: selectResult, error: selectErr } = await client.from("nodes")
    .select("id, content").eq("id", DEEP_NODE);
  log(`  SELECT deep node: ${selectResult?.length ?? 0} row(s), error: ${selectErr?.message ?? "none"}`);
  const selectPass = (selectResult?.length ?? 0) === 1;
  log(`  SELECT: ${selectPass ? "PASS ✅" : "FAIL ❌"}`);

  // Subscribe and wait for Realtime event
  log("\n── Realtime test ──");
  const events: string[] = [];
  const channel = client.channel("s6fix-channel");
  channel.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new as Record<string, unknown>)?.id as string;
    log(`  [user] event: ${p.eventType} id=${id}`);
    if (id === DEEP_NODE) events.push(p.eventType);
  });

  await new Promise<void>(res => channel.subscribe(s => {
    log(`  channel: ${s}`);
    if (s === "SUBSCRIBED") res();
  }));
  log("  Subscribed. Waiting 2s for connection to stabilise...");
  await wait(2000);

  // Touch the deep node
  log(`  Touching deep node ${DEEP_NODE}...`);
  const { error: touchErr } = await admin.from("nodes")
    .update({ content: "Deep Node (s6 fix probe)" }).eq("id", DEEP_NODE);
  if (touchErr) log(`  touch error: ${touchErr.message}`);

  log("  Waiting 5s for event delivery...");
  await wait(5000);

  const realtimePass = events.length >= 1;
  log(`\n── Results ──`);
  log(`  SELECT via recursive RLS: ${selectPass ? "PASS ✅" : "FAIL ❌"}`);
  log(`  Realtime event received: ${realtimePass ? "PASS ✅" : "FAIL ❌"} (${events.length} event(s))`);

  const pass = selectPass && realtimePass;
  log(`\nFINDING: Passing auth.uid() as parameter fixes nested Realtime delivery? ${pass ? "CONFIRMED ✅" : "NOT CONFIRMED ❌"}`);
  if (!realtimePass) {
    log("NOTE: Realtime still blocked. The auth.uid()-as-parameter approach does not fix the issue.");
    log("The WAL replication context may not evaluate auth.uid() in the policy expression either.");
  }

  // Reset deep node and cleanup
  await admin.from("nodes").update({ content: "Deep Node in Sub Collection A" }).eq("id", DEEP_NODE);
  await admin.auth.admin.deleteUser(userId);
  await channel.unsubscribe();

  logStream.end();
  log(`\nTranscript: ${TRANSCRIPT_PATH}`);
  process.exit(pass ? 0 : 1);
}

main().catch(e => { console.error(e); process.exit(1); });
