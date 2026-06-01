#!/usr/bin/env bunx tsx
/**
 * Probe: does an authenticated user receive Realtime events for nodes they can SELECT?
 * Tests with a pre-existing node (already in collection) vs newly inserted.
 */
import { createClient, SupabaseClient } from "@supabase/supabase-js";

const url = process.env.SUPABASE_URL!;
const serviceKey = process.env.SUPABASE_SERVICE_KEY!;
const anonKey = process.env.SUPABASE_ANON_KEY!;
const SCHEMA = "test_tenant";
const COLLECTION_A = "aaaaaaaa-0000-0000-0000-000000000001";

function wait(ms: number) { return new Promise(r => setTimeout(r, ms)); }

async function main() {
  const admin = createClient(url, serviceKey, { db: { schema: SCHEMA }, auth: { persistSession: false } });

  // Create a test user
  const ts = Date.now();
  const email = `rls-probe-${ts}@example.com`;
  const { data: u, error: ue } = await admin.auth.admin.createUser({ email, password: "probe123", email_confirm: true });
  if (ue || !u.user) throw new Error(ue?.message);
  const userId = u.user.id;
  console.log(`Created user ${userId}`);

  // Grant access to Collection A
  await admin.from("collection_members").insert({ user_id: userId, collection_id: COLLECTION_A, permission: "read" });
  console.log("Granted Collection A access");

  // Sign in
  const client = createClient(url, anonKey, { db: { schema: SCHEMA }, auth: { persistSession: false } });
  const { data: sess, error: se } = await client.auth.signInWithPassword({ email, password: "probe123" });
  if (se || !sess.session) throw new Error(se?.message);
  await client.realtime.setAuth(sess.session.access_token);
  console.log(`Signed in, JWT set on realtime`);

  // Verify SELECT works (RLS should allow this)
  const { data: rows, error: re } = await client.from("nodes").select("id, content").limit(5);
  console.log(`SELECT via RLS: ${rows?.length ?? 0} rows, error: ${re?.message ?? "none"}`);

  // Subscribe to changes
  const events: string[] = [];
  const ch = client.channel("rls-probe");
  ch.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new as any)?.id ?? (p.old as any)?.id;
    console.log(`  [user] event: ${p.eventType} id=${id}`);
    events.push(id);
  });

  await new Promise<void>(res => ch.subscribe(s => {
    console.log(`  channel: ${s}`);
    if (s === "SUBSCRIBED" || s === "CHANNEL_ERROR" || s === "TIMED_OUT") res();
  }));
  await wait(500);

  // Test A: Update an EXISTING node in Collection A (should be accessible via RLS)
  const NODE_A1 = "bbbbbbbb-0000-0000-0000-000000000001";
  console.log(`\nTest A: UPDATE existing node ${NODE_A1} (in Collection A)...`);
  await admin.from("nodes").update({ content: `Node A1 probe ${ts}` }).eq("id", NODE_A1);
  await wait(3000);
  console.log(`Events received: ${events.length}`);

  // Test B: Insert new node directly into Collection A atomically via a transaction
  // (both insert + relationship in same statement via RPC)
  console.log(`\nTest B: INSERT new node (relationship added immediately after)...`);
  const { data: newNode } = await admin.from("nodes").insert({ node_type: "text", content: `probe-b-${ts}` }).select().single();
  // Add relationship immediately — but the INSERT event fires before this
  await admin.from("relationships").insert({ in_node: COLLECTION_A, out_node: newNode!.id, relationship_type: "member_of" });
  await wait(3000);
  const receivedNew = events.includes(newNode!.id);
  console.log(`New node event received: ${receivedNew}`);

  // Test C: Wait longer after the relationship is established, then update
  console.log(`\nTest C: UPDATE node after relationship is established...`);
  events.length = 0;
  await admin.from("nodes").update({ content: `probe-c-${ts}` }).eq("id", newNode!.id);
  await wait(3000);
  console.log(`Events after relationship established: ${events.length}`);

  // Cleanup
  await admin.from("relationships").delete().eq("out_node", newNode!.id);
  await admin.from("nodes").delete().eq("id", newNode!.id);
  await admin.from("nodes").update({ content: "Node A1" }).eq("id", NODE_A1);
  await admin.auth.admin.deleteUser(userId);
  await ch.unsubscribe();

  console.log("\nDone.");
  process.exit(0);
}

main().catch(e => { console.error(e); process.exit(1); });
