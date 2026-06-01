#!/usr/bin/env bunx tsx
/**
 * Raw Realtime probe — subscribes as service role (bypasses RLS) to check
 * whether events flow at all from test_tenant.nodes.
 */
import { createClient } from "@supabase/supabase-js";

const url = process.env.SUPABASE_URL!;
const serviceKey = process.env.SUPABASE_SERVICE_KEY!;
const anonKey = process.env.SUPABASE_ANON_KEY!;

const SCHEMA = "test_tenant";

async function wait(ms: number) { return new Promise(r => setTimeout(r, ms)); }

async function main() {
  // Test 1: service role subscription (no RLS applied)
  console.log("=== Test 1: Service role subscription (no RLS) ===");
  const admin = createClient(url, serviceKey, { db: { schema: SCHEMA }, auth: { persistSession: false } });

  let adminEvents = 0;
  const ch1 = admin.channel("probe-admin");
  ch1.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    console.log(`  [admin] event: ${p.eventType} id=${(p.new as any)?.id ?? (p.old as any)?.id}`);
    adminEvents++;
  });

  await new Promise<void>(res => ch1.subscribe(status => {
    console.log(`  channel status: ${status}`);
    if (status === "SUBSCRIBED") res();
    if (status === "CHANNEL_ERROR" || status === "TIMED_OUT") { console.log("  ERROR subscribing"); res(); }
  }));

  await wait(1000);

  // Insert a node as admin
  const { data, error } = await admin.from("nodes").insert({ node_type: "text", content: "probe event" }).select().single();
  if (error) { console.log("  Insert error:", error.message); }
  else console.log(`  Inserted node ${data.id}. Waiting 4s...`);

  await wait(4000);
  console.log(`  Admin events received: ${adminEvents}`);

  // Cleanup
  if (data?.id) await admin.from("nodes").delete().eq("id", data.id);
  await ch1.unsubscribe();

  // Test 2: anon subscription with service key JWT (RLS as service_role bypasses policies)
  console.log("\n=== Test 2: Anon client, no auth (public access) ===");
  const anon = createClient(url, anonKey, { db: { schema: SCHEMA }, auth: { persistSession: false } });
  let anonEvents = 0;
  const ch2 = anon.channel("probe-anon");
  ch2.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    console.log(`  [anon] event: ${p.eventType}`);
    anonEvents++;
  });
  await new Promise<void>(res => ch2.subscribe(status => {
    console.log(`  anon channel status: ${status}`);
    if (status === "SUBSCRIBED" || status === "CHANNEL_ERROR" || status === "TIMED_OUT") res();
  }));
  await wait(1000);

  const { data: d2 } = await admin.from("nodes").insert({ node_type: "text", content: "probe anon event" }).select().single();
  console.log(`  Inserted node ${d2?.id}. Waiting 4s...`);
  await wait(4000);
  console.log(`  Anon events received: ${anonEvents}`);
  if (d2?.id) await admin.from("nodes").delete().eq("id", d2.id);
  await ch2.unsubscribe();

  console.log("\nDone.");
  process.exit(0);
}

main().catch(e => { console.error(e); process.exit(1); });
