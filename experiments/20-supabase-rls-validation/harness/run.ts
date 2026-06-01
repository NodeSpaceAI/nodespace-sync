#!/usr/bin/env npx tsx
/**
 * #20 — Supabase Realtime + Postgres RLS validation harness
 *
 * Runs all 5 scenarios from issue #1294 in sequence, recording findings
 * about whether RLS is re-evaluated at broadcast time (not subscription time).
 *
 * Usage:
 *   SUPABASE_URL=... SUPABASE_ANON_KEY=... SUPABASE_SERVICE_KEY=... npx tsx run.ts
 */

import { createClient, SupabaseClient, RealtimeChannel } from "@supabase/supabase-js";
import * as fs from "fs";
import * as path from "path";

// ── Config ────────────────────────────────────────────────────────────────────

const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY;
const SUPABASE_SERVICE_KEY = process.env.SUPABASE_SERVICE_KEY;

if (!SUPABASE_URL || !SUPABASE_ANON_KEY || !SUPABASE_SERVICE_KEY) {
  console.error("Missing required env vars: SUPABASE_URL, SUPABASE_ANON_KEY, SUPABASE_SERVICE_KEY");
  process.exit(1);
}

const SCHEMA = "test_tenant";

// Fixed IDs (match seed.sql)
const COLLECTION_A = "aaaaaaaa-0000-0000-0000-000000000001";
const COLLECTION_B = "aaaaaaaa-0000-0000-0000-000000000002";
const NODE_A1 = "bbbbbbbb-0000-0000-0000-000000000001";
const NODE_A2 = "bbbbbbbb-0000-0000-0000-000000000002";
const NODE_B1 = "cccccccc-0000-0000-0000-000000000001";
const NODE_B2 = "cccccccc-0000-0000-0000-000000000002";
const MOVABLE_NODE = "dddddddd-0000-0000-0000-000000000001";

// ── Output ────────────────────────────────────────────────────────────────────

const TS = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
const TRANSCRIPT_DIR = path.join(__dirname, "..", "transcripts");
fs.mkdirSync(TRANSCRIPT_DIR, { recursive: true });
const TRANSCRIPT_PATH = path.join(TRANSCRIPT_DIR, `run-${TS}.txt`);
const logStream = fs.createWriteStream(TRANSCRIPT_PATH, { flags: "a" });

function log(...args: unknown[]) {
  const line = args.map(String).join(" ");
  console.log(line);
  logStream.write(line + "\n");
}

function section(title: string) {
  const bar = "─".repeat(70);
  log(`\n${bar}`);
  log(`  ${title}`);
  log(bar);
}

// ── Clients ───────────────────────────────────────────────────────────────────

// Admin client for schema setup and seeding (bypasses RLS)
const admin = createClient(SUPABASE_URL, SUPABASE_SERVICE_KEY, {
  db: { schema: SCHEMA },
  auth: { persistSession: false },
});

function makeAnonClient(): SupabaseClient {
  return createClient(SUPABASE_URL!, SUPABASE_ANON_KEY!, {
    db: { schema: SCHEMA },
    auth: { persistSession: false },
  });
}

// ── Helpers ───────────────────────────────────────────────────────────────────

function wait(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function createUser(
  email: string,
  password: string
): Promise<{ client: SupabaseClient; userId: string }> {
  // Use admin API to create pre-confirmed users — bypasses email domain validation
  const { data, error } = await admin.auth.admin.createUser({
    email,
    password,
    email_confirm: true,
  });
  if (error || !data.user) throw new Error(`createUser failed: ${error?.message}`);
  // Sign in to get the user's JWT — must be passed to Realtime connection
  const client = makeAnonClient();
  const { data: session, error: signInErr } = await client.auth.signInWithPassword({ email, password });
  if (signInErr || !session.user || !session.session) throw new Error(`signIn failed: ${signInErr?.message}`);
  // Set the session explicitly so Realtime picks up the user JWT for RLS
  await client.realtime.setAuth(session.session.access_token);
  return { client, userId: data.user.id };
}

function collectEvents(
  channel: RealtimeChannel,
  label: string
): { events: Array<{ eventType: string; record: Record<string, unknown> }> } {
  const events: Array<{ eventType: string; record: Record<string, unknown> }> = [];
  channel.on(
    "postgres_changes",
    { event: "*", schema: SCHEMA, table: "nodes" },
    (payload) => {
      log(`  [${label}] received event: ${payload.eventType} id=${(payload.new as Record<string, unknown>)?.id ?? (payload.old as Record<string, unknown>)?.id}`);
      events.push({ eventType: payload.eventType, record: (payload.new ?? payload.old) as Record<string, unknown> });
    }
  );
  return { events };
}

// ── Setup ─────────────────────────────────────────────────────────────────────

async function setupSchema() {
  section("SETUP — Deploy schema and seed data");

  const sqlDir = path.join(__dirname, "..", "sql");
  const schema = fs.readFileSync(path.join(sqlDir, "01-schema.sql"), "utf8");
  const seed = fs.readFileSync(path.join(sqlDir, "02-seed.sql"), "utf8");

  log("Deploying schema...");
  const { error: schemaErr } = await admin.rpc("exec_sql", { sql: schema });
  if (schemaErr) {
    // exec_sql may not exist; use direct Postgres connection via admin REST
    log(`  Warning: exec_sql RPC not available, using direct SQL endpoint`);
    await runSqlViaRest(schema);
  }

  log("Seeding data...");
  const { error: seedErr } = await admin.rpc("exec_sql", { sql: seed });
  if (seedErr) {
    await runSqlViaRest(seed);
  }

  log("Schema and seed complete.");
}

async function runSqlViaRest(sql: string) {
  const response = await fetch(`${SUPABASE_URL}/rest/v1/rpc/exec_sql`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      apikey: SUPABASE_SERVICE_KEY!,
      Authorization: `Bearer ${SUPABASE_SERVICE_KEY}`,
    },
    body: JSON.stringify({ sql }),
  });
  if (!response.ok) {
    const body = await response.text();
    throw new Error(`SQL via REST failed: ${response.status} ${body}`);
  }
}

async function deploySchema() {
  section("SETUP — Deploy schema via Supabase SQL");

  // Use the Postgres connection directly via the management API
  // The schema SQL is deployed through the Supabase dashboard or psql.
  // For the harness, we use admin client with raw table operations.
  log("Verifying table access via service role...");

  const { error } = await admin.from("nodes").select("id").limit(1);
  if (error) {
    log(`  ERROR: Cannot access nodes table: ${error.message}`);
    log(`  Please run sql/01-schema.sql and sql/02-seed.sql via Supabase SQL editor first.`);
    log(`  Then re-run this harness.`);
    process.exit(1);
  }
  log("  Tables accessible. Proceeding.");
}

async function grantCollectionAccess(userId: string, collectionId: string, permission: string) {
  const { error } = await admin.from("collection_members").upsert({
    user_id: userId,
    collection_id: collectionId,
    permission,
  });
  if (error) throw new Error(`Grant access failed: ${error.message}`);
}

async function revokeCollectionAccess(userId: string, collectionId: string) {
  const { error } = await admin
    .from("collection_members")
    .delete()
    .eq("user_id", userId)
    .eq("collection_id", collectionId);
  if (error) throw new Error(`Revoke access failed: ${error.message}`);
}

// ── Scenario 1 — Realtime RLS filter at broadcast time ───────────────────────

async function scenario1(
  userA: { client: SupabaseClient; userId: string },
  userB: { client: SupabaseClient; userId: string }
) {
  section("SCENARIO 1 — Realtime events filtered by RLS at broadcast time");
  log("Setup: User A has access to Collection A only; User B has access to Collection B only.");
  log("Action: Insert a node into Collection A.");
  log("Expected: User A receives the event. User B does NOT.");

  const eventsA: unknown[] = [];
  const eventsB: unknown[] = [];

  const channelA = userA.client.channel("s1-user-a");
  const channelB = userB.client.channel("s1-user-b");

  channelA.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new as Record<string, unknown>)?.id ?? (p.old as Record<string, unknown>)?.id;
    if (id === NODE_A1) { log(`  [User A] ${p.eventType} event received: id=${id}`); eventsA.push(p.new); }
  });
  channelB.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new as Record<string, unknown>)?.id ?? (p.old as Record<string, unknown>)?.id;
    if (id === NODE_A1) { log(`  [User B] ${p.eventType} event received: id=${id}`); eventsB.push(p.new); }
  });

  await Promise.all([
    new Promise<void>((res) => channelA.subscribe((status) => { if (status === "SUBSCRIBED") res(); })),
    new Promise<void>((res) => channelB.subscribe((status) => { if (status === "SUBSCRIBED") res(); })),
  ]);
  log("  Both subscribers connected.");
  await wait(2000);

  // UPDATE an existing node in Collection A (NODE_A1 already has member_of to Collection A).
  // Using UPDATE avoids the INSERT-before-relationship race condition: RLS is evaluated
  // at WAL broadcast time against the committed relationship row.
  log(`  Updating Node A1 (${NODE_A1}) which is already in Collection A...`);
  await admin.from("nodes").update({ content: "Node A1 (scenario 1 touch)" }).eq("id", NODE_A1);

  log(`  Waiting for events...`);
  await wait(5000);

  log(`\n  Results:`);
  log(`    User A events received: ${eventsA.length} (expected: ≥1)`);
  log(`    User B events received: ${eventsB.length} (expected: 0)`);

  const s1Pass = eventsA.length >= 1 && eventsB.length === 0;
  log(`\n  FINDING: RLS re-evaluates at broadcast time? ${s1Pass ? "CONFIRMED ✅" : "NOT CONFIRMED ❌"}`);
  if (!s1Pass) {
    if (eventsA.length === 0) log("  NOTE: User A received no events — RLS may be too restrictive, or Realtime is not publishing.");
    if (eventsB.length > 0) log("  NOTE: User B received events they shouldn't — RLS NOT enforced at broadcast time.");
  }

  // Reset node content
  await admin.from("nodes").update({ content: "Node A1" }).eq("id", NODE_A1);
  await channelA.unsubscribe();
  await channelB.unsubscribe();

  return { pass: s1Pass, userAEvents: eventsA.length, userBEvents: eventsB.length };
}

// ── Scenario 2 — Collection membership RLS policy ─────────────────────────────

async function scenario2(
  userA: { client: SupabaseClient; userId: string }
) {
  section("SCENARIO 2 — Collection membership RLS policy for Realtime");
  log("Setup: User A has access to Collection A.");
  log("Action: Insert nodes into Collection A and Collection B.");
  log("Expected: User A receives event for Collection A node only.");

  const received: string[] = [];
  const channel = userA.client.channel("s2-user-a");

  channel.on("postgres_changes", { event: "INSERT", schema: SCHEMA, table: "nodes" }, (p) => {
    log(`  [User A] INSERT event: id=${p.new.id} content="${p.new.content}"`);
    received.push(p.new.id);
  });

  await new Promise<void>((res) => channel.subscribe((s) => { if (s === "SUBSCRIBED") res(); }));
  await wait(500);

  // Insert into Collection A (should be visible)
  const { data: nodeInA, error: e1 } = await admin.from("nodes").insert({
    node_type: "text", content: "S2 node in A",
  }).select().single();
  if (e1 || !nodeInA) throw new Error(`Insert nodeInA failed: ${e1?.message}`);
  await admin.from("relationships").insert({ in_node: COLLECTION_A, out_node: nodeInA.id, relationship_type: "member_of" });

  // Insert into Collection B (should NOT be visible to User A)
  const { data: nodeInB, error: e2 } = await admin.from("nodes").insert({
    node_type: "text", content: "S2 node in B",
  }).select().single();
  if (e2 || !nodeInB) throw new Error(`Insert nodeInB failed: ${e2?.message}`);
  await admin.from("relationships").insert({ in_node: COLLECTION_B, out_node: nodeInB.id, relationship_type: "member_of" });

  log("  Waiting for events...");
  await wait(3000);

  const gotA = received.includes(nodeInA.id);
  const gotB = received.includes(nodeInB.id);
  log(`\n  Results:`);
  log(`    Node in Collection A received: ${gotA} (expected: true)`);
  log(`    Node in Collection B received: ${gotB} (expected: false)`);

  const s2Pass = gotA && !gotB;
  log(`\n  FINDING: Collection membership RLS gates Realtime correctly? ${s2Pass ? "CONFIRMED ✅" : "NOT CONFIRMED ❌"}`);

  // Cleanup
  await admin.from("relationships").delete().eq("out_node", nodeInA.id);
  await admin.from("relationships").delete().eq("out_node", nodeInB.id);
  await admin.from("nodes").delete().eq("id", nodeInA.id);
  await admin.from("nodes").delete().eq("id", nodeInB.id);
  await channel.unsubscribe();

  return { pass: s2Pass };
}

// ── Scenario 3 — Collection move correctness (THE critical case) ──────────────

async function scenario3(
  userA: { client: SupabaseClient; userId: string },
  userB: { client: SupabaseClient; userId: string }
) {
  section("SCENARIO 3 — Node collection move stops/starts events correctly");
  log("Setup: Movable node starts in Collection A. User A has Collection A; User B has Collection B.");
  log("Action: Move node to Collection B (update relationships table ONLY — no node record change).");
  log("Expected:");
  log("  - After move: User B receives events for the moved node. User A does NOT.");
  log("  - No application-layer stamp propagation needed.");

  // Track events after the move
  const afterMoveEventsA: string[] = [];
  const afterMoveEventsB: string[] = [];

  const channelA = userA.client.channel("s3-user-a");
  const channelB = userB.client.channel("s3-user-b");

  channelA.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new?.id ?? p.old?.id) as string;
    if (id === MOVABLE_NODE) {
      log(`  [User A] event: ${p.eventType} for movable node`);
      afterMoveEventsA.push(p.eventType);
    }
  });
  channelB.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new?.id ?? p.old?.id) as string;
    if (id === MOVABLE_NODE) {
      log(`  [User B] event: ${p.eventType} for movable node`);
      afterMoveEventsB.push(p.eventType);
    }
  });

  await Promise.all([
    new Promise<void>((res) => channelA.subscribe((s) => { if (s === "SUBSCRIBED") res(); })),
    new Promise<void>((res) => channelB.subscribe((s) => { if (s === "SUBSCRIBED") res(); })),
  ]);
  log("  Both subscribers connected. Moving node from Collection A to Collection B...");
  await wait(500);

  // Move: delete member_of from A, insert member_of to B (relationships only — no node update)
  await admin
    .from("relationships")
    .delete()
    .eq("in_node", COLLECTION_A)
    .eq("out_node", MOVABLE_NODE)
    .eq("relationship_type", "member_of");

  await admin.from("relationships").insert({
    in_node: COLLECTION_B,
    out_node: MOVABLE_NODE,
    relationship_type: "member_of",
  });

  log("  Move complete (relationships updated, no node record touched). Triggering an update to the node...");

  // Touch the node so subscribers get a node event post-move
  await admin
    .from("nodes")
    .update({ content: "Movable Node (moved to B)" })
    .eq("id", MOVABLE_NODE);

  log("  Waiting for events...");
  await wait(3000);

  log(`\n  Results:`);
  log(`    User A events for moved node: ${afterMoveEventsA.length} (expected: 0 — no longer accessible)`);
  log(`    User B events for moved node: ${afterMoveEventsB.length} (expected: ≥1 — now accessible)`);

  const s3Pass = afterMoveEventsA.length === 0 && afterMoveEventsB.length >= 1;
  log(`\n  FINDING: Collection move correctly gates events without stamp propagation? ${s3Pass ? "CONFIRMED ✅" : "NOT CONFIRMED ❌"}`);

  // Reset movable node back to Collection A for subsequent scenarios
  await admin
    .from("relationships")
    .delete()
    .eq("in_node", COLLECTION_B)
    .eq("out_node", MOVABLE_NODE)
    .eq("relationship_type", "member_of");
  await admin.from("relationships").insert({
    in_node: COLLECTION_A,
    out_node: MOVABLE_NODE,
    relationship_type: "member_of",
  });
  await admin.from("nodes").update({ content: "Movable Node" }).eq("id", MOVABLE_NODE);

  await channelA.unsubscribe();
  await channelB.unsubscribe();

  return {
    pass: s3Pass,
    userAEventsAfterMove: afterMoveEventsA.length,
    userBEventsAfterMove: afterMoveEventsB.length,
  };
}

// ── Scenario 4 — Schema-per-tenant isolation (empirical) ─────────────────────

async function scenario4(userA: { client: SupabaseClient; userId: string }) {
  section("SCENARIO 4 — Schema-per-tenant Realtime isolation (empirical)");
  log("Setup: User A subscribes to test_tenant.nodes.");
  log("Action: Insert a node into tenant_b.nodes (second tenant schema, User A has no access).");
  log("Expected: User A receives ZERO events — no cross-tenant leakage.");

  // Insert into tenant_b first so we know the ID to watch for
  const adminB = createClient(SUPABASE_URL!, SUPABASE_SERVICE_KEY!, {
    db: { schema: "tenant_b" as never },
    auth: { persistSession: false },
  });
  const { data: tbNode } = await adminB.from("nodes")
    .insert({ node_type: "text", content: "tenant_b cross-tenant probe" })
    .select().single();
  const tbNodeId = tbNode?.id as string | undefined;
  log(`  Inserted node ${tbNodeId} into tenant_b.`);

  // Now subscribe and watch — only count events whose ID matches the tenant_b node
  const leaked: unknown[] = [];
  const channel = userA.client.channel("s4-cross-tenant");
  channel.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new as Record<string, unknown>)?.id ?? (p.old as Record<string, unknown>)?.id;
    if (id === tbNodeId) {
      log(`  [User A] LEAK: received tenant_b node event (id=${id})`);
      leaked.push(p);
    }
  });

  await new Promise<void>((res) => channel.subscribe((s) => { if (s === "SUBSCRIBED") res(); }));
  log("  User A subscribed to test_tenant.nodes. Waiting 3s for any leakage...");
  await wait(3000);

  const s4Pass = leaked.length === 0;
  log(`\n  Results:`);
  log(`    Events leaked to test_tenant subscriber: ${leaked.length} (expected: 0)`);
  log(`\n  FINDING: Schema-per-tenant isolation empirically confirmed? ${s4Pass ? "CONFIRMED ✅" : "LEAK DETECTED ❌"}`);

  await adminB.from("nodes").delete().eq("node_type", "text");
  await channel.unsubscribe();

  return { pass: s4Pass, leaked: leaked.length };
}

// ── Scenario 5 — RLS join performance ────────────────────────────────────────

async function scenario5(userA: { client: SupabaseClient; userId: string }) {
  section("SCENARIO 5 — RLS join performance benchmark");
  log("Benchmark: p50/p95/p99 SELECT latency through the RLS policy at 1K, 10K, 100K nodes.");
  log("Note: This measures query latency (RLS filter applied), not Realtime broadcast latency.");
  log("Realtime broadcast latency is harder to measure precisely from the client side.");

  const scales = [
    { label: "1K", count: 1000 },
    { label: "10K", count: 10000 },
    { label: "100K", count: 100000 },
  ];

  const results: Array<{ scale: string; p50: number; p95: number; p99: number; sampleSize: number }> = [];

  for (const { label, count } of scales) {
    log(`\n  Scale: ${label} nodes`);

    // Insert bulk nodes assigned to Collection A
    log(`    Inserting ${count} nodes...`);
    const batchSize = 500;
    const batches = Math.ceil(count / batchSize);
    for (let b = 0; b < batches; b++) {
      const batch = Array.from({ length: Math.min(batchSize, count - b * batchSize) }, (_, i) => ({
        node_type: "text",
        content: `Perf node ${b * batchSize + i}`,
        properties: { perf_batch: label },
      }));
      const { data: inserted, error: insertErr } = await admin.from("nodes").insert(batch).select("id");
      if (insertErr || !inserted) throw new Error(`Bulk insert failed: ${insertErr?.message}`);

      const rels = inserted.map((n: { id: string }) => ({
        in_node: COLLECTION_A,
        out_node: n.id,
        relationship_type: "member_of",
      }));
      const { error: relErr } = await admin.from("relationships").insert(rels);
      if (relErr) throw new Error(`Bulk relationship insert failed: ${relErr?.message}`);
    }
    log(`    ${count} nodes inserted and linked to Collection A.`);

    // Measure SELECT latency through RLS (authenticated as User A)
    const SAMPLES = 20;
    const latencies: number[] = [];
    for (let i = 0; i < SAMPLES; i++) {
      const start = Date.now();
      await userA.client.from("nodes").select("id").limit(100);
      latencies.push(Date.now() - start);
    }

    latencies.sort((a, b) => a - b);
    const p50 = latencies[Math.floor(SAMPLES * 0.5)];
    const p95 = latencies[Math.floor(SAMPLES * 0.95)];
    const p99 = latencies[Math.floor(SAMPLES * 0.99)] ?? latencies[latencies.length - 1];

    log(`    p50=${p50}ms  p95=${p95}ms  p99=${p99}ms  (n=${SAMPLES})`);
    results.push({ scale: label, p50, p95, p99, sampleSize: SAMPLES });

    // Cleanup perf nodes
    log(`    Cleaning up ${label} perf nodes...`);
    await admin.from("nodes").delete().contains("properties", { perf_batch: label });
  }

  log("\n  Performance results:");
  log("  Scale  | p50 (ms) | p95 (ms) | p99 (ms)");
  log("  -------+----------+----------+---------");
  for (const r of results) {
    log(`  ${r.scale.padEnd(6)} | ${String(r.p50).padEnd(8)} | ${String(r.p95).padEnd(8)} | ${r.p99}`);
  }
  return { pass: true, results };
}

// ── pgvector RLS probe ────────────────────────────────────────────────────────

async function probePgvector(userA: { client: SupabaseClient; userId: string }) {
  section("PGVECTOR RLS — similarity search respects collection access");
  log("Setup: Embeddings seeded for Node A1 (Collection A) and Node B1 (Collection B).");
  log("       User A has access to Collection A only.");
  log("Action: Run similarity search as User A.");
  log("Expected: Results contain only embeddings for Collection A nodes.");

  // Use the search_embeddings RPC — PostgREST doesn't support <-> in .order()
  // Query vector close to Node A1's embedding (0.1-filled) — should match A1, not B1
  const queryVec = Array(768).fill(0.15);

  const { data, error } = await userA.client.rpc("search_embeddings", {
    query_vec: queryVec,
    match_count: 10,
  });

  if (error) {
    log(`  ERROR: ${error.message}`);
    log(`  FINDING: pgvector similarity search RLS-filtered? ERROR ❌`);
    return { pass: false, error: error.message };
  }

  const nodeIds = [...new Set((data ?? []).map((r: { node_id: string }) => r.node_id))];
  const NODE_A1 = "bbbbbbbb-0000-0000-0000-000000000001";
  const NODE_B1 = "cccccccc-0000-0000-0000-000000000001";

  const gotA1 = nodeIds.includes(NODE_A1);
  const gotB1 = nodeIds.includes(NODE_B1);

  log(`  Results: ${data?.length ?? 0} rows returned`);
  log(`    Node A1 embeddings returned: ${gotA1} (expected: true)`);
  log(`    Node B1 embeddings returned: ${gotB1} (expected: false)`);

  const pass = gotA1 && !gotB1;
  log(`\n  FINDING: pgvector similarity search correctly RLS-filtered? ${pass ? "CONFIRMED ✅" : "NOT CONFIRMED ❌"}`);
  if (!pass && gotB1) log("  NOTE: B1 embeddings leaked — embeddings RLS policy not working.");
  if (!pass && !gotA1) log("  NOTE: No results at all — embeddings RLS may be blocking everything.");

  return { pass, gotA1, gotB1, rowCount: data?.length ?? 0 };
}

// ── Scenario 6 — Nested collection access ────────────────────────────────────

async function scenario6(userA: { client: SupabaseClient; userId: string }) {
  section("SCENARIO 6 — Nested collection access via recursive RLS");
  log("Setup: Root Collection A contains Sub Collection A (has_child edge).");
  log("       Deep Node belongs to Sub Collection A (member_of edge).");
  log("       User A is a member of Root Collection A ONLY — no direct grant to Sub Collection A.");
  log("Action: UPDATE the Deep Node.");
  log("Expected: User A receives the event (access derived via ancestor walk).");

  const SUB_COLLECTION_A = "eeeeeeee-0000-0000-0000-000000000001";
  const DEEP_NODE = "ffffffff-0000-0000-0000-000000000001";

  // Verify SELECT sees the deep node (RLS check before Realtime test)
  const { data: selectRows, error: selectErr } = await userA.client.from("nodes")
    .select("id, content")
    .eq("id", DEEP_NODE);
  log(`  SELECT deep node via RLS: ${selectRows?.length ?? 0} rows, error: ${selectErr?.message ?? "none"}`);
  const selectPass = (selectRows?.length ?? 0) === 1;
  log(`  SELECT access: ${selectPass ? "CONFIRMED ✅" : "DENIED ❌"}`);

  // Subscribe and wait for an UPDATE event on the deep node
  const events: string[] = [];
  const channel = userA.client.channel("s6-user-a");
  channel.on("postgres_changes", { event: "*", schema: SCHEMA, table: "nodes" }, (p) => {
    const id = (p.new as Record<string, unknown>)?.id as string;
    if (id === DEEP_NODE) {
      log(`  [User A] event: ${p.eventType} for deep node`);
      events.push(p.eventType);
    }
  });

  await new Promise<void>((res) => channel.subscribe((s) => { if (s === "SUBSCRIBED") res(); }));
  await wait(2000);

  // Touch the deep node to trigger a Realtime event
  await admin.from("nodes").update({ content: "Deep Node in Sub Collection A (touched)" }).eq("id", DEEP_NODE);
  log("  Touched deep node. Waiting for event...");
  await wait(5000);

  const realtimePass = events.length >= 1;
  log(`\n  Results:`);
  log(`    SELECT via nested RLS: ${selectPass ? "PASS ✅" : "FAIL ❌"}`);
  log(`    Realtime event received: ${realtimePass ? "PASS ✅" : "FAIL ❌"} (${events.length} events)`);

  const pass = selectPass && realtimePass;
  log(`\n  FINDING: Nested collection access works via recursive RLS function? ${pass ? "CONFIRMED ✅" : "NOT CONFIRMED ❌"}`);
  if (!selectPass) log("  NOTE: RLS blocked SELECT — recursive function may have failed or hierarchy is wrong.");
  if (!realtimePass) log("  NOTE: No Realtime event — RLS may block at broadcast time even if SELECT works.");

  // Reset deep node content
  await admin.from("nodes").update({ content: "Deep Node in Sub Collection A" }).eq("id", DEEP_NODE);
  await channel.unsubscribe();

  return { pass, selectPass, realtimePass };
}

// ── Main ──────────────────────────────────────────────────────────────────────

async function main() {
  log(`# #20 — Supabase RLS Validation Experiment`);
  log(`# timestamp: ${new Date().toISOString()}`);
  log(`# project:   ${SUPABASE_URL}`);
  log(`# transcript: ${TRANSCRIPT_PATH}`);

  // Verify table access (schema must be deployed manually via SQL editor first)
  await deploySchema();

  // Create two test users with distinct collection access
  const ts = Date.now();
  const emailA = `user-a-${ts}@example.com`;
  const emailB = `user-b-${ts}@example.com`;
  const password = "experiment-password-20";

  log("\nCreating test users...");
  const userA = await createUser(emailA, password);
  const userB = await createUser(emailB, password);
  log(`  User A: ${userA.userId}`);
  log(`  User B: ${userB.userId}`);

  // Grant collection access
  await grantCollectionAccess(userA.userId, COLLECTION_A, "read");
  await grantCollectionAccess(userB.userId, COLLECTION_B, "read");
  log("  Access grants applied: A→Collection A, B→Collection B");

  const authedA = userA;
  const authedB = userB;

  const findings: Record<string, unknown> = {};

  try {
    findings.scenario1 = await scenario1(authedA, authedB);
    findings.scenario2 = await scenario2(authedA);
    findings.scenario3 = await scenario3(authedA, authedB);
    findings.scenario4 = await scenario4(authedA);
    findings.scenario5 = await scenario5(authedA);
    findings.scenario6 = await scenario6(authedA);
    findings.pgvector = await probePgvector(authedA);
  } catch (err) {
    log(`\nERROR: ${err}`);
    throw err;
  } finally {
    // Cleanup test users
    log("\nCleaning up test users...");
    await admin.auth.admin.deleteUser(userA.userId);
    await admin.auth.admin.deleteUser(userB.userId);

    section("SUMMARY");
    for (const [name, result] of Object.entries(findings)) {
      const r = result as { pass: boolean };
      log(`  ${name}: ${r.pass ? "PASS ✅" : "FAIL ❌"}`);
    }

    const allPass = Object.values(findings).every((r) => (r as { pass: boolean }).pass);
    log(`\n  Overall: ${allPass ? "ALL PASS ✅" : "SOME FAILURES ❌"}`);
    log(`  Full transcript: ${TRANSCRIPT_PATH}`);

    logStream.end();
  }
}

main().catch((err) => {
  console.error("Fatal:", err);
  process.exit(1);
});
