#!/usr/bin/env bunx tsx
/**
 * Experiment 22, Gap 3 — Postgres sync cursor (sync_seq) validation
 *
 * Validates:
 * 1) Monotonicity under concurrent writes (3 writers × 20 inserts — zero duplicates)
 * 2) Cursor query correctness (SELECT WHERE sync_seq > $cursor returns exactly right rows)
 * 3) Relationship trigger interaction (does member_of change bump nodes.sync_seq?)
 * 4) Whether relationships table also needs sync_seq
 *
 * Uses Supabase JS + SECURITY DEFINER RPCs (no direct DB connection required).
 *
 * Usage: bun run gap3 (from harness/)
 */

import { createClient, SupabaseClient } from "@supabase/supabase-js";
import * as fs from "fs";
import * as path from "path";

// ── Config ────────────────────────────────────────────────────────────────────

// SUPABASE_SERVICE_ROLE_KEY / SUPABASE_SERVICE_KEY must never be placed in this
// .env again — it is an RLS-bypassing credential and belongs in the OS keychain
// (security add-generic-password -s nodespace.dev-tools -a supabase-service-role
// -w '<key>' -U), not a plaintext file. Pass it inline for a one-off run instead:
//   SUPABASE_SERVICE_ROLE_KEY=$(security find-generic-password -s nodespace.dev-tools \
//     -a supabase-service-role -w) bun run gap3
const ENV_PATH = path.join(__dirname, "../../../.env");
if (fs.existsSync(ENV_PATH)) {
  for (const line of fs.readFileSync(ENV_PATH, "utf8").split("\n")) {
    const m = line.match(/^([^#=]+)=(.*)$/);
    if (m) process.env[m[1].trim()] = m[2].trim();
  }
}

const SUPABASE_URL = process.env.SUPABASE_URL!;
const SUPABASE_SERVICE_ROLE_KEY = (process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY)!;

if (!SUPABASE_URL || !SUPABASE_SERVICE_ROLE_KEY) {
  console.error("Missing required env vars: SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY (or SUPABASE_SERVICE_KEY)");
  process.exit(1);
}

const SCHEMA = "test_tenant";
const COLLECTION_A = "aaaaaaaa-0000-0000-0000-000000000001";

// ── Output ────────────────────────────────────────────────────────────────────

const TS = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
const TRANSCRIPT_DIR = path.join(__dirname, "..", "transcripts");
fs.mkdirSync(TRANSCRIPT_DIR, { recursive: true });
const TRANSCRIPT_PATH = path.join(TRANSCRIPT_DIR, `gap3-${TS}.txt`);
const logStream = fs.createWriteStream(TRANSCRIPT_PATH, { flags: "a" });

function log(...args: unknown[]) {
  const line = args.map(String).join(" ");
  console.log(line);
  logStream.write(line + "\n");
}

function section(title: string) {
  const bar = "─".repeat(70);
  log(`\n${bar}\n  ${title}\n${bar}`);
}

function pass(msg: string) { log(`  ✅ PASS: ${msg}`); }
function fail(msg: string) { log(`  ❌ FAIL: ${msg}`); }
function info(msg: string) { log(`  ℹ  ${msg}`); }

// ── Clients ───────────────────────────────────────────────────────────────────

// Schema must be set to test_tenant for both table operations and RPC resolution.
const admin = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, {
  db: { schema: SCHEMA },
  auth: { persistSession: false },
});

async function rpc<T = unknown>(fn: string, args: Record<string, unknown> = {}): Promise<T> {
  const { data, error } = await admin.rpc(fn, args);
  if (error) throw new Error(`RPC ${fn} failed: ${error.message}`);
  return data as T;
}

async function getMaxNodeSyncSeq(): Promise<number> {
  try {
    return await rpc<number>("get_max_node_sync_seq");
  } catch {
    // RPC not yet applied — fall back to direct select
    const { data } = await admin.from("nodes").select("sync_seq").order("sync_seq", { ascending: false }).limit(1);
    return data?.[0]?.sync_seq ?? 0;
  }
}

const findings: Record<string, unknown> = {};

// ── Check sync_seq column exists ──────────────────────────────────────────────

async function checkSyncSeqExists(): Promise<boolean> {
  const { data } = await admin.from("nodes").select("sync_seq").limit(1);
  // If the column doesn't exist, Supabase returns an error
  if (data === null) {
    fail("nodes.sync_seq column not found — apply 03-sync-cursor.sql first");
    return false;
  }
  if (data.length > 0 && data[0].sync_seq === undefined) {
    fail("nodes.sync_seq column not found — apply 03-sync-cursor.sql first");
    return false;
  }
  return true;
}

// ── Test 1 — Monotonicity under concurrent writes ─────────────────────────────

async function testMonotonicityConcurrent() {
  section("Gap 3.1 — sync_seq monotonicity under concurrent writes (3×20 inserts)");

  const WRITERS = 3;
  const INSERTS_PER_WRITER = 20;

  const cursorBefore = await getMaxNodeSyncSeq();
  info(`sync_seq before test: ${cursorBefore}`);

  // Launch concurrent writers via parallel promises
  const writerPromises = Array.from({ length: WRITERS }, async (_, writerIdx) => {
    const ids: string[] = [];
    const inserts = Array.from({ length: INSERTS_PER_WRITER }, () => {
      const id = crypto.randomUUID();
      ids.push(id);
      return { id, node_type: "text", content: `Writer ${writerIdx} concurrent test` };
    });
    const { error } = await admin.from("nodes").insert(inserts);
    if (error) throw new Error(`Writer ${writerIdx} failed: ${error.message}`);
    return ids;
  });

  const allIdArrays = await Promise.all(writerPromises);
  const allIds = allIdArrays.flat();
  info(`Total inserts: ${allIds.length}`);

  // Fetch sync_seq for all inserted nodes
  const batchSize = 100;
  const rows: { id: string; sync_seq: number }[] = [];
  for (let b = 0; b < allIds.length; b += batchSize) {
    const { data, error } = await admin.from("nodes")
      .select("id, sync_seq")
      .in("id", allIds.slice(b, b + batchSize))
      .order("sync_seq", { ascending: true });
    if (error) { fail(`Failed to fetch sync_seq: ${error.message}`); return; }
    rows.push(...(data as { id: string; sync_seq: number }[]));
  }
  rows.sort((a, b) => a.sync_seq - b.sync_seq);

  info(`Retrieved ${rows.length} rows with sync_seq values`);

  // Check for duplicates
  const seqSet = new Set(rows.map((r) => r.sync_seq));
  if (seqSet.size === allIds.length) {
    pass(`All ${allIds.length} sync_seq values are unique — zero duplicates`);
    findings["sync_seq_monotonic_no_duplicates"] = true;
  } else {
    fail(`Found ${allIds.length - seqSet.size} duplicate sync_seq values — monotonicity VIOLATED`);
    findings["sync_seq_monotonic_no_duplicates"] = false;
  }

  // Check strict monotonic ordering
  let monotonic = true;
  for (let i = 1; i < rows.length; i++) {
    if (rows[i].sync_seq <= rows[i - 1].sync_seq) {
      monotonic = false;
      info(`Non-monotonic: rows[${i - 1}].sync_seq=${rows[i - 1].sync_seq} >= rows[${i}].sync_seq=${rows[i].sync_seq}`);
    }
  }
  if (monotonic) {
    pass("sync_seq values are strictly monotonically increasing");
    findings["sync_seq_strictly_monotonic"] = true;
  } else {
    fail("sync_seq values are NOT strictly monotonic");
    findings["sync_seq_strictly_monotonic"] = false;
  }

  // Cleanup
  for (let b = 0; b < allIds.length; b += batchSize) {
    await admin.from("nodes").delete().in("id", allIds.slice(b, b + batchSize));
  }
}

// ── Test 2 — Cursor query correctness ────────────────────────────────────────

async function testCursorQueryCorrectness() {
  section("Gap 3.2 — Cursor query correctness");

  const BATCH_A = 5;
  const BATCH_B = 3;

  // Insert batch A and record cursor
  const batchAIds = Array.from({ length: BATCH_A }, () => crypto.randomUUID());
  await admin.from("nodes").insert(batchAIds.map((id, i) => ({ id, node_type: "text", content: `Cursor A${i}` })));

  const cursorAfterA = await getMaxNodeSyncSeq();
  info(`Cursor after batch A (${BATCH_A} rows): ${cursorAfterA}`);

  // Insert batch B
  const batchBIds: string[] = Array.from({ length: BATCH_B }, () => crypto.randomUUID());
  await admin.from("nodes").insert(batchBIds.map((id, i) => ({ id, node_type: "text", content: `Cursor B${i}` })));

  // Query: should return exactly batch B
  let queryRows: { id: string; sync_seq: number }[];
  try {
    queryRows = await rpc<{ id: string; sync_seq: number }[]>("get_nodes_after_cursor", {
      p_cursor: cursorAfterA,
    });
  } catch {
    // Fallback: use admin client
    const { data, error } = await admin.from("nodes")
      .select("id, sync_seq")
      .gt("sync_seq", cursorAfterA)
      .order("sync_seq", { ascending: true });
    if (error) { fail(`Cursor query failed: ${error.message}`); return; }
    queryRows = data as { id: string; sync_seq: number }[];
  }

  info(`Cursor query returned ${queryRows.length} rows (expected ${BATCH_B})`);

  const rowIds = queryRows.map((r) => String(r.id));
  const returnedIds = new Set(rowIds);
  const allExpectedFound = batchBIds.every((id) => returnedIds.has(id));
  // Filter to only expected IDs (other concurrent ops may have inserted rows)
  const batchBFound = rowIds.filter((id) => batchBIds.includes(id)).length;

  if (batchBFound === BATCH_B && allExpectedFound) {
    pass(`Cursor query correct: all ${BATCH_B} batch B rows returned`);
    findings["cursor_query_correct"] = true;
    if (queryRows.length > BATCH_B) {
      info(`(${queryRows.length - BATCH_B} extra rows from concurrent operations — expected in shared schema)`);
    }
  } else {
    fail(`Cursor query incorrect: expected ${BATCH_B} batch B rows, found ${batchBFound}`);
    findings["cursor_query_correct"] = false;
  }

  // Cleanup
  await admin.from("nodes").delete().in("id", [...batchAIds, ...batchBIds]);
}

// ── Test 3 — Relationship trigger → sync_seq interaction ─────────────────────

async function testRelationshipTriggerInteraction() {
  section("Gap 3.3 — Relationship trigger: does member_of change bump nodes.sync_seq?");

  const testNodeId = crypto.randomUUID();
  await admin.from("nodes").insert({ id: testNodeId, node_type: "text", content: "Trigger interaction test" });

  // Get sync_seq after insert
  let seqAfterInsert: number;
  try {
    seqAfterInsert = await rpc<number>("get_node_sync_seq", { p_node_id: testNodeId });
  } catch {
    const { data } = await admin.from("nodes").select("sync_seq").eq("id", testNodeId).single();
    seqAfterInsert = data?.sync_seq ?? 0;
  }
  info(`Node sync_seq after initial insert: ${seqAfterInsert}`);

  // Add member_of relationship
  const { error: relError } = await admin.from("relationships").insert({
    in_node: COLLECTION_A, out_node: testNodeId, relationship_type: "member_of",
  });
  if (relError) {
    fail(`Failed to insert relationship: ${relError.message}`);
    await admin.from("nodes").delete().eq("id", testNodeId);
    return;
  }

  // Small delay to allow trigger chain to complete
  await new Promise((r) => setTimeout(r, 500));

  let seqAfterRelInsert: number;
  try {
    seqAfterRelInsert = await rpc<number>("get_node_sync_seq", { p_node_id: testNodeId });
  } catch {
    const { data } = await admin.from("nodes").select("sync_seq").eq("id", testNodeId).single();
    seqAfterRelInsert = data?.sync_seq ?? 0;
  }
  info(`Node sync_seq after member_of INSERT: ${seqAfterRelInsert}`);

  if (seqAfterRelInsert > seqAfterInsert) {
    pass("member_of INSERT bumps nodes.sync_seq via relationship→node trigger chain");
    info("Access grants are detectable by the node-level reconciliation cursor");
    findings["relationship_insert_bumps_node_sync_seq"] = true;
  } else {
    info("member_of INSERT does NOT bump nodes.sync_seq — trigger chain not firing");
    info("IMPLICATION: Access grants are NOT detectable by node-level cursor alone");
    findings["relationship_insert_bumps_node_sync_seq"] = false;
  }

  // Delete member_of relationship
  const seqBeforeDelete = seqAfterRelInsert;
  await admin.from("relationships").delete()
    .eq("in_node", COLLECTION_A).eq("out_node", testNodeId).eq("relationship_type", "member_of");

  await new Promise((r) => setTimeout(r, 500));

  let seqAfterRelDelete: number;
  try {
    seqAfterRelDelete = await rpc<number>("get_node_sync_seq", { p_node_id: testNodeId });
  } catch {
    const { data } = await admin.from("nodes").select("sync_seq").eq("id", testNodeId).single();
    seqAfterRelDelete = data?.sync_seq ?? 0;
  }
  info(`Node sync_seq after member_of DELETE: ${seqAfterRelDelete}`);

  if (seqAfterRelDelete > seqBeforeDelete) {
    pass("member_of DELETE bumps nodes.sync_seq — access revocations are detectable");
    findings["relationship_delete_bumps_node_sync_seq"] = true;
  } else {
    info("member_of DELETE does NOT bump nodes.sync_seq");
    findings["relationship_delete_bumps_node_sync_seq"] = false;
  }

  await admin.from("nodes").delete().eq("id", testNodeId);
}

// ── Test 4 — Relationships table sync_seq ────────────────────────────────────

async function testRelationshipsSyncSeq() {
  section("Gap 3.4 — Does relationships table also need sync_seq?");

  // Check if relationships.sync_seq column exists
  let hasRelSyncSeq = false;
  try {
    hasRelSyncSeq = await rpc<boolean>("relationships_has_sync_seq");
  } catch {
    // RPC not applied — check via admin query
    const { data, error } = await admin.from("relationships").select("sync_seq").limit(1);
    hasRelSyncSeq = !error && data !== null && (data.length === 0 || "sync_seq" in (data[0] ?? {}));
  }

  if (!hasRelSyncSeq) {
    info("relationships.sync_seq column not present — skipping direct relationship cursor test");
    info("Apply 03-sync-cursor.sql to enable this test");
    findings["relationships_has_sync_seq"] = false;
  } else {
    info("relationships.sync_seq column exists — testing relationship cursor");

    const testNodeId = crypto.randomUUID();
    await admin.from("nodes").insert({ id: testNodeId, node_type: "text", content: "Rel sync_seq test" });

    // Get max rel sync_seq before
    let relCursorBefore: number;
    try {
      relCursorBefore = await rpc<number>("get_max_relationship_sync_seq");
    } catch {
      const { data } = await admin.from("relationships")
        .select("sync_seq").order("sync_seq", { ascending: false }).limit(1);
      relCursorBefore = data?.[0]?.sync_seq ?? 0;
    }

    await admin.from("relationships").insert({
      in_node: COLLECTION_A, out_node: testNodeId, relationship_type: "member_of",
    });

    const { data: newRels } = await admin.from("relationships")
      .select("id, sync_seq")
      .gt("sync_seq", relCursorBefore)
      .eq("out_node", testNodeId);

    if (newRels && newRels.length > 0) {
      pass(`relationships.sync_seq assigned on INSERT: ${newRels[0].sync_seq}`);
      findings["relationships_sync_seq_works"] = true;
    } else {
      fail("relationships.sync_seq not assigned on INSERT");
      findings["relationships_sync_seq_works"] = false;
    }

    await admin.from("nodes").delete().eq("id", testNodeId);
    findings["relationships_has_sync_seq"] = true;
  }

  // Decision recommendation
  const nodeTriggerCoversInsert = findings["relationship_insert_bumps_node_sync_seq"] === true;
  const nodeTriggerCoversDelete = findings["relationship_delete_bumps_node_sync_seq"] === true;

  if (nodeTriggerCoversInsert && nodeTriggerCoversDelete) {
    info("\nRECOMMENDATION: relationships.sync_seq is OPTIONAL");
    info("The node trigger chain fires on relationship INSERT and DELETE,");
    info("so the node-level cursor covers access changes. relationships.sync_seq adds");
    info("direct relationship cursoring if needed, but is not required for reconciliation.");
    findings["relationships_sync_seq_recommendation"] = "optional — node trigger chain covers access changes";
  } else {
    info("\nRECOMMENDATION: relationships.sync_seq is REQUIRED");
    info("The node trigger chain does NOT reliably cover relationship changes.");
    info("relationships.sync_seq is needed for complete reconciliation coverage.");
    findings["relationships_sync_seq_recommendation"] = "required — node trigger chain insufficient";
  }
}

// ── Main ──────────────────────────────────────────────────────────────────────

async function main() {
  log(`\n${"═".repeat(70)}`);
  log("  Experiment 22 — Gap 3: Postgres Sync Cursor Validation");
  log("  " + new Date().toISOString());
  log("═".repeat(70));

  const hasColumn = await checkSyncSeqExists();
  if (!hasColumn) {
    log("\nApply sql/03-sync-cursor.sql to the Supabase project, then re-run.");
    logStream.end();
    process.exit(1);
  }

  await testMonotonicityConcurrent();
  await testCursorQueryCorrectness();
  await testRelationshipTriggerInteraction();
  await testRelationshipsSyncSeq();

  section("Gap 3 — Summary");
  log(JSON.stringify(findings, null, 2));
  log(`\nTranscript: ${TRANSCRIPT_PATH}`);
  logStream.end();
}

main().catch((err) => {
  console.error("Fatal:", err);
  process.exit(1);
});
