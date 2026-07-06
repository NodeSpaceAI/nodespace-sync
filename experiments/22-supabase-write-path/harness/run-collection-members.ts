#!/usr/bin/env bunx tsx
/**
 * Experiment 22, Gap 2 — collection_members atomicity and VIEW alternative
 *
 * Validates:
 * A) Two-write atomicity: member_of relationship + collection_members row in one transaction
 * B) Membership deletion cascade: FK CASCADE vs explicit delete
 * C) PersonNode deletion cascade: auth_identities cleanup
 * D) VIEW alternative benchmark: collection_members_view latency vs materialized table
 *
 * Uses Supabase JS + SECURITY DEFINER RPCs for atomicity tests.
 * SUPABASE_DB_URL is optional — if present, direct postgres is used for benchmarks.
 *
 * Usage: bun run gap2 (from harness/)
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
//     -a supabase-service-role -w) bun run gap2
const ENV_PATH = path.join(__dirname, "../../../.env");
if (fs.existsSync(ENV_PATH)) {
  for (const line of fs.readFileSync(ENV_PATH, "utf8").split("\n")) {
    const m = line.match(/^([^#=]+)=(.*)$/);
    if (m) process.env[m[1].trim()] = m[2].trim();
  }
}

const SUPABASE_URL = process.env.SUPABASE_URL!;
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY!;
const SUPABASE_SERVICE_ROLE_KEY = (process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY)!;

if (!SUPABASE_URL || !SUPABASE_ANON_KEY || !SUPABASE_SERVICE_ROLE_KEY) {
  console.error("Missing required env vars: SUPABASE_URL, SUPABASE_ANON_KEY, SUPABASE_SERVICE_ROLE_KEY (or SUPABASE_SERVICE_KEY)");
  process.exit(1);
}

const SCHEMA = "test_tenant";
const COLLECTION_A = "aaaaaaaa-0000-0000-0000-000000000001";

// ── Output ────────────────────────────────────────────────────────────────────

const TS = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
const TRANSCRIPT_DIR = path.join(__dirname, "..", "transcripts");
fs.mkdirSync(TRANSCRIPT_DIR, { recursive: true });
const TRANSCRIPT_PATH = path.join(TRANSCRIPT_DIR, `gap2-${TS}.txt`);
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

// Helper: call a test_tenant RPC function
async function rpc<T = unknown>(fn: string, args: Record<string, unknown> = {}): Promise<T> {
  const { data, error } = await admin.rpc(fn, args);
  if (error) throw new Error(`RPC ${fn} failed: ${error.message}`);
  return data as T;
}

const findings: Record<string, unknown> = {};

// ── Scenario A — Two-write atomicity ─────────────────────────────────────────

async function testTwoWriteAtomicity() {
  section("Gap 2.A — Two-write atomicity (member_of relationship + collection_members)");

  const personNodeId = crypto.randomUUID();
  const testUserId = crypto.randomUUID();

  await admin.from("nodes").insert({ id: personNodeId, node_type: "person", content: "Test Person A" });

  // Test A1: Successful two-write via atomic RPC
  info("A1: Successful two-write atomic transaction (RPC insert_membership_atomic)");
  try {
    const result = await rpc<boolean>("insert_membership_atomic", {
      p_collection_id: COLLECTION_A,
      p_person_node_id: personNodeId,
      p_user_id: testUserId,
      p_permission: "read",
      p_force_failure: false,
    });

    const { data: rel } = await admin.from("relationships")
      .select("id").eq("out_node", personNodeId).eq("relationship_type", "member_of");
    const { data: cm } = await admin.from("collection_members")
      .select("user_id").eq("user_id", testUserId).eq("collection_id", COLLECTION_A);

    if (result && rel && rel.length > 0 && cm && cm.length > 0) {
      pass("A1: Both writes committed successfully — transaction is atomic");
      findings["two_write_atomicity_success"] = true;
    } else {
      fail(`A1: Transaction committed but rows missing. rel=${rel?.length}, cm=${cm?.length}`);
    }
  } catch (err) {
    fail(`A1: Transaction threw unexpectedly: ${err}`);
  }

  // Cleanup
  await admin.from("relationships").delete().eq("out_node", personNodeId).eq("relationship_type", "member_of");
  await admin.from("collection_members").delete().eq("user_id", testUserId);

  // Test A2: Rollback when second write fails (force_failure = true)
  info("A2: Rollback test — second write forced to fail");
  const personNodeId2 = crypto.randomUUID();
  await admin.from("nodes").insert({ id: personNodeId2, node_type: "person", content: "Test Person A2" });

  let rolledBack = false;
  try {
    await rpc("insert_membership_atomic", {
      p_collection_id: COLLECTION_A,
      p_person_node_id: personNodeId2,
      p_user_id: testUserId,
      p_permission: "read",
      p_force_failure: true,
    });
    fail("A2: RPC should have thrown but didn't");
  } catch (err) {
    rolledBack = true;
    info(`A2: RPC threw as expected: ${err}`);
  }

  if (rolledBack) {
    const { data: rel } = await admin.from("relationships")
      .select("id").eq("out_node", personNodeId2).eq("relationship_type", "member_of");
    if (!rel || rel.length === 0) {
      pass("A2: First write rolled back — SECURITY DEFINER function is transactional");
      findings["two_write_rollback_confirmed"] = true;
    } else {
      fail("A2: First write persisted despite exception — NOT atomic");
      findings["two_write_rollback_confirmed"] = false;
      await admin.from("relationships").delete().eq("out_node", personNodeId2);
    }
  }

  await admin.from("nodes").delete().eq("id", personNodeId);
  await admin.from("nodes").delete().eq("id", personNodeId2);
}

// ── Scenario B — Membership deletion cascade ──────────────────────────────────

async function testMembershipDeletionCascade() {
  section("Gap 2.B — Membership deletion: CASCADE vs explicit delete");

  const testCollectionId = crypto.randomUUID();
  const testUserId = crypto.randomUUID();
  const personNodeId = crypto.randomUUID();

  await admin.from("nodes").insert({ id: testCollectionId, node_type: "collection", content: "Test Collection B" });
  await admin.from("nodes").insert({ id: personNodeId, node_type: "person", content: "Test Person B" });
  await admin.from("relationships").insert({
    in_node: testCollectionId, out_node: personNodeId, relationship_type: "member_of",
    properties: { permission: "read" },
  });
  await admin.from("collection_members").insert({
    user_id: testUserId, collection_id: testCollectionId, permission: "read",
  });

  info("B1: Deleting the member_of relationship — does collection_members row auto-cascade?");
  await admin.from("relationships").delete()
    .eq("in_node", testCollectionId).eq("out_node", personNodeId).eq("relationship_type", "member_of");

  const { data: cm } = await admin.from("collection_members")
    .select("user_id").eq("user_id", testUserId).eq("collection_id", testCollectionId);

  if (cm && cm.length > 0) {
    info("B1: collection_members row persists after relationship deletion — no automatic cascade");
    info("B1 CONCLUSION: CloudSyncService must issue TWO explicit deletes when removing membership");
    findings["membership_deletion_cascade"] = "none — explicit delete required for both tables";
    findings["membership_deletion_requires_two_deletes"] = true;
    await admin.from("collection_members").delete().eq("user_id", testUserId);
  } else {
    info("B1: collection_members row was automatically removed (unexpected cascade)");
    findings["membership_deletion_cascade"] = "automatic";
    findings["membership_deletion_requires_two_deletes"] = false;
  }

  info("B2: Deleting the collection node itself — does collection_members cascade?");
  // collection_members.collection_id FK → nodes(id) ON DELETE CASCADE
  await admin.from("nodes").delete().eq("id", testCollectionId);

  const { data: cm2 } = await admin.from("collection_members")
    .select("user_id").eq("collection_id", testCollectionId);

  if (!cm2 || cm2.length === 0) {
    pass("B2: Deleting collection node cascades to collection_members — auto-cleaned");
    findings["collection_node_deletion_cascades_to_members"] = true;
  } else {
    fail("B2: collection_members rows remain after collection node deletion — FK CASCADE missing");
    findings["collection_node_deletion_cascades_to_members"] = false;
  }

  await admin.from("nodes").delete().eq("id", personNodeId);
}

// ── Scenario C — PersonNode deletion cascade ──────────────────────────────────

async function testPersonNodeDeletionCascade() {
  section("Gap 2.C — PersonNode deletion: auth_identities and collection_members cleanup");

  const testCollectionId = crypto.randomUUID();
  const personNodeId = crypto.randomUUID();
  const testUserId = crypto.randomUUID();

  await admin.from("nodes").insert({ id: testCollectionId, node_type: "collection", content: "Test Collection C" });
  await admin.from("nodes").insert({ id: personNodeId, node_type: "person", content: "Person to delete" });

  // Insert auth_identities via RPC
  await rpc("upsert_auth_identity", { p_person_node_id: personNodeId, p_supabase_uid: testUserId });

  await admin.from("collection_members").insert({
    user_id: testUserId, collection_id: testCollectionId, permission: "read",
  });
  await admin.from("relationships").insert({
    in_node: testCollectionId, out_node: personNodeId, relationship_type: "member_of",
    properties: { permission: "read" },
  });

  info("C1: Deleting PersonNode — checking cascade behavior");
  await admin.from("nodes").delete().eq("id", personNodeId);

  // Check relationships (out_node FK → nodes ON DELETE CASCADE)
  const { data: rels } = await admin.from("relationships")
    .select("id").eq("out_node", personNodeId);
  if (!rels || rels.length === 0) {
    pass("C1: relationships rows cascaded on PersonNode deletion");
    findings["person_node_deletion_cascades_relationships"] = true;
  } else {
    fail("C1: relationships rows persist after PersonNode deletion");
    findings["person_node_deletion_cascades_relationships"] = false;
  }

  // Check collection_members (user_id is NOT a FK to nodes — no cascade expected)
  const { data: cm } = await admin.from("collection_members")
    .select("user_id").eq("user_id", testUserId);
  if (cm && cm.length > 0) {
    info("C1: collection_members rows remain after PersonNode deletion (expected — no FK cascade)");
    info("C1 CONCLUSION: CloudSyncService must explicitly delete collection_members on PersonNode deletion");
    findings["person_node_deletion_cascades_collection_members"] = false;
    findings["collection_members_requires_explicit_cleanup"] = true;
    await admin.from("collection_members").delete().eq("user_id", testUserId);
  } else {
    info("C1: collection_members rows auto-cleaned (unexpected)");
    findings["person_node_deletion_cascades_collection_members"] = true;
  }

  // Check auth_identities via RPC (no FK to nodes — no cascade expected)
  const authRow = await rpc<{ person_node_id: string; supabase_uid: string }[]>(
    "get_auth_identity",
    { p_person_node_id: personNodeId }
  );
  if (authRow && authRow.length > 0) {
    info("C1: auth_identities row persists after PersonNode deletion (expected — no FK cascade)");
    info("C1 CONCLUSION: CloudSyncService must explicitly delete auth_identities on PersonNode deletion");
    findings["person_node_deletion_cascades_auth_identities"] = false;
    findings["auth_identities_requires_explicit_cleanup"] = true;
    await rpc("delete_auth_identity", { p_person_node_id: personNodeId });
  } else {
    info("C1: auth_identities row auto-cleaned (unexpected — no FK in schema)");
    findings["person_node_deletion_cascades_auth_identities"] = true;
  }

  await admin.from("nodes").delete().eq("id", testCollectionId);
}

// ── Scenario D — VIEW vs materialized table benchmark ─────────────────────────

async function testViewBenchmark() {
  section("Gap 2.D — VIEW alternative: latency benchmark vs materialized table");

  const SAMPLE_COUNTS = [1_000, 10_000];
  const SAMPLES = 20;
  const BATCH = 500;

  for (const nodeCount of SAMPLE_COUNTS) {
    info(`Seeding ${nodeCount} nodes...`);

    const benchCollectionId = crypto.randomUUID();
    await admin.from("nodes").insert({ id: benchCollectionId, node_type: "collection", content: `Bench ${nodeCount}` });

    const nodeIds: string[] = [];
    for (let b = 0; b < nodeCount; b += BATCH) {
      const batch = Array.from({ length: Math.min(BATCH, nodeCount - b) }, () => {
        const id = crypto.randomUUID();
        nodeIds.push(id);
        return { id, node_type: "text", content: `Bench node ${b}` };
      });
      const { error } = await admin.from("nodes").insert(batch);
      if (error) { fail(`Node batch insert failed: ${error.message}`); return; }
    }

    for (let b = 0; b < nodeIds.length; b += BATCH) {
      const batch = nodeIds.slice(b, b + BATCH).map((id) => ({
        in_node: benchCollectionId, out_node: id, relationship_type: "member_of",
      }));
      await admin.from("relationships").insert(batch);
    }

    const benchUserId = crypto.randomUUID();
    const benchPersonNodeId = crypto.randomUUID();
    await admin.from("nodes").insert({ id: benchPersonNodeId, node_type: "person", content: "Bench Person" });
    await admin.from("collection_members").insert({
      user_id: benchUserId, collection_id: benchCollectionId, permission: "read",
    });
    // auth_identities row needed for VIEW benchmark
    await rpc("upsert_auth_identity", { p_person_node_id: benchPersonNodeId, p_supabase_uid: benchUserId });

    info(`Benchmarking materialized table SELECT at ${nodeCount} nodes (n=${SAMPLES})...`);
    const matTimes: number[] = [];
    for (let i = 0; i < SAMPLES; i++) {
      const t0 = performance.now();
      await admin.from("nodes").select("id, content")
        .in("id", await (async () => {
          const { data } = await admin.from("relationships")
            .select("out_node")
            .eq("in_node", benchCollectionId)
            .eq("relationship_type", "member_of")
            .limit(100);
          return (data || []).map((r: { out_node: string }) => r.out_node);
        })());
      matTimes.push(performance.now() - t0);
    }

    info(`Benchmarking VIEW SELECT at ${nodeCount} nodes (n=${SAMPLES})...`);
    const viewTimes: number[] = [];
    let viewWorked = false;
    for (let i = 0; i < SAMPLES; i++) {
      const t0 = performance.now();
      try {
        await rpc("benchmark_collection_members_view", { p_user_id: benchUserId, p_limit: 100 });
        viewWorked = true;
      } catch {
        // RPC not applied yet
        viewTimes.push(0);
        break;
      }
      viewTimes.push(performance.now() - t0);
    }

    const p50 = (times: number[]) => [...times].sort((a, b) => a - b)[Math.floor(times.length * 0.5)];
    const p95 = (times: number[]) => [...times].sort((a, b) => a - b)[Math.floor(times.length * 0.95)];

    const matP50 = p50(matTimes).toFixed(1);
    const matP95 = p95(matTimes).toFixed(1);

    log(`\n  Results at ${nodeCount} nodes:`);
    log(`    Materialized table join: p50=${matP50}ms  p95=${matP95}ms`);
    if (viewWorked && viewTimes.length === SAMPLES) {
      const viewP50 = p50(viewTimes).toFixed(1);
      const viewP95 = p95(viewTimes).toFixed(1);
      const delta = (p50(viewTimes) - p50(matTimes)).toFixed(1);
      log(`    VIEW (via RPC):          p50=${viewP50}ms  p95=${viewP95}ms`);
      log(`    Delta (VIEW - mat):      ${delta}ms`);
      findings[`benchmark_${nodeCount}_nodes`] = {
        materialized_p50_ms: parseFloat(matP50), materialized_p95_ms: parseFloat(matP95),
        view_p50_ms: parseFloat(viewP50), view_p95_ms: parseFloat(viewP95),
        delta_p50_ms: parseFloat(delta), view_viable: parseFloat(delta) < 50,
      };
      if (parseFloat(delta) < 50) pass(`${nodeCount} nodes: VIEW adds <50ms delta — VIEW is viable`);
      else info(`${nodeCount} nodes: VIEW adds ${delta}ms delta — exceeds 50ms threshold`);
    } else {
      log(`    VIEW: benchmark RPC unavailable (apply 03-sync-cursor.sql)`);
      findings[`benchmark_${nodeCount}_nodes`] = {
        materialized_p50_ms: parseFloat(matP50), materialized_p95_ms: parseFloat(matP95),
      };
    }

    // Cleanup
    await rpc("delete_auth_identity", { p_person_node_id: benchPersonNodeId });
    await admin.from("nodes").delete().eq("id", benchPersonNodeId);
    await admin.from("collection_members").delete().eq("user_id", benchUserId);
    for (let b = 0; b < nodeIds.length; b += BATCH) {
      await admin.from("nodes").delete().in("id", nodeIds.slice(b, b + BATCH));
    }
    await admin.from("nodes").delete().eq("id", benchCollectionId);
  }
}

// ── Main ──────────────────────────────────────────────────────────────────────

async function main() {
  log(`\n${"═".repeat(70)}`);
  log("  Experiment 22 — Gap 2: collection_members Atomicity + VIEW Benchmark");
  log("  " + new Date().toISOString());
  log("═".repeat(70));

  await testTwoWriteAtomicity();
  await testMembershipDeletionCascade();
  await testPersonNodeDeletionCascade();
  await testViewBenchmark();

  section("Gap 2 — Summary");
  log(JSON.stringify(findings, null, 2));
  log(`\nTranscript: ${TRANSCRIPT_PATH}`);
  logStream.end();
}

main().catch((err) => {
  console.error("Fatal:", err);
  process.exit(1);
});
