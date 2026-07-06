#!/usr/bin/env bunx tsx
/**
 * Experiment 22, Gap 1 — Write-path RLS validation
 *
 * Tests INSERT/UPDATE/DELETE RLS policies against all permission levels:
 * read, modify, owner, none.
 *
 * Also determines: do Postgres RLS rejections raise errors or return silently?
 *
 * Usage: bun run gap1 (from harness/)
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
//     -a supabase-service-role -w) bun run gap1
const ENV_PATH = path.join(__dirname, "../../../.env");
if (fs.existsSync(ENV_PATH)) {
  for (const line of fs.readFileSync(ENV_PATH, "utf8").split("\n")) {
    const m = line.match(/^([^#=]+)=(.*)$/);
    if (m) process.env[m[1].trim()] = m[2].trim();
  }
}

const SUPABASE_URL = process.env.SUPABASE_URL!;
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY!;
// Support both naming conventions
const SUPABASE_SERVICE_ROLE_KEY = (process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY)!;

if (!SUPABASE_URL || !SUPABASE_ANON_KEY || !SUPABASE_SERVICE_ROLE_KEY) {
  console.error("Missing required env vars: SUPABASE_URL, SUPABASE_ANON_KEY, SUPABASE_SERVICE_ROLE_KEY (or SUPABASE_SERVICE_KEY)");
  process.exit(1);
}

const SCHEMA = "test_tenant";

// Fixed IDs from experiment 20 seed
const COLLECTION_A = "aaaaaaaa-0000-0000-0000-000000000001";
const COLLECTION_B = "aaaaaaaa-0000-0000-0000-000000000002";

// ── Output ────────────────────────────────────────────────────────────────────

const TS = new Date().toISOString().replace(/[:.]/g, "-").slice(0, 19);
const TRANSCRIPT_DIR = path.join(__dirname, "..", "transcripts");
fs.mkdirSync(TRANSCRIPT_DIR, { recursive: true });
const TRANSCRIPT_PATH = path.join(TRANSCRIPT_DIR, `gap1-${TS}.txt`);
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

function pass(msg: string) { log(`  ✅ PASS: ${msg}`); }
function fail(msg: string) { log(`  ❌ FAIL: ${msg}`); }
function info(msg: string) { log(`  ℹ  ${msg}`); }

// ── Clients ───────────────────────────────────────────────────────────────────

const admin = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, {
  db: { schema: SCHEMA },
  auth: { persistSession: false },
});

// eslint-disable-next-line @typescript-eslint/no-explicit-any
function makeAnonClient(): SupabaseClient<any, any, any> {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  return createClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
    db: { schema: SCHEMA },
    auth: { persistSession: false },
  }) as unknown as SupabaseClient<any, any, any>;
}

function wait(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ── User Management ───────────────────────────────────────────────────────────

interface TestUser {
  id: string;
  email: string;
  password: string;
  client: SupabaseClient;
}

let userCounter = 0;
async function createUser(suffix: string): Promise<TestUser> {
  userCounter++;
  const email = `exp22-gap1-${suffix}-${userCounter}@test.nodespace.ai`;
  const password = `TestPass${userCounter}!`;

  const { data, error } = await admin.auth.admin.createUser({
    email,
    password,
    email_confirm: true,
  });
  if (error || !data.user) throw new Error(`createUser failed: ${error?.message}`);

  const client = makeAnonClient();
  const { error: signInError } = await client.auth.signInWithPassword({ email, password });
  if (signInError) throw new Error(`signIn failed: ${signInError.message}`);

  return { id: data.user.id, email, password, client };
}

async function deleteUser(user: TestUser) {
  await admin.auth.admin.deleteUser(user.id);
}

// ── Cleanup helpers ───────────────────────────────────────────────────────────

const createdNodeIds: string[] = [];

async function cleanupNodes() {
  for (const id of createdNodeIds) {
    await admin.from("nodes").delete().eq("id", id);
  }
  createdNodeIds.length = 0;
}

// ── Tests ─────────────────────────────────────────────────────────────────────

const findings: Record<string, unknown> = {};

async function testInsertBehavior() {
  section("Gap 1.A — INSERT RLS: permission levels");

  // Create users with different permission levels
  const ownerUser = await createUser("owner");
  const modifyUser = await createUser("modify");
  const readUser = await createUser("read");
  const noneUser = await createUser("none");

  // Grant permissions via admin
  await admin.from("collection_members").upsert([
    { user_id: ownerUser.id, collection_id: COLLECTION_A, permission: "owner" },
    { user_id: modifyUser.id, collection_id: COLLECTION_A, permission: "modify" },
    { user_id: readUser.id, collection_id: COLLECTION_A, permission: "read" },
    // noneUser gets no grant
  ]);

  const nodeId1 = crypto.randomUUID();
  const nodeId2 = crypto.randomUUID();
  const nodeId3 = crypto.randomUUID();
  const nodeId4 = crypto.randomUUID();

  // owner can INSERT
  // NOTE: No .select() after insert — the new node has no member_of relationship yet,
  // so the SELECT policy (node_recursive_access) would block the implicit SELECT and
  // return 42501 even though the INSERT WITH CHECK passed. Verify success via admin.
  {
    const { error } = await ownerUser.client.from("nodes").insert({
      id: nodeId1, node_type: "text", content: "Owner insert test",
    });
    const { data: verify } = await admin.from("nodes").select("id").eq("id", nodeId1);
    if (!error && verify && verify.length > 0) {
      pass("owner: INSERT succeeded (verified via admin)");
      createdNodeIds.push(nodeId1);
    } else {
      fail(`owner: INSERT failed unexpectedly: ${error?.message} (code: ${error?.code})`);
    }
    info(`owner INSERT response: error=${JSON.stringify(error)}, row_exists=${verify && verify.length > 0}`);
  }

  // modify can INSERT
  {
    const { error } = await modifyUser.client.from("nodes").insert({
      id: nodeId2, node_type: "text", content: "Modify insert test",
    });
    const { data: verify } = await admin.from("nodes").select("id").eq("id", nodeId2);
    if (!error && verify && verify.length > 0) {
      pass("modify: INSERT succeeded (verified via admin)");
      createdNodeIds.push(nodeId2);
    } else {
      fail(`modify: INSERT failed unexpectedly: ${error?.message} (code: ${error?.code})`);
    }
    info(`modify INSERT response: error=${JSON.stringify(error)}, row_exists=${verify && verify.length > 0}`);
  }

  // read should be REJECTED — verify via admin that row was not created
  {
    const { error } = await readUser.client.from("nodes").insert({
      id: nodeId3, node_type: "text", content: "Read insert test",
    });
    const { data: verify } = await admin.from("nodes").select("id").eq("id", nodeId3);
    const rowCreated = verify && verify.length > 0;
    if (error && !rowCreated) {
      pass(`read: INSERT rejected with error (${error.code}: ${error.message})`);
      findings["rls_insert_rejection_behavior"] = { raises_error: true, code: error.code, message: error.message };
    } else if (!error && !rowCreated) {
      pass("read: INSERT returned no error but row not created (silent rejection)");
      findings["rls_insert_rejection_behavior"] = { raises_error: false, silent: true };
    } else {
      fail("read: INSERT succeeded — should have been rejected");
      if (rowCreated) createdNodeIds.push(nodeId3);
      findings["rls_insert_rejection_behavior"] = { raises_error: false, unexpected_success: true };
    }
    info(`read INSERT: error=${JSON.stringify(error)}, row_created=${rowCreated}`);
  }

  // none should be REJECTED
  {
    const { error } = await noneUser.client.from("nodes").insert({
      id: nodeId4, node_type: "text", content: "None insert test",
    });
    const { data: verify } = await admin.from("nodes").select("id").eq("id", nodeId4);
    const rowCreated = verify && verify.length > 0;
    if (error && !rowCreated) {
      pass(`none: INSERT rejected with error (${error.code})`);
    } else if (!error && !rowCreated) {
      pass("none: INSERT returned no error, row not created (silent rejection)");
    } else {
      fail("none: INSERT succeeded — should have been rejected");
      if (rowCreated) createdNodeIds.push(nodeId4);
    }
    info(`none INSERT: error=${JSON.stringify(error)}, row_created=${rowCreated}`);
  }

  // Cleanup
  await admin.from("collection_members").delete()
    .in("user_id", [ownerUser.id, modifyUser.id, readUser.id, noneUser.id]);
  for (const u of [ownerUser, modifyUser, readUser, noneUser]) await deleteUser(u);
  await cleanupNodes();
}

async function testUpdateBehavior() {
  section("Gap 1.B — UPDATE RLS: permission levels");

  const ownerUser = await createUser("owner-upd");
  const modifyUser = await createUser("modify-upd");
  const readUser = await createUser("read-upd");
  const noneUser = await createUser("none-upd");

  // Pre-create nodes via admin
  const nodeForOwner = crypto.randomUUID();
  const nodeForModify = crypto.randomUUID();
  const nodeForRead = crypto.randomUUID();
  const nodeForNone = crypto.randomUUID();

  await admin.from("nodes").insert([
    { id: nodeForOwner, node_type: "text", content: "To be updated by owner" },
    { id: nodeForModify, node_type: "text", content: "To be updated by modify" },
    { id: nodeForRead, node_type: "text", content: "Update attempted by read" },
    { id: nodeForNone, node_type: "text", content: "Update attempted by none" },
  ]);
  createdNodeIds.push(nodeForOwner, nodeForModify, nodeForRead, nodeForNone);

  // member_of relationships
  await admin.from("relationships").insert([
    { in_node: COLLECTION_A, out_node: nodeForOwner, relationship_type: "member_of" },
    { in_node: COLLECTION_A, out_node: nodeForModify, relationship_type: "member_of" },
    { in_node: COLLECTION_A, out_node: nodeForRead, relationship_type: "member_of" },
    { in_node: COLLECTION_A, out_node: nodeForNone, relationship_type: "member_of" },
  ]);

  // Permission grants
  await admin.from("collection_members").upsert([
    { user_id: ownerUser.id, collection_id: COLLECTION_A, permission: "owner" },
    { user_id: modifyUser.id, collection_id: COLLECTION_A, permission: "modify" },
    { user_id: readUser.id, collection_id: COLLECTION_A, permission: "read" },
  ]);

  // owner UPDATE
  {
    const { error, data } = await ownerUser.client.from("nodes")
      .update({ content: "Updated by owner" })
      .eq("id", nodeForOwner)
      .select();
    if (!error && data && data.length > 0) {
      pass("owner: UPDATE succeeded and returned updated row");
    } else if (!error && (!data || data.length === 0)) {
      fail("owner: UPDATE returned no rows (silent rejection — policy not allowing UPDATE?)");
    } else {
      fail(`owner: UPDATE failed: ${error?.message}`);
    }
    info(`owner UPDATE response: error=${JSON.stringify(error)}, data=${JSON.stringify(data)}`);
  }

  // modify UPDATE
  {
    const { error, data } = await modifyUser.client.from("nodes")
      .update({ content: "Updated by modify" })
      .eq("id", nodeForModify)
      .select();
    if (!error && data && data.length > 0) {
      pass("modify: UPDATE succeeded and returned updated row");
    } else if (!error && (!data || data.length === 0)) {
      fail("modify: UPDATE returned no rows (silent rejection?)");
    } else {
      fail(`modify: UPDATE failed: ${error?.message}`);
    }
    info(`modify UPDATE response: error=${JSON.stringify(error)}, data=${JSON.stringify(data)}`);
  }

  // read: UPDATE should be rejected
  {
    const { error, data } = await readUser.client.from("nodes")
      .update({ content: "Should not update" })
      .eq("id", nodeForRead)
      .select();
    if (error) {
      pass(`read: UPDATE rejected with error (${error.code}: ${error.message})`);
      findings["rls_update_rejection_behavior"] = { raises_error: true, code: error.code };
    } else if (!data || data.length === 0) {
      pass("read: UPDATE returned zero rows (silent rejection)");
      findings["rls_update_rejection_behavior"] = { raises_error: false, silent: true };
    } else {
      fail("read: UPDATE succeeded — should have been rejected");
      findings["rls_update_rejection_behavior"] = { raises_error: false, unexpected_success: true };
    }
    info(`read UPDATE response: error=${JSON.stringify(error)}, data=${JSON.stringify(data)}`);
  }

  // none: UPDATE should be rejected
  {
    const { error, data } = await noneUser.client.from("nodes")
      .update({ content: "Should not update" })
      .eq("id", nodeForNone)
      .select();
    if (error) {
      pass(`none: UPDATE rejected with error (${error.code}: ${error.message})`);
    } else if (!data || data.length === 0) {
      pass("none: UPDATE returned zero rows (silent rejection)");
    } else {
      fail("none: UPDATE succeeded — should have been rejected");
    }
    info(`none UPDATE response: error=${JSON.stringify(error)}, data=${JSON.stringify(data)}`);
  }

  // Cleanup
  await admin.from("relationships").delete().in("out_node", [nodeForOwner, nodeForModify, nodeForRead, nodeForNone]);
  await admin.from("collection_members").delete()
    .in("user_id", [ownerUser.id, modifyUser.id, readUser.id, noneUser.id]);
  for (const u of [ownerUser, modifyUser, readUser, noneUser]) await deleteUser(u);
  await cleanupNodes();
}

async function testDeleteBehavior() {
  section("Gap 1.C — DELETE RLS: permission levels");

  const ownerUser = await createUser("owner-del");
  const modifyUser = await createUser("modify-del");
  const readUser = await createUser("read-del");

  // Pre-create nodes via admin
  const nodeForOwner = crypto.randomUUID();
  const nodeForModify = crypto.randomUUID();
  const nodeForRead = crypto.randomUUID();

  await admin.from("nodes").insert([
    { id: nodeForOwner, node_type: "text", content: "To be deleted by owner" },
    { id: nodeForModify, node_type: "text", content: "Delete attempted by modify" },
    { id: nodeForRead, node_type: "text", content: "Delete attempted by read" },
  ]);
  createdNodeIds.push(nodeForModify, nodeForRead); // owner's will be deleted

  await admin.from("relationships").insert([
    { in_node: COLLECTION_A, out_node: nodeForOwner, relationship_type: "member_of" },
    { in_node: COLLECTION_A, out_node: nodeForModify, relationship_type: "member_of" },
    { in_node: COLLECTION_A, out_node: nodeForRead, relationship_type: "member_of" },
  ]);

  await admin.from("collection_members").upsert([
    { user_id: ownerUser.id, collection_id: COLLECTION_A, permission: "owner" },
    { user_id: modifyUser.id, collection_id: COLLECTION_A, permission: "modify" },
    { user_id: readUser.id, collection_id: COLLECTION_A, permission: "read" },
  ]);

  // owner DELETE — should succeed
  {
    const { error } = await ownerUser.client.from("nodes").delete().eq("id", nodeForOwner);
    // Verify the row is actually gone
    const { data: verify } = await admin.from("nodes").select("id").eq("id", nodeForOwner);
    if (!error && (!verify || verify.length === 0)) {
      pass("owner: DELETE succeeded — row is gone");
      findings["rls_delete_owner_works"] = true;
    } else if (!error && verify && verify.length > 0) {
      fail("owner: DELETE returned no error but row still exists (silent rejection)");
      findings["rls_delete_rejection_behavior"] = { raises_error: false, silent: true };
      createdNodeIds.push(nodeForOwner);
    } else {
      fail(`owner: DELETE returned error: ${error?.message}`);
      createdNodeIds.push(nodeForOwner);
    }
    info(`owner DELETE response: error=${JSON.stringify(error)}`);
  }

  // modify DELETE — should be rejected
  {
    const { error } = await modifyUser.client.from("nodes").delete().eq("id", nodeForModify);
    const { data: verify } = await admin.from("nodes").select("id").eq("id", nodeForModify);
    if (error) {
      pass(`modify: DELETE rejected with error (${error.code}: ${error.message})`);
      findings["rls_delete_rejection_behavior"] = { raises_error: true, code: error.code };
    } else if (verify && verify.length > 0) {
      pass("modify: DELETE returned no error but row still exists (silent rejection — expected behavior)");
      findings["rls_delete_rejection_behavior"] = { raises_error: false, silent: true, row_preserved: true };
    } else {
      fail("modify: DELETE succeeded and row is gone — should have been rejected");
    }
    info(`modify DELETE response: error=${JSON.stringify(error)}, row_still_exists=${verify && verify.length > 0}`);
  }

  // read DELETE — should be rejected
  {
    const { error } = await readUser.client.from("nodes").delete().eq("id", nodeForRead);
    const { data: verify } = await admin.from("nodes").select("id").eq("id", nodeForRead);
    if (error) {
      pass(`read: DELETE rejected with error (${error.code}: ${error.message})`);
    } else if (verify && verify.length > 0) {
      pass("read: DELETE returned no error but row still exists (silent rejection)");
    } else {
      fail("read: DELETE succeeded and row is gone — should have been rejected");
    }
    info(`read DELETE response: error=${JSON.stringify(error)}, row_still_exists=${verify && verify.length > 0}`);
  }

  // Cleanup
  await admin.from("relationships").delete().in("out_node", [nodeForModify, nodeForRead]);
  await admin.from("collection_members").delete()
    .in("user_id", [ownerUser.id, modifyUser.id, readUser.id]);
  for (const u of [ownerUser, modifyUser, readUser]) await deleteUser(u);
  await cleanupNodes();
}

// ── Main ──────────────────────────────────────────────────────────────────────

async function main() {
  log(`\n${"═".repeat(70)}`);
  log("  Experiment 22 — Gap 1: Write-path RLS Validation");
  log("  " + new Date().toISOString());
  log("═".repeat(70));

  await testInsertBehavior();
  await testUpdateBehavior();
  await testDeleteBehavior();

  section("Gap 1 — Summary");
  log("\nFindings:");
  log(JSON.stringify(findings, null, 2));

  // Per-operation rejection behavior summary — each operation behaves differently.
  const insertBehavior = findings["rls_insert_rejection_behavior"] as Record<string, unknown> | undefined;
  const updateBehavior = findings["rls_update_rejection_behavior"] as Record<string, unknown> | undefined;
  const deleteBehavior = findings["rls_delete_rejection_behavior"] as Record<string, unknown> | undefined;

  log("\n  CloudSyncService rejection detection requirements:");
  if (insertBehavior?.raises_error) {
    info("INSERT: rejections RAISE errors (code 42501) — catch error.code === '42501'.");
    info("  NOTE: do NOT use .select() after INSERT on new nodes — PostgREST implicit SELECT");
    info("  fails the SELECT policy for unbound nodes, returning 42501 even on successful INSERT.");
  } else {
    info("INSERT: rejections are SILENT — check that row was created via admin query.");
  }
  if (updateBehavior?.silent) {
    info("UPDATE: rejections are SILENT — check data.length === 0 to detect rejection.");
  } else if (updateBehavior?.raises_error) {
    info("UPDATE: rejections RAISE errors — catch error.code.");
  }
  if (deleteBehavior?.silent) {
    info("DELETE: rejections are SILENT — verify row still exists to confirm rejection.");
  } else if (deleteBehavior?.raises_error) {
    info("DELETE: rejections RAISE errors — catch error.code.");
  }

  log(`\nTranscript: ${TRANSCRIPT_PATH}`);
  logStream.end();
}

main().catch((err) => {
  console.error("Fatal:", err);
  process.exit(1);
});
