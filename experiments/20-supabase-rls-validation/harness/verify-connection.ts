#!/usr/bin/env bunx tsx
/**
 * Quick connectivity check — run after deploying schema to verify everything is accessible.
 * Usage: SUPABASE_URL=... SUPABASE_ANON_KEY=... SUPABASE_SERVICE_KEY=... bunx tsx verify-connection.ts
 */
import { createClient } from "@supabase/supabase-js";

async function main() {
  const url = process.env.SUPABASE_URL!;
  const serviceKey = process.env.SUPABASE_SERVICE_KEY!;
  const anonKey = process.env.SUPABASE_ANON_KEY!;

  if (!url || !serviceKey || !anonKey) {
    console.error("Missing env vars");
    process.exit(1);
  }

  const admin = createClient(url, serviceKey, {
    db: { schema: "test_tenant" },
    auth: { persistSession: false },
  });

  console.log("Testing service role access to test_tenant.nodes...");
  const { data, error } = await admin.from("nodes").select("id, node_type, content").limit(5);
  if (error) {
    console.error("FAIL:", error.message);
    console.error("Make sure you have:");
    console.error("  1. Run sql/01-schema.sql in Supabase SQL editor");
    console.error("  2. Run sql/02-seed.sql in Supabase SQL editor");
    console.error("  3. Added 'test_tenant' to Exposed Schemas in API settings");
    process.exit(1);
  }

  console.log("OK — found", data?.length ?? 0, "nodes:");
  for (const n of data ?? []) {
    console.log(`  ${n.id} | ${n.node_type} | ${n.content}`);
  }

  console.log("\nTesting relationships...");
  const { data: rels, error: relErr } = await admin.from("relationships").select("id, relationship_type").limit(10);
  if (relErr) { console.error("Relationships FAIL:", relErr.message); process.exit(1); }
  console.log("OK — found", rels?.length ?? 0, "relationships");

  console.log("\nAll checks passed. Ready to run the experiment.");
}

main().catch((e) => { console.error(e); process.exit(1); });
