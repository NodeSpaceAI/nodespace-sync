#!/usr/bin/env bunx tsx
/**
 * Applies all SQL files for experiment 22 via direct Postgres connection.
 * Requires SUPABASE_DB_URL in .env.
 */

import postgres from "postgres";
import * as fs from "fs";
import * as path from "path";

const ENV_PATH = path.join(__dirname, "../../../.env");
if (fs.existsSync(ENV_PATH)) {
  for (const line of fs.readFileSync(ENV_PATH, "utf8").split("\n")) {
    const m = line.match(/^([^#=]+)=(.*)$/);
    if (m) process.env[m[1].trim()] = m[2].trim();
  }
}

const SUPABASE_DB_URL = process.env.SUPABASE_DB_URL;
if (!SUPABASE_DB_URL || SUPABASE_DB_URL.includes("[YOUR-PASSWORD]")) {
  console.error("SUPABASE_DB_URL not set or still has placeholder password.");
  process.exit(1);
}

const sql = postgres(SUPABASE_DB_URL, { ssl: "require", max: 1 });

const SQL_DIR = path.join(__dirname, "..", "sql");
const sqlFiles = ["01-write-rls.sql", "02-auth-identities.sql", "03-sync-cursor.sql"];

async function main() {
  for (const file of sqlFiles) {
    const filePath = path.join(SQL_DIR, file);
    const content = fs.readFileSync(filePath, "utf8");
    console.log(`\nApplying ${file}...`);
    try {
      await sql.unsafe(content);
      console.log(`✅ ${file} applied`);
    } catch (err) {
      console.error(`❌ ${file} failed:`, err);
      await sql.end();
      process.exit(1);
    }
  }
  console.log("\n✅ All SQL files applied successfully");
  await sql.end();
}

main().catch(async (err) => {
  console.error("Fatal:", err);
  await sql.end();
  process.exit(1);
});
