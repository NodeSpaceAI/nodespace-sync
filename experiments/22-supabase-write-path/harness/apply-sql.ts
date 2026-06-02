#!/usr/bin/env bunx tsx
/**
 * Applies all SQL files for experiment 22 via psql.
 * Requires SUPABASE_DB_URL in .env.
 *
 * Get the DB password from: Supabase Dashboard → Project Settings → Database → Database password
 * Then set: SUPABASE_DB_URL=postgresql://postgres:YOUR_PASSWORD@db.vorydxpabgkmikbhwdse.supabase.co:5432/postgres
 *
 * Usage: bun run apply-sql (from harness/)
 */

import { execSync } from "child_process";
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
  console.error("Get your DB password from: Supabase Dashboard → Project Settings → Database → Database password");
  console.error("Then update .env: SUPABASE_DB_URL=postgresql://postgres:YOUR_PASSWORD@db.vorydxpabgkmikbhwdse.supabase.co:5432/postgres");
  process.exit(1);
}

const SQL_DIR = path.join(__dirname, "..", "sql");
const sqlFiles = ["01-write-rls.sql", "02-auth-identities.sql", "03-sync-cursor.sql"];

for (const file of sqlFiles) {
  const filePath = path.join(SQL_DIR, file);
  console.log(`\nApplying ${file}...`);
  try {
    execSync(`psql "${SUPABASE_DB_URL}" -f "${filePath}"`, { stdio: "inherit" });
    console.log(`✅ ${file} applied`);
  } catch (err) {
    console.error(`❌ ${file} failed: ${err}`);
    process.exit(1);
  }
}

console.log("\n✅ All SQL files applied successfully");
