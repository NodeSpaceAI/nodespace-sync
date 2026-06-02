# Experiment 22 — Supabase Write-Path RLS, collection_members Atomicity, and Postgres Sync Cursor

**Issue:** #1301  
**Status:** In Progress  
**Prerequisites:** Experiments 20 and 21 must be run first (same Supabase project, same `test_tenant` schema)

## What This Validates

Three gaps blocking CloudSyncService implementation:

1. **Gap 1 — Write-path RLS**: INSERT/UPDATE/DELETE policies enforcing collection membership haven't been written or tested. Confirms whether Postgres rejects writes with errors or returns silently.

2. **Gap 2 — collection_members atomicity**: NodeSpace local model uses `member_of` relationships; Supabase uses `collection_members` table + `auth_identities` mapping. Validates atomic two-write requirement, CASCADE behavior, and whether a VIEW can replace the materialized table.

3. **Gap 3 — Postgres sync cursor**: Monotonic `sync_seq` for reconnect reconciliation. Validates concurrent write monotonicity, cursor query correctness, and relationship trigger interaction.

## Running

```bash
# From this directory
cd harness
bun install

# Step 1: Apply SQL (one-time setup)
# Option A — psql (requires SUPABASE_DB_URL in .env):
#   Get DB password from: Supabase Dashboard → Project Settings → Database → Database password
#   Set SUPABASE_DB_URL=postgresql://postgres:PASSWORD@db.vorydxpabgkmikbhwdse.supabase.co:5432/postgres
bun run apply-sql

# Option B — Supabase SQL editor:
#   Paste sql/01-write-rls.sql, sql/02-auth-identities.sql, sql/03-sync-cursor.sql
#   in order into the Supabase dashboard SQL editor and run each.

# Step 2: Run harness (requires .env at repo root)
bun run gap1   # Gap 1: Write-path RLS
bun run gap2   # Gap 2: collection_members atomicity
bun run gap3   # Gap 3: Sync cursor
bun run all    # All three in sequence
```

## Environment

Same `.env` at repo root as experiments 20 and 21:
- `SUPABASE_URL`
- `SUPABASE_ANON_KEY`
- `SUPABASE_SERVICE_KEY` (or `SUPABASE_SERVICE_ROLE_KEY`)
- `SUPABASE_DB_URL` (optional for Gap 2 benchmark; required for `apply-sql`)

## Structure

```
experiments/22-supabase-write-path/
├── README.md
├── findings.md                    (filled in after running)
├── sql/
│   ├── 01-write-rls.sql           INSERT/UPDATE/DELETE policies
│   ├── 02-auth-identities.sql     auth_identities table + VIEW alternative DDL
│   └── 03-sync-cursor.sql         sync_seq sequence + trigger
├── harness/
│   ├── package.json
│   ├── run-write-rls.ts           Gap 1 validation
│   ├── run-collection-members.ts  Gap 2 validation
│   └── run-sync-cursor.ts         Gap 3 validation
└── transcripts/
```
