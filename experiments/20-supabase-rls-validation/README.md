# #20 — Supabase Realtime + Postgres RLS Validation

Validates whether Supabase Realtime re-evaluates Postgres RLS policies (including
relationship-table joins) per subscriber at broadcast time — which would eliminate
the need for NodeSpace's Stamped ACL pattern.

## Layout

```
experiments/20-supabase-rls-validation/
├── README.md          — this file
├── findings.md        — per-scenario conclusions (built up as experiments run)
├── sql/
│   ├── 01-schema.sql  — three-table schema with RLS policies + Realtime publication
│   └── 02-seed.sql    — fixed-ID seed data (two collections, nodes, movable node)
├── harness/
│   ├── run.ts         — main experiment harness (all 5 scenarios)
│   └── package.json   — dependencies (@supabase/supabase-js, tsx)
└── transcripts/       — run outputs (gitignored)
```

## Prerequisites

1. A Supabase project with:
   - `pgvector` extension enabled (Database → Extensions → `vector`)
   - Realtime enabled (on by default)

2. Run the SQL setup via Supabase SQL editor:
   ```
   sql/01-schema.sql   — deploys test_tenant schema + RLS policies
   sql/02-seed.sql     — inserts seed data with fixed UUIDs
   ```

3. Set environment variables (add to `.env` at repo root, which is gitignored):
   ```
   SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co
   SUPABASE_ANON_KEY=<publishable key>
   SUPABASE_SERVICE_KEY=<service role key>
   ```

## Running

```bash
cd experiments/20-supabase-rls-validation/harness
npm install
npm run run
```

Transcript is written to `transcripts/run-<timestamp>.txt`.

## Scenarios

| # | Name | Critical? |
|---|------|-----------|
| 1 | Realtime RLS filter at broadcast time (not subscription time) | Make-or-break |
| 2 | Collection membership RLS policy for Realtime | High |
| 3 | Node collection move stops/starts events correctly | Make-or-break |
| 4 | Schema-per-tenant Realtime isolation | Medium |
| 5 | RLS join performance at 1K/10K/100K nodes | Medium |

## Key Question

Does moving a node from Collection A to Collection B (updating **only** the `relationships` table)
automatically gate Realtime events per subscriber — without any application-layer stamp propagation?

If **yes**: Supabase eliminates the Stamped ACL's operational costs entirely.
If **no**: We need to understand what alternative mechanism (application-layer events, triggers) is required.
