-- Experiment 22, Gap 2 — auth_identities table and collection_members VIEW alternative
-- Run as service role after experiment 20/21 schema is in place.

-- ── auth_identities: bridge between NodeSpace PersonNode IDs and Supabase auth UIDs ──
CREATE TABLE IF NOT EXISTS test_tenant.auth_identities (
  person_node_id UUID NOT NULL,
  supabase_uid   UUID NOT NULL,
  PRIMARY KEY (person_node_id),
  UNIQUE (supabase_uid)
);

-- FK: supabase_uid must correspond to a real auth user.
-- We use a REFERENCES auth.users(id) only if the Supabase project exposes it.
-- In practice, this is validated at insert time by the harness.

-- RLS: users can only see their own identity row.
ALTER TABLE test_tenant.auth_identities ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS auth_identities_self ON test_tenant.auth_identities;
CREATE POLICY auth_identities_self ON test_tenant.auth_identities
  FOR SELECT TO authenticated
  USING (supabase_uid = auth.uid());

-- ── VIEW alternative: collection_members as a derived view ────────────────────
-- Eliminates the materialized collection_members table by deriving membership
-- directly from relationships + auth_identities.
-- This VIEW is named collection_members_view to avoid conflict with the existing table.
-- The harness benchmarks SELECT latency of this view vs the materialized table.
-- The VIEW derives membership from relationships + auth_identities.
-- Permission is joined from collection_members (the materialized table) to show
-- that the VIEW can replace collection_members as a query target.
-- For a fully view-based approach, permission would need to be stored elsewhere
-- (e.g. on the relationship or a separate permissions table).
-- This VIEW is used for latency benchmarking only — it is not a full replacement.
CREATE OR REPLACE VIEW test_tenant.collection_members_view AS
  SELECT
    ai.supabase_uid   AS user_id,
    r.in_node         AS collection_id,
    cm.permission     AS permission
  FROM test_tenant.relationships r
  JOIN test_tenant.auth_identities ai ON ai.person_node_id = r.out_node
  JOIN test_tenant.collection_members cm
    ON cm.user_id = ai.supabase_uid AND cm.collection_id = r.in_node
  WHERE r.relationship_type = 'member_of';

-- ── RPC: atomic two-write membership insert ───────────────────────────────────
-- Used by Gap 2 Scenario A to test atomicity without a direct Postgres connection.
-- Returns true on success. Intentionally raises an exception if second write fails
-- so the caller can confirm rollback behavior.
CREATE OR REPLACE FUNCTION test_tenant.insert_membership_atomic(
  p_collection_id UUID,
  p_person_node_id UUID,
  p_user_id UUID,
  p_permission TEXT,
  p_force_failure BOOLEAN DEFAULT FALSE
)
RETURNS BOOLEAN
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
BEGIN
  -- Write 1: member_of relationship (relationships table has no properties column)
  INSERT INTO test_tenant.relationships (in_node, out_node, relationship_type)
  VALUES (p_collection_id, p_person_node_id, 'member_of');

  -- Simulate failure to test atomicity
  IF p_force_failure THEN
    RAISE EXCEPTION 'Forced failure to test atomicity';
  END IF;

  -- Write 2: collection_members row
  INSERT INTO test_tenant.collection_members (user_id, collection_id, permission)
  VALUES (p_user_id, p_collection_id, p_permission);

  RETURN TRUE;
END;
$$;

-- ── RPC: auth_identities insert ───────────────────────────────────────────────
CREATE OR REPLACE FUNCTION test_tenant.upsert_auth_identity(
  p_person_node_id UUID,
  p_supabase_uid UUID
)
RETURNS VOID
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
BEGIN
  INSERT INTO test_tenant.auth_identities (person_node_id, supabase_uid)
  VALUES (p_person_node_id, p_supabase_uid)
  ON CONFLICT (person_node_id) DO UPDATE SET supabase_uid = p_supabase_uid;
END;
$$;

-- ── RPC: auth_identities select ───────────────────────────────────────────────
CREATE OR REPLACE FUNCTION test_tenant.get_auth_identity(p_person_node_id UUID)
RETURNS TABLE(person_node_id UUID, supabase_uid UUID)
LANGUAGE sql
SECURITY DEFINER
AS $$
  SELECT person_node_id, supabase_uid FROM test_tenant.auth_identities
  WHERE person_node_id = p_person_node_id;
$$;

-- ── RPC: auth_identities delete ───────────────────────────────────────────────
CREATE OR REPLACE FUNCTION test_tenant.delete_auth_identity(p_person_node_id UUID)
RETURNS VOID
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
BEGIN
  DELETE FROM test_tenant.auth_identities WHERE person_node_id = p_person_node_id;
END;
$$;

-- ── Seed auth_identities for test users ──────────────────────────────────────
-- The harness creates Supabase auth users at runtime and inserts their UIDs here.
-- These rows are inserted by run-collection-members.ts, not by this SQL file.

-- ── Cascade behavior documentation ───────────────────────────────────────────
-- collection_members has: collection_id FK → nodes(id) ON DELETE CASCADE
-- This means: deleting a collection node automatically deletes its membership rows.
-- auth_identities has: no FK to nodes (person_node_id is a logical reference only).
-- PersonNode deletion cleanup must be explicit — the harness tests this.
