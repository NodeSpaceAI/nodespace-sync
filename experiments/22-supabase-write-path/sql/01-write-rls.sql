-- Experiment 22, Gap 1 — Write-path RLS
-- Adds INSERT/UPDATE/DELETE policies to test_tenant.nodes, test_tenant.relationships,
-- and test_tenant.collection_members.
--
-- Permission model:
--   read   → SELECT only
--   modify → SELECT + INSERT + UPDATE
--   owner  → SELECT + INSERT + UPDATE + DELETE
--   none   → no access
--
-- Run AFTER experiments 20/21 schema is in place (user_can_access_node function must exist).
-- Run as service role (superuser) via Supabase SQL editor or psql.

-- ── Drop existing write policies (idempotent) ────────────────────────────────
DROP POLICY IF EXISTS node_insert ON test_tenant.nodes;
DROP POLICY IF EXISTS node_update ON test_tenant.nodes;
DROP POLICY IF EXISTS node_delete ON test_tenant.nodes;
DROP POLICY IF EXISTS relationship_insert ON test_tenant.relationships;
DROP POLICY IF EXISTS relationship_update ON test_tenant.relationships;
DROP POLICY IF EXISTS relationship_delete ON test_tenant.relationships;
DROP POLICY IF EXISTS collection_members_insert ON test_tenant.collection_members;
DROP POLICY IF EXISTS collection_members_delete ON test_tenant.collection_members;

-- ── Grant sequence usage ──────────────────────────────────────────────────────
-- The sync_seq trigger calls nextval() — all roles that INSERT need USAGE on sequences.
GRANT USAGE ON SEQUENCE test_tenant.node_sync_seq TO authenticated, service_role, postgres;
GRANT USAGE ON SEQUENCE test_tenant.relationship_sync_seq TO authenticated, service_role, postgres;

-- ── Helper: check if current user has write permission on any collection ──────
-- SECURITY DEFINER so it can read collection_members without triggering RLS recursion.
-- (Direct reference from WITH CHECK raises a policy-recursion issue in PostgREST.)
--
-- SECURITY TRADE-OFF: This check is intentionally COLLECTION-UNSCOPED.
-- It grants INSERT access to any user who holds modify/owner on *any* collection,
-- regardless of which collection the new node will ultimately belong to.
-- The binding to a specific collection only exists once the member_of relationship
-- is inserted (a separate write). DELETE (owner-only, collection-scoped) is the
-- hard security gate. This design matches NodeSpace's optimistic insert model where
-- CloudSyncService always writes the member_of relationship atomically after node INSERT.
--
-- PRODUCTION IMPLICATION: CloudSyncService MUST always insert node + member_of atomically.
-- A node without a member_of relationship is invisible to SELECT (RLS blocks it) but
-- writable by any modify/owner user — a temporary orphan state, not a persistent leak.
CREATE OR REPLACE FUNCTION test_tenant.user_can_write()
RETURNS BOOLEAN LANGUAGE sql STABLE SECURITY DEFINER AS $$
  SELECT EXISTS (
    SELECT 1 FROM test_tenant.collection_members cm
    WHERE cm.user_id = auth.uid()
      AND cm.permission IN ('modify', 'owner')
  );
$$;

-- ── nodes: INSERT ─────────────────────────────────────────────────────────────
-- A user can insert a node if they have modify/owner on at least one collection.
-- See user_can_write() comment above for the security trade-off documentation.
-- The member_of relationship (written atomically after this INSERT by CloudSyncService)
-- immediately binds the node to a collection and brings it under scoped access control.
CREATE POLICY node_insert ON test_tenant.nodes
  FOR INSERT TO authenticated
  WITH CHECK (test_tenant.user_can_write());

-- ── nodes: UPDATE ─────────────────────────────────────────────────────────────
-- A user can update a node if they can access it (USING) and still can access it
-- after the update (WITH CHECK). Requires modify or owner permission on the node's collection.
CREATE POLICY node_update ON test_tenant.nodes
  FOR UPDATE TO authenticated
  USING (
    EXISTS (
      SELECT 1
      FROM test_tenant.relationships r
      JOIN test_tenant.collection_members cm ON cm.collection_id = r.in_node
      WHERE r.out_node = nodes.id
        AND r.relationship_type = 'member_of'
        AND cm.user_id = auth.uid()
        AND cm.permission IN ('modify', 'owner')
    )
  )
  WITH CHECK (
    EXISTS (
      SELECT 1
      FROM test_tenant.relationships r
      JOIN test_tenant.collection_members cm ON cm.collection_id = r.in_node
      WHERE r.out_node = nodes.id
        AND r.relationship_type = 'member_of'
        AND cm.user_id = auth.uid()
        AND cm.permission IN ('modify', 'owner')
    )
  );

-- ── nodes: DELETE ─────────────────────────────────────────────────────────────
-- Only owner-permission members can delete nodes.
-- Uses user_can_access_node to verify the node is accessible, then checks owner permission.
CREATE POLICY node_delete ON test_tenant.nodes
  FOR DELETE TO authenticated
  USING (
    test_tenant.user_can_access_node(nodes.id, auth.uid())
    AND EXISTS (
      SELECT 1
      FROM test_tenant.relationships r
      JOIN test_tenant.collection_members cm ON cm.collection_id = r.in_node
      WHERE r.out_node = nodes.id
        AND r.relationship_type = 'member_of'
        AND cm.user_id = auth.uid()
        AND cm.permission = 'owner'
    )
  );

-- ── relationships: INSERT ────────────────────────────────────────────────────
-- A user can insert a relationship if they have modify/owner on the in_node collection.
-- For member_of edges: in_node is the collection — user must have modify/owner on it.
-- For has_child edges: in_node is the parent node; user must have modify/owner on
-- the collection that contains the parent.
CREATE POLICY relationship_insert ON test_tenant.relationships
  FOR INSERT TO authenticated
  WITH CHECK (
    EXISTS (
      SELECT 1 FROM test_tenant.collection_members cm
      WHERE cm.collection_id = in_node
        AND cm.user_id = auth.uid()
        AND cm.permission IN ('modify', 'owner')
    )
    OR
    EXISTS (
      SELECT 1
      FROM test_tenant.relationships r2
      JOIN test_tenant.collection_members cm ON cm.collection_id = r2.in_node
      WHERE r2.out_node = in_node
        AND r2.relationship_type = 'member_of'
        AND cm.user_id = auth.uid()
        AND cm.permission IN ('modify', 'owner')
    )
  );

-- ── relationships: UPDATE ────────────────────────────────────────────────────
CREATE POLICY relationship_update ON test_tenant.relationships
  FOR UPDATE TO authenticated
  USING (
    EXISTS (
      SELECT 1 FROM test_tenant.collection_members cm
      WHERE cm.collection_id = in_node
        AND cm.user_id = auth.uid()
        AND cm.permission IN ('modify', 'owner')
    )
  )
  WITH CHECK (
    EXISTS (
      SELECT 1 FROM test_tenant.collection_members cm
      WHERE cm.collection_id = in_node
        AND cm.user_id = auth.uid()
        AND cm.permission IN ('modify', 'owner')
    )
  );

-- ── relationships: DELETE ────────────────────────────────────────────────────
CREATE POLICY relationship_delete ON test_tenant.relationships
  FOR DELETE TO authenticated
  USING (
    EXISTS (
      SELECT 1 FROM test_tenant.collection_members cm
      WHERE cm.collection_id = in_node
        AND cm.user_id = auth.uid()
        AND cm.permission = 'owner'
    )
  );

-- ── collection_members: INSERT/DELETE ────────────────────────────────────────
-- Only service role (or owner) can add/remove membership rows.
-- Regular users should not be able to grant themselves access.
CREATE POLICY collection_members_insert ON test_tenant.collection_members
  FOR INSERT TO authenticated
  WITH CHECK (
    EXISTS (
      SELECT 1 FROM test_tenant.collection_members cm
      WHERE cm.collection_id = collection_id
        AND cm.user_id = auth.uid()
        AND cm.permission = 'owner'
    )
  );

CREATE POLICY collection_members_delete ON test_tenant.collection_members
  FOR DELETE TO authenticated
  USING (
    EXISTS (
      SELECT 1 FROM test_tenant.collection_members cm2
      WHERE cm2.collection_id = collection_members.collection_id
        AND cm2.user_id = auth.uid()
        AND cm2.permission = 'owner'
    )
    OR user_id = auth.uid()  -- users can remove themselves
  );
