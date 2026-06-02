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

-- ── nodes: INSERT ─────────────────────────────────────────────────────────────
-- A user can insert a node if they have modify/owner permission on at least one collection.
-- The harness inserts the member_of relationship immediately after, so the insert policy
-- only checks that the user is a modify/owner member of some collection.
-- The WITH CHECK re-uses the USING condition (same predicate in this case).
--
-- NOTE: For the first write in a session, the node has no member_of relationship yet.
-- The INSERT policy cannot check the target collection ahead of time via the node itself.
-- Instead, we allow insert if the user holds modify/owner on any collection — the
-- subsequent relationship insert (member_of) establishes the actual binding.
-- This is intentionally permissive for INSERT; DELETE is the security gate.
CREATE POLICY node_insert ON test_tenant.nodes
  FOR INSERT TO authenticated
  WITH CHECK (
    EXISTS (
      SELECT 1 FROM test_tenant.collection_members cm
      WHERE cm.user_id = auth.uid()
        AND cm.permission IN ('modify', 'owner')
    )
  );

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
CREATE POLICY node_delete ON test_tenant.nodes
  FOR DELETE TO authenticated
  USING (
    EXISTS (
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
