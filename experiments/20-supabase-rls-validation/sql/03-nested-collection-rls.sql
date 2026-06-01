-- #20 Scenario 6 — Nested collection RLS
-- Tests whether RLS can use a recursive CTE function to grant access to nodes
-- that belong to sub-collections of a collection the user is a member of.
--
-- Hierarchy under test:
--   Root Collection (user is a member)
--     └── Sub Collection A (has_child of Root)
--           └── Deep Node (member_of Sub Collection A)
--
-- The user has NO direct member_of grant to Sub Collection A.
-- Access should be derived by walking the has_child hierarchy upward.

-- ── Recursive access check function ──────────────────────────────────────────
-- Returns true if auth.uid() has access to node_id via any ancestor collection.
-- Walks UP the has_child tree: node → parent collection → grandparent → ...
-- until it finds a collection the user is directly a member of.
-- user_id is passed as a parameter from the policy expression.
-- auth.uid() is NOT called inside this function — it returns null in the WAL
-- replication worker context, blocking Realtime delivery.
-- auth.uid() is resolved in the policy expression (where Supabase DOES inject it
-- for SELECT queries), then passed as a plain UUID into the function.
-- NOTE: this still fails for Realtime — auth.uid() also returns null in the policy
-- expression when evaluated by the WAL replication worker. Both patterns were tested.
-- See findings.md Scenario 6 and transcripts/scenario6-fix-*.txt for evidence.
-- The expanded membership table workaround (sql/06-expanded-membership.sql) is required
-- for nested collection access via Realtime.
CREATE OR REPLACE FUNCTION test_tenant.user_can_access_node(node_id UUID, user_id UUID)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
AS $$
  WITH RECURSIVE collection_ancestors AS (
    SELECT r.in_node AS collection_id
    FROM test_tenant.relationships r
    WHERE r.out_node = node_id
      AND r.relationship_type = 'member_of'

    UNION

    SELECT r.in_node AS collection_id
    FROM test_tenant.relationships r
    JOIN collection_ancestors ca ON r.out_node = ca.collection_id
    WHERE r.relationship_type = 'has_child'
  )
  SELECT EXISTS (
    SELECT 1
    FROM collection_ancestors ca
    JOIN test_tenant.collection_members cm ON cm.collection_id = ca.collection_id
    WHERE cm.user_id = user_id
  );
$$;

-- ── Replace the node access policy with the recursive version ─────────────────
DROP POLICY IF EXISTS node_collection_access ON test_tenant.nodes;
DROP POLICY IF EXISTS collection_self_access ON test_tenant.nodes;

CREATE POLICY node_recursive_access ON test_tenant.nodes
  FOR SELECT
  TO authenticated
  USING (test_tenant.user_can_access_node(nodes.id, auth.uid()));

-- ── Seed nested collection structure ─────────────────────────────────────────
-- Root collection (already exists as Collection A: aaaaaaaa-...-0001)
-- Sub-collection nested inside Collection A via has_child
INSERT INTO test_tenant.nodes (id, node_type, content) VALUES
  ('eeeeeeee-0000-0000-0000-000000000001'::uuid, 'collection', 'Sub Collection A');

-- has_child edge: Root Collection A → Sub Collection A
INSERT INTO test_tenant.relationships (in_node, out_node, relationship_type) VALUES
  ('aaaaaaaa-0000-0000-0000-000000000001'::uuid, 'eeeeeeee-0000-0000-0000-000000000001'::uuid, 'has_child');

-- Deep node: belongs to Sub Collection A (not directly to Root Collection A)
INSERT INTO test_tenant.nodes (id, node_type, content) VALUES
  ('ffffffff-0000-0000-0000-000000000001'::uuid, 'text', 'Deep Node in Sub Collection A');

INSERT INTO test_tenant.relationships (in_node, out_node, relationship_type) VALUES
  ('eeeeeeee-0000-0000-0000-000000000001'::uuid, 'ffffffff-0000-0000-0000-000000000001'::uuid, 'member_of');
