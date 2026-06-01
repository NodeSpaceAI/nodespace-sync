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
CREATE OR REPLACE FUNCTION test_tenant.user_can_access_node(node_id UUID)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
AS $$
  WITH RECURSIVE collection_ancestors AS (
    -- Base: collections that directly contain this node (member_of edges)
    SELECT r.in_node AS collection_id
    FROM test_tenant.relationships r
    WHERE r.out_node = node_id
      AND r.relationship_type = 'member_of'

    UNION

    -- Recurse: parent collections via has_child edges (walking up)
    SELECT r.in_node AS collection_id
    FROM test_tenant.relationships r
    JOIN collection_ancestors ca ON r.out_node = ca.collection_id
    WHERE r.relationship_type = 'has_child'
  )
  SELECT EXISTS (
    SELECT 1
    FROM collection_ancestors ca
    JOIN test_tenant.collection_members cm ON cm.collection_id = ca.collection_id
    WHERE cm.user_id = auth.uid()
  );
$$;

-- ── Replace the node access policy with the recursive version ─────────────────
DROP POLICY IF EXISTS node_collection_access ON test_tenant.nodes;
DROP POLICY IF EXISTS collection_self_access ON test_tenant.nodes;

CREATE POLICY node_recursive_access ON test_tenant.nodes
  FOR SELECT
  TO authenticated
  USING (test_tenant.user_can_access_node(nodes.id));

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
