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
-- IMPORTANT: parameter is named `for_user_id`, not `user_id`.
-- Using `user_id` would collide with the column name in collection_members,
-- causing `WHERE cm.user_id = user_id` to resolve as `cm.user_id = cm.user_id`
-- (always true), granting access to all users regardless of identity.
--
-- auth.uid() is passed from the policy expression (where WALRUS has already set
-- request.jwt.claims via set_config). SECURITY DEFINER is required so the function
-- can read relationships and collection_members without triggering their own RLS
-- policies (which would cause recursion or block the traversal).
-- Empirically confirmed: auth.uid() IS visible inside SECURITY DEFINER functions
-- after set_config — the session variable is not cleared by the role switch.
CREATE OR REPLACE FUNCTION test_tenant.user_can_access_node(node_id UUID, for_user_id UUID)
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
    WHERE cm.user_id = for_user_id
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
