-- #20 — Seed data for Supabase RLS validation experiment
-- Creates two collections (A and B), nodes in each, and a movable node.
-- collection_members rows (user → collection grants) are inserted at runtime
-- by the harness after creating auth users — they are not part of this seed.

-- Collections
INSERT INTO test_tenant.nodes (id, node_type, content) VALUES
  ('aaaaaaaa-0000-0000-0000-000000000001'::uuid, 'collection', 'Collection A'),
  ('aaaaaaaa-0000-0000-0000-000000000002'::uuid, 'collection', 'Collection B');

-- Nodes in Collection A
INSERT INTO test_tenant.nodes (id, node_type, content) VALUES
  ('bbbbbbbb-0000-0000-0000-000000000001'::uuid, 'text', 'Node A1'),
  ('bbbbbbbb-0000-0000-0000-000000000002'::uuid, 'text', 'Node A2');

-- Nodes in Collection B
INSERT INTO test_tenant.nodes (id, node_type, content) VALUES
  ('cccccccc-0000-0000-0000-000000000001'::uuid, 'text', 'Node B1'),
  ('cccccccc-0000-0000-0000-000000000002'::uuid, 'text', 'Node B2');

-- The "movable" node — starts in Collection A, will be moved to B in scenario 3
INSERT INTO test_tenant.nodes (id, node_type, content) VALUES
  ('dddddddd-0000-0000-0000-000000000001'::uuid, 'text', 'Movable Node');

-- member_of relationships: nodes → collections
INSERT INTO test_tenant.relationships (in_node, out_node, relationship_type) VALUES
  -- Collection A members
  ('aaaaaaaa-0000-0000-0000-000000000001'::uuid, 'bbbbbbbb-0000-0000-0000-000000000001'::uuid, 'member_of'),
  ('aaaaaaaa-0000-0000-0000-000000000001'::uuid, 'bbbbbbbb-0000-0000-0000-000000000002'::uuid, 'member_of'),
  -- Collection B members
  ('aaaaaaaa-0000-0000-0000-000000000002'::uuid, 'cccccccc-0000-0000-0000-000000000001'::uuid, 'member_of'),
  ('aaaaaaaa-0000-0000-0000-000000000002'::uuid, 'cccccccc-0000-0000-0000-000000000002'::uuid, 'member_of'),
  -- Movable node starts in Collection A
  ('aaaaaaaa-0000-0000-0000-000000000001'::uuid, 'dddddddd-0000-0000-0000-000000000001'::uuid, 'member_of');
