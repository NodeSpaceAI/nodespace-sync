-- #20 pgvector RLS probe — seed embeddings for nodes in Collection A and Collection B
-- Used to verify that similarity search respects RLS: User A (Collection A only)
-- should not retrieve embeddings for Collection B nodes.

-- Embeddings for Node A1 (in Collection A) — user A should see these
INSERT INTO test_tenant.embeddings (node_id, chunk_index, content, vector) VALUES
  ('bbbbbbbb-0000-0000-0000-000000000001'::uuid, 0, 'Node A1 chunk 0', array_fill(0.1, ARRAY[768])::vector),
  ('bbbbbbbb-0000-0000-0000-000000000001'::uuid, 1, 'Node A1 chunk 1', array_fill(0.2, ARRAY[768])::vector);

-- Embeddings for Node B1 (in Collection B) — user A should NOT see these
INSERT INTO test_tenant.embeddings (node_id, chunk_index, content, vector) VALUES
  ('cccccccc-0000-0000-0000-000000000001'::uuid, 0, 'Node B1 chunk 0', array_fill(0.9, ARRAY[768])::vector),
  ('cccccccc-0000-0000-0000-000000000001'::uuid, 1, 'Node B1 chunk 1', array_fill(0.8, ARRAY[768])::vector);
