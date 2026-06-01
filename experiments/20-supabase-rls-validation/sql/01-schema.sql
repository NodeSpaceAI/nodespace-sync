-- #20 — Schema for Supabase RLS validation experiment
-- Creates a schema-per-tenant structure mirroring NodeSpace's three-table model.
-- Run as Postgres superuser / service role.

-- Enable required extensions (idempotent)
CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE EXTENSION IF NOT EXISTS "vector";

-- Drop and recreate tenant schema for a clean run
DROP SCHEMA IF EXISTS test_tenant CASCADE;
CREATE SCHEMA test_tenant;

-- ── Nodes ────────────────────────────────────────────────────────────────────
CREATE TABLE test_tenant.nodes (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  node_type TEXT NOT NULL,
  content TEXT NOT NULL DEFAULT '',
  properties JSONB NOT NULL DEFAULT '{}',
  version INT NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ DEFAULT now(),
  modified_at TIMESTAMPTZ DEFAULT now()
);

-- ── Relationships ─────────────────────────────────────────────────────────────
-- Stores both has_child edges and member_of (collection membership) edges
CREATE TABLE test_tenant.relationships (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  in_node UUID NOT NULL REFERENCES test_tenant.nodes(id) ON DELETE CASCADE,
  out_node UUID NOT NULL REFERENCES test_tenant.nodes(id) ON DELETE CASCADE,
  relationship_type TEXT NOT NULL CHECK (relationship_type IN ('has_child', 'member_of')),
  version INT NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ DEFAULT now()
);

-- ── Collection Members ────────────────────────────────────────────────────────
-- Maps Supabase auth.uid() → collection node → permission level
CREATE TABLE test_tenant.collection_members (
  user_id UUID NOT NULL,
  collection_id UUID NOT NULL REFERENCES test_tenant.nodes(id) ON DELETE CASCADE,
  permission TEXT NOT NULL CHECK (permission IN ('read', 'modify', 'owner')),
  PRIMARY KEY (user_id, collection_id)
);

-- ── Embeddings ────────────────────────────────────────────────────────────────
CREATE TABLE test_tenant.embeddings (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  node_id UUID NOT NULL REFERENCES test_tenant.nodes(id) ON DELETE CASCADE,
  chunk_index INT NOT NULL DEFAULT 0,
  content TEXT NOT NULL,
  vector vector(768)
);

-- ── Enable Row Level Security ─────────────────────────────────────────────────
ALTER TABLE test_tenant.nodes ENABLE ROW LEVEL SECURITY;
ALTER TABLE test_tenant.relationships ENABLE ROW LEVEL SECURITY;
ALTER TABLE test_tenant.collection_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE test_tenant.embeddings ENABLE ROW LEVEL SECURITY;

-- ── RLS Policies ─────────────────────────────────────────────────────────────

-- Core policy under test: join-based collection access for nodes
-- A user can read node X if they are a member of collection C,
-- and X has a member_of relationship to C.
CREATE POLICY node_collection_access ON test_tenant.nodes
  FOR SELECT
  TO authenticated
  USING (
    EXISTS (
      SELECT 1
      FROM test_tenant.relationships r
      JOIN test_tenant.collection_members cm ON cm.collection_id = r.in_node
      WHERE r.out_node = nodes.id
        AND r.relationship_type = 'member_of'
        AND cm.user_id = auth.uid()
    )
  );

-- Collections themselves are readable if you're a member
CREATE POLICY collection_self_access ON test_tenant.nodes
  FOR SELECT
  TO authenticated
  USING (
    EXISTS (
      SELECT 1
      FROM test_tenant.collection_members cm
      WHERE cm.collection_id = nodes.id
        AND cm.user_id = auth.uid()
    )
  );

-- Relationships: visible if the user is a member of the collection (in_node side)
-- Avoids self-referential join by only checking collection_members directly.
-- member_of edges: in_node is the collection, so check user is a member of in_node.
-- has_child edges: in_node is the parent node; allow if user has any collection access.
CREATE POLICY relationship_access ON test_tenant.relationships
  FOR SELECT
  TO authenticated
  USING (
    EXISTS (
      SELECT 1
      FROM test_tenant.collection_members cm
      WHERE cm.user_id = auth.uid()
        AND cm.collection_id = in_node
    )
  );

-- Collection members table: users see only their own membership rows
CREATE POLICY collection_members_self ON test_tenant.collection_members
  FOR SELECT
  TO authenticated
  USING (user_id = auth.uid());

-- Embeddings: accessible if the parent node is accessible
CREATE POLICY embedding_access ON test_tenant.embeddings
  FOR SELECT
  TO authenticated
  USING (
    EXISTS (
      SELECT 1
      FROM test_tenant.relationships r
      JOIN test_tenant.collection_members cm ON cm.collection_id = r.in_node
      WHERE r.out_node = embeddings.node_id
        AND r.relationship_type = 'member_of'
        AND cm.user_id = auth.uid()
    )
  );

-- ── REPLICA IDENTITY FULL ─────────────────────────────────────────────────────
-- Required for RLS to evaluate correctly on UPDATE/DELETE Realtime events.
-- Without FULL, the WAL carries only the PK — RLS policies that read other columns
-- (including those in SECURITY DEFINER functions) may not evaluate correctly.
ALTER TABLE test_tenant.nodes REPLICA IDENTITY FULL;
ALTER TABLE test_tenant.relationships REPLICA IDENTITY FULL;
ALTER TABLE test_tenant.embeddings REPLICA IDENTITY FULL;

-- ── Enable Realtime on relevant tables ───────────────────────────────────────
-- Supabase Realtime requires tables to be added to the publication
ALTER PUBLICATION supabase_realtime ADD TABLE test_tenant.nodes;
ALTER PUBLICATION supabase_realtime ADD TABLE test_tenant.relationships;
ALTER PUBLICATION supabase_realtime ADD TABLE test_tenant.embeddings;
