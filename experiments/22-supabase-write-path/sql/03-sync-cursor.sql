-- Experiment 22, Gap 3 — Postgres sync cursor (sync_seq)
-- Adds a monotonic sequence column to nodes (and optionally relationships)
-- for reconnect reconciliation.
-- Run as service role after experiment 20/21 schema is in place.

-- ── Sequence ──────────────────────────────────────────────────────────────────
CREATE SEQUENCE IF NOT EXISTS test_tenant.node_sync_seq;

-- ── Add sync_seq column to nodes ─────────────────────────────────────────────
ALTER TABLE test_tenant.nodes
  ADD COLUMN IF NOT EXISTS sync_seq BIGINT DEFAULT 0;

-- ── Trigger function ─────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION test_tenant.set_sync_seq()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  NEW.sync_seq := nextval('test_tenant.node_sync_seq');
  RETURN NEW;
END;
$$;

-- ── Attach trigger to nodes ───────────────────────────────────────────────────
DROP TRIGGER IF EXISTS nodes_sync_seq ON test_tenant.nodes;
CREATE TRIGGER nodes_sync_seq
  BEFORE INSERT OR UPDATE ON test_tenant.nodes
  FOR EACH ROW EXECUTE FUNCTION test_tenant.set_sync_seq();

-- ── Relationships sync_seq (optional — validated by harness) ─────────────────
-- The experiment tests whether touching nodes.modified_at via the existing
-- relationship trigger (from exp 20) also bumps nodes.sync_seq.
-- If yes, a relationships-level sync_seq may be unnecessary.
-- This DDL adds it optionally so the harness can compare both approaches.

CREATE SEQUENCE IF NOT EXISTS test_tenant.relationship_sync_seq;

ALTER TABLE test_tenant.relationships
  ADD COLUMN IF NOT EXISTS sync_seq BIGINT DEFAULT 0;

CREATE OR REPLACE FUNCTION test_tenant.set_relationship_sync_seq()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  NEW.sync_seq := nextval('test_tenant.relationship_sync_seq');
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS relationships_sync_seq ON test_tenant.relationships;
CREATE TRIGGER relationships_sync_seq
  BEFORE INSERT OR UPDATE ON test_tenant.relationships
  FOR EACH ROW EXECUTE FUNCTION test_tenant.set_relationship_sync_seq();

-- ── Relationship → node modified_at trigger (from experiment 20) ─────────────
-- Reproduced here for reference. This trigger touches nodes.modified_at when a
-- member_of relationship is inserted/updated/deleted. The sync_seq trigger fires
-- on the UPDATE to nodes.modified_at — the harness confirms this chain.
-- If this trigger does not already exist from exp 20, create it:
CREATE OR REPLACE FUNCTION test_tenant.touch_node_on_relationship_change()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    UPDATE test_tenant.nodes SET modified_at = now() WHERE id = OLD.out_node;
    RETURN OLD;
  ELSE
    UPDATE test_tenant.nodes SET modified_at = now() WHERE id = NEW.out_node;
    RETURN NEW;
  END IF;
END;
$$;

DROP TRIGGER IF EXISTS relationships_touch_node ON test_tenant.relationships;
CREATE TRIGGER relationships_touch_node
  AFTER INSERT OR UPDATE OR DELETE ON test_tenant.relationships
  FOR EACH ROW EXECUTE FUNCTION test_tenant.touch_node_on_relationship_change();

-- ── Index for cursor queries ──────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS nodes_sync_seq_idx ON test_tenant.nodes (sync_seq);
CREATE INDEX IF NOT EXISTS relationships_sync_seq_idx ON test_tenant.relationships (sync_seq);

-- ── RPC helpers for harness (avoids direct DB connection requirement) ─────────

-- Get max sync_seq across all nodes
CREATE OR REPLACE FUNCTION test_tenant.get_max_node_sync_seq()
RETURNS BIGINT
LANGUAGE sql
SECURITY DEFINER
AS $$
  SELECT COALESCE(max(sync_seq), 0) FROM test_tenant.nodes;
$$;

-- Get nodes with sync_seq > cursor
CREATE OR REPLACE FUNCTION test_tenant.get_nodes_after_cursor(p_cursor BIGINT)
RETURNS TABLE(id UUID, content TEXT, sync_seq BIGINT)
LANGUAGE sql
SECURITY DEFINER
AS $$
  SELECT id, content, sync_seq FROM test_tenant.nodes
  WHERE sync_seq > p_cursor
  ORDER BY sync_seq ASC;
$$;

-- Get sync_seq for a specific node
CREATE OR REPLACE FUNCTION test_tenant.get_node_sync_seq(p_node_id UUID)
RETURNS BIGINT
LANGUAGE sql
SECURITY DEFINER
AS $$
  SELECT sync_seq FROM test_tenant.nodes WHERE id = p_node_id;
$$;

-- Get max relationship sync_seq
CREATE OR REPLACE FUNCTION test_tenant.get_max_relationship_sync_seq()
RETURNS BIGINT
LANGUAGE sql
SECURITY DEFINER
AS $$
  SELECT COALESCE(max(sync_seq), 0) FROM test_tenant.relationships;
$$;

-- Benchmark VIEW query: returns count of accessible nodes via collection_members_view
CREATE OR REPLACE FUNCTION test_tenant.benchmark_collection_members_view(
  p_user_id UUID,
  p_limit INT DEFAULT 100
)
RETURNS TABLE(id UUID, content TEXT)
LANGUAGE sql
SECURITY DEFINER
AS $$
  SELECT n.id, n.content
  FROM test_tenant.nodes n
  JOIN test_tenant.relationships r ON r.out_node = n.id AND r.relationship_type = 'member_of'
  JOIN test_tenant.collection_members_view cmv ON cmv.collection_id = r.in_node AND cmv.user_id = p_user_id
  LIMIT p_limit;
$$;

-- Check if relationships table has sync_seq column
CREATE OR REPLACE FUNCTION test_tenant.relationships_has_sync_seq()
RETURNS BOOLEAN
LANGUAGE sql
SECURITY DEFINER
AS $$
  SELECT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'test_tenant' AND table_name = 'relationships' AND column_name = 'sync_seq'
  );
$$;
