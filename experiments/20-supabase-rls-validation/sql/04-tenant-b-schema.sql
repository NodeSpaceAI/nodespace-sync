-- #20 Scenario 4 follow-up — second tenant schema for empirical cross-tenant isolation test
-- Creates tenant_b as a mirror of test_tenant, added to supabase_realtime publication.

DROP SCHEMA IF EXISTS tenant_b CASCADE;
CREATE SCHEMA tenant_b;

CREATE TABLE tenant_b.nodes (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  node_type TEXT NOT NULL,
  content TEXT NOT NULL DEFAULT '',
  properties JSONB NOT NULL DEFAULT '{}',
  version INT NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ DEFAULT now(),
  modified_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE tenant_b.relationships (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  in_node UUID NOT NULL REFERENCES tenant_b.nodes(id) ON DELETE CASCADE,
  out_node UUID NOT NULL REFERENCES tenant_b.nodes(id) ON DELETE CASCADE,
  relationship_type TEXT NOT NULL CHECK (relationship_type IN ('has_child', 'member_of')),
  version INT NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE tenant_b.collection_members (
  user_id UUID NOT NULL,
  collection_id UUID NOT NULL REFERENCES tenant_b.nodes(id) ON DELETE CASCADE,
  permission TEXT NOT NULL CHECK (permission IN ('read', 'modify', 'owner')),
  PRIMARY KEY (user_id, collection_id)
);

ALTER TABLE tenant_b.nodes ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_b.relationships ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_b.collection_members ENABLE ROW LEVEL SECURITY;

-- No access policy — no authenticated user has access to tenant_b nodes
-- (absence of policy means authenticated role is denied by default when RLS is on)

GRANT USAGE ON SCHEMA tenant_b TO anon, authenticated, service_role;
GRANT ALL ON ALL TABLES IN SCHEMA tenant_b TO service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_b GRANT ALL ON TABLES TO service_role;

ALTER PUBLICATION supabase_realtime ADD TABLE tenant_b.nodes;

NOTIFY pgrst, 'reload schema';
