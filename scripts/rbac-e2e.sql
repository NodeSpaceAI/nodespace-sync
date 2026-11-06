-- M6 — end-to-end two-user RBAC lifecycle.
--
-- Proves the whole team-membership epic in one non-destructive BEGIN..ROLLBACK:
-- an admin restricts a collection, grants an existing workspace member readOnly
-- directly (reads, can't write) → promoted to modify (can write) → kicked (loses
-- access + write) → and the last admin can't be removed. Mirrors the
-- real demo@nodespace.dev (admin) + user@nodespace.dev (member) demo, but with
-- synthetic uids so it's safe to run against a live tenant repeatedly.
--
-- Run after the tenant schema (M1/M2/M4) is deployed; replace <SCHEMA>:
--   PGPASSWORD=$SUPABASE_DB_PASSWORD psql "host=aws-0-eu-west-1.pooler.supabase.com \
--     port=5432 user=postgres.<ref> dbname=postgres sslmode=require" \
--     -v ON_ERROR_STOP=1 -f scripts/rbac-e2e.sql
--
-- ADMIN uid = 11111111-0000-0000-0000-0000000000a1
-- MEMBER uid = 22222222-0000-0000-0000-0000000000b2

\set ON_ERROR_STOP on
BEGIN;
SET search_path = <SCHEMA>, public;

-- A collection with a content node inside it, an admin person, a member person.
INSERT INTO nodes (id, node_type, content, properties, version) VALUES
  ('e2e-coll',   'collection', 'Team Space', '{}', 1),
  ('e2e-doc',    'text',       'secret doc', '{}', 1),
  ('e2e-admin',  'person',     'Demo',       '{}', 1),
  ('e2e-member', 'person',     'User',       '{}', 1);
-- Content hangs off the collection via has_child (the real containment edge);
-- member_of is the person->collection edge, set later by the grant.
INSERT INTO relationships (in_node, out_node, relationship_type) VALUES
  ('e2e-coll', 'e2e-doc', 'has_child');
INSERT INTO auth_identities (person_node_id, supabase_uid, status, role) VALUES
  ('e2e-admin',  '11111111-0000-0000-0000-0000000000a1', 'active', 'owner'),
  ('e2e-member', '22222222-0000-0000-0000-0000000000b2', 'active', 'member');

-- Admin asks to restrict the collection. The flag restricts nothing by itself (a collection
-- is restricted when a registered person has a member_of edge into it); the
-- nodes_auto_admin_on_restrict trigger reads the flag as the request and grants the acting
-- admin admin through grant_actor_admin, and that member_of edge is what restricts it.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
UPDATE nodes SET properties = '{"collection":{"restrictedToMembers":true}}' WHERE id = 'e2e-coll';
RESET role;

-- The access helpers answer only for the JWT's own uid (a service context aside), so
-- each helper assert below first sets the MEMBER's claims; with the admin's claims
-- still in place they would answer false for the member's id whatever the grants say
-- (which also makes the negative asserts pass for the wrong reason).
-- [1/6] Before being granted, the member can't reach the restricted content.
SELECT set_config('request.jwt.claims',
  '{"sub":"22222222-0000-0000-0000-0000000000b2","role":"authenticated"}', true);
DO $$ BEGIN
  ASSERT NOT user_can_access_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'non-member must not access restricted content';
  RAISE NOTICE 'OK [1/6]: non-member blocked from restricted content';
END $$;

-- Admin grants the existing workspace member readOnly directly (sharing is a
-- grant among people who are already members; there are no invites).
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
SELECT set_member('e2e-coll', 'e2e-member', 'readOnly');
RESET role;

-- [2/6] Granted readOnly: can read, but a REAL write through the RLS policy is
-- rejected (drives nodes_update's USING = user_can_write_node, not just the helper).
SELECT set_config('request.jwt.claims',
  '{"sub":"22222222-0000-0000-0000-0000000000b2","role":"authenticated"}', true);
DO $$ BEGIN
  ASSERT user_can_access_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'readOnly member must access';
  ASSERT NOT user_can_write_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'readOnly member must not write';
END $$;
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"22222222-0000-0000-0000-0000000000b2","role":"authenticated"}', true);
DO $$
DECLARE n INT;
BEGIN
  UPDATE nodes SET content = 'hacked-by-readonly' WHERE id = 'e2e-doc';
  GET DIAGNOSTICS n = ROW_COUNT;
  ASSERT n = 0, format('readOnly member UPDATE must be RLS-rejected (0 rows), got %s', n);
  RAISE NOTICE 'OK [2/6]: granted readOnly — reads; real RLS write rejected (0 rows)';
END $$;
RESET role;

-- Admin promotes the member to modify.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
SELECT set_member('e2e-coll', 'e2e-member', 'modify');
RESET role;

-- [3/6] Now a REAL write through the RLS policy succeeds.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"22222222-0000-0000-0000-0000000000b2","role":"authenticated"}', true);
DO $$
DECLARE n INT;
BEGIN
  ASSERT user_can_write_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'modify member must write';
  UPDATE nodes SET content = 'edited-by-member' WHERE id = 'e2e-doc';
  GET DIAGNOSTICS n = ROW_COUNT;
  ASSERT n = 1, format('modify member UPDATE must succeed (1 row), got %s', n);
  RAISE NOTICE 'OK [3/6]: promoted to modify — real RLS write succeeds (1 row)';
END $$;
RESET role;

-- Admin kicks the member.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
SELECT remove_member('e2e-coll', 'e2e-member');
RESET role;

-- [4/6] Access + write revoked.
SELECT set_config('request.jwt.claims',
  '{"sub":"22222222-0000-0000-0000-0000000000b2","role":"authenticated"}', true);
DO $$ BEGIN
  ASSERT NOT user_can_access_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'kicked member must lose access';
  ASSERT NOT user_can_write_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'kicked member must lose write';
  RAISE NOTICE 'OK [4/6]: kicked — access + write revoked';
END $$;

-- [5/6] The kicked member drops out of my_collection_ids — the daemon's reconcile
-- lost-path then runs drop_collection_subtree to wipe the local copy.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"22222222-0000-0000-0000-0000000000b2","role":"authenticated"}', true);
DO $$
DECLARE n INT;
BEGIN
  SELECT count(*) INTO n FROM my_collection_ids();
  ASSERT n = 0, format('kicked member should have no collections, got %s', n);
  RAISE NOTICE 'OK [5/6]: my_collection_ids empty post-kick (daemon wipes locally)';
END $$;
RESET role;

-- [6/6] The last admin can't be removed.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
DO $$ BEGIN
  PERFORM remove_member('e2e-coll', 'e2e-admin');
  RAISE EXCEPTION 'FAIL: last admin was removed';
EXCEPTION WHEN check_violation THEN
  RAISE NOTICE 'OK [6/6]: last admin protected';
END $$;
RESET role;

ROLLBACK;
