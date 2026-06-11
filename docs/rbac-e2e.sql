-- M6 / nodespace-sync#148 — end-to-end two-user RBAC lifecycle.
--
-- Proves the whole team-membership epic in one non-destructive BEGIN..ROLLBACK:
-- an admin restricts a collection, invites a second user by email, the user
-- auto-redeems → readOnly (reads, can't write) → promoted to modify (can write) →
-- kicked (loses access + write) → and the last admin can't be removed. Mirrors the
-- real demo@nodespace.dev (admin) + user@nodespace.dev (member) demo, but with
-- synthetic uids so it's safe to run against a live tenant repeatedly.
--
-- Run after the tenant schema (M1/M2/M4) is deployed; replace <SCHEMA>:
--   PGPASSWORD=$SUPABASE_DB_PASSWORD psql "host=aws-0-eu-west-1.pooler.supabase.com \
--     port=5432 user=postgres.<ref> dbname=postgres sslmode=require" \
--     -v ON_ERROR_STOP=1 -f docs/rbac-e2e.sql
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
INSERT INTO relationships (id, in_node, out_node, relationship_type) VALUES
  (member_of_edge_id('e2e-coll', 'e2e-doc'), 'e2e-coll', 'e2e-doc', 'member_of');
INSERT INTO auth_identities (person_node_id, supabase_uid) VALUES
  ('e2e-admin',  '11111111-0000-0000-0000-0000000000a1'),
  ('e2e-member', '22222222-0000-0000-0000-0000000000b2');

-- Admin restricts the collection → auto_admin_on_restrict grants the admin admin.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
UPDATE nodes SET properties = '{"collection":{"restrictedToMembers":true}}' WHERE id = 'e2e-coll';
RESET role;

-- [1/6] Before joining, the member can't reach the restricted content.
DO $$ BEGIN
  ASSERT NOT user_can_access_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'non-member must not access restricted content';
  RAISE NOTICE 'OK [1/6]: non-member blocked from restricted content';
END $$;

-- Admin invites the member by email; the member signs in and auto-redeems.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
SELECT create_invite('e2e-coll', 'readOnly', 'user@nodespace.dev');
SELECT set_config('request.jwt.claims',
  '{"sub":"22222222-0000-0000-0000-0000000000b2","email":"user@nodespace.dev","role":"authenticated"}', true);
SELECT redeem_my_invites();
RESET role;

-- [2/6] Invited as readOnly: reads the content, cannot write it.
DO $$ BEGIN
  ASSERT user_can_access_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'readOnly member must access';
  ASSERT NOT user_can_write_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'readOnly member must not write';
  RAISE NOTICE 'OK [2/6]: invited as readOnly — reads, cannot write';
END $$;

-- Admin promotes the member to modify.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
SELECT set_member('e2e-coll', 'e2e-member', 'modify');
RESET role;

-- [3/6] Now writable.
DO $$ BEGIN
  ASSERT user_can_write_node('e2e-doc', '22222222-0000-0000-0000-0000000000b2'),
    'modify member must write';
  RAISE NOTICE 'OK [3/6]: promoted to modify — can write';
END $$;

-- Admin kicks the member.
SET LOCAL role authenticated;
SELECT set_config('request.jwt.claims',
  '{"sub":"11111111-0000-0000-0000-0000000000a1","role":"authenticated"}', true);
SELECT remove_member('e2e-coll', 'e2e-member');
RESET role;

-- [4/6] Access + write revoked.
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
