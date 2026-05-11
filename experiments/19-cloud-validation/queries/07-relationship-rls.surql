-- #19 ITEM 7 (Path A follow-up) — relationship-table RLS roundtrip.
--
-- The Stamped-ACL form on `node`/`embedding` was validated under #19 item 6.
-- This script exercises the analogous form on a RELATION-typed table, where
-- the RLS clause has to traverse `out.access_tags` rather than read
-- `access_tags` directly off the row.
--
-- Why this needs its own evidence: #19 item 6 proved `$auth.held_tags`
-- resolves correctly when the auth-table grants self-row SELECT. That
-- fix lives on the `person` table. The `out.access_tags` dereference is
-- a separate code path (record-link traversal at RLS-evaluation time) —
-- if it silently resolves to NONE the same way `$auth.held_tags` did
-- pre-fix, every edge will be invisible to authed users.
--
-- This script sets up a minimal `node` + `relationship` schema in
-- ns `exp_19` db `rls_07` and seeds four nodes plus four edges. The
-- harness (harness/07-relationship-rls.sh) signs in record-access
-- users and asserts what they can see.

USE NS exp_19 DB rls_07;

REMOVE TABLE IF EXISTS relationship;
REMOVE TABLE IF EXISTS node;
REMOVE TABLE IF EXISTS person;
REMOVE ACCESS IF EXISTS user_access ON DATABASE;

-- ─── person + user_access (Path A, copied verbatim from cloud-schema.surql) ──

DEFINE TABLE person SCHEMAFULL
    PERMISSIONS
        FOR select WHERE id = $auth
        FOR create, update, delete WHERE false;
DEFINE FIELD email     ON person TYPE string ASSERT string::is_email($value);
DEFINE FIELD pass      ON person TYPE string;
DEFINE FIELD held_tags ON person TYPE array<string> DEFAULT [];
DEFINE INDEX person_email_idx ON person FIELDS email UNIQUE;

DEFINE ACCESS user_access ON DATABASE TYPE RECORD
    SIGNUP {
        CREATE person SET
            email = $email,
            pass = crypto::argon2::generate($pass),
            held_tags = $held_tags
    }
    SIGNIN {
        SELECT * FROM person
        WHERE email = $email
            AND crypto::argon2::compare(pass, $pass)
    }
    DURATION FOR TOKEN 1h, FOR SESSION 1h;

-- ─── node + Stamped ACL RLS (same form as cloud-schema.surql) ──

DEFINE TABLE node SCHEMAFULL
    PERMISSIONS
        FOR select WHERE $auth = NONE
            OR array::len(access_tags) = 0
            OR array::any(access_tags, |$col|
                ($col + ":read") IN $auth.held_tags
                OR ($col + ":modify") IN $auth.held_tags
                OR ($col + ":owner") IN $auth.held_tags)
        FOR create, update WHERE $auth = NONE
            OR (array::len(access_tags) > 0
                AND array::any(access_tags, |$col|
                    ($col + ":modify") IN $auth.held_tags
                    OR ($col + ":owner") IN $auth.held_tags))
        FOR delete WHERE $auth = NONE
            OR array::any(access_tags, |$col|
                ($col + ":owner") IN $auth.held_tags);

DEFINE FIELD content     ON node TYPE string DEFAULT '';
DEFINE FIELD access_tags ON node TYPE array<string> DEFAULT [];

-- ─── relationship (the form under test) ──

DEFINE TABLE relationship SCHEMAFULL TYPE RELATION FROM node TO node
    PERMISSIONS
        FOR select WHERE $auth = NONE
            OR array::len(out.access_tags) = 0
            OR array::any(out.access_tags, |$col|
                ($col + ":read") IN $auth.held_tags
                OR ($col + ":modify") IN $auth.held_tags
                OR ($col + ":owner") IN $auth.held_tags)
        FOR create, update, delete WHERE $auth = NONE
            OR array::any(out.access_tags, |$col|
                ($col + ":modify") IN $auth.held_tags
                OR ($col + ":owner") IN $auth.held_tags);

DEFINE FIELD rel_type   ON relationship TYPE string DEFAULT 'child_of';
DEFINE FIELD created_at ON relationship TYPE datetime DEFAULT time::now();

-- ─── Seed: four nodes (two demo, two secret) + four edges crossing them ──

CREATE node:demo_a   SET content = 'demo parent',   access_tags = ['col:demo'];
CREATE node:demo_b   SET content = 'demo child',    access_tags = ['col:demo'];
CREATE node:secret_a SET content = 'secret parent', access_tags = ['col:secret'];
CREATE node:secret_b SET content = 'secret child',  access_tags = ['col:secret'];

-- Four edges with deliberately mixed (in, out) access_tags so we can
-- prove the RLS clause keys on `out.access_tags` and not on `in`'s.
RELATE node:demo_b   -> relationship -> node:demo_a   SET rel_type = 'child_of';   -- out=demo
RELATE node:secret_b -> relationship -> node:secret_a SET rel_type = 'child_of';   -- out=secret
RELATE node:demo_b   -> relationship -> node:secret_a SET rel_type = 'cross_ref';  -- in=demo,  out=secret
RELATE node:secret_b -> relationship -> node:demo_a   SET rel_type = 'cross_ref';  -- in=secret, out=demo

-- Sanity: root sees all four edges.
SELECT id, in, out, rel_type FROM relationship ORDER BY id;
