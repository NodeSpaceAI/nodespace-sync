-- NodeSpace cloud namespace schema (Path A, validated 2026-05-11 via #19).
--
-- This DDL is applied by the `sync-bootstrap` binary against a target
-- SurrealDB Cloud namespace (or a local `surreal start` instance acting
-- as the cloud) to stand up everything the sync service needs on the
-- cloud side: auth-record table, RECORD-access definition, node table
-- with Stamped-ACL RLS, embedding mirror with MTREE index, and
-- relationship table for hierarchy.
--
-- Every statement uses `IF NOT EXISTS` so the apply is idempotent —
-- re-running on an already-bootstrapped namespace must be a no-op.
--
-- See:
--   - decisions/025-cloud-sync-architecture.md § Amendment 2026-05-11
--   - architecture/cloud-sync.md § Amendment (Path A)
--   - experiments/19-cloud-validation/findings.md

-- ───────────────────────────────────────────────────────────────────────────
-- Schema-meta (operator-only; tracks bootstrap version + checksum)
-- ───────────────────────────────────────────────────────────────────────────

DEFINE TABLE IF NOT EXISTS _schema_meta SCHEMAFULL PERMISSIONS NONE;
DEFINE FIELD IF NOT EXISTS version ON _schema_meta TYPE int;
DEFINE FIELD IF NOT EXISTS migration_id ON _schema_meta TYPE string;
DEFINE FIELD IF NOT EXISTS checksum ON _schema_meta TYPE option<string>;
DEFINE FIELD IF NOT EXISTS applied_at ON _schema_meta TYPE datetime DEFAULT time::now();

-- ───────────────────────────────────────────────────────────────────────────
-- person — auth-record table.
--
-- CRITICAL: the SELECT permission `WHERE id = $auth` is what lets RLS
-- clauses on `node`/`relationship`/`embedding` dereference `$auth.held_tags`.
-- Without it, `$auth.held_tags` resolves to NONE and every protected
-- query is denied.  Validated empirically in #19 transcript
-- `06d-rls-3way-*`.
-- ───────────────────────────────────────────────────────────────────────────

DEFINE TABLE IF NOT EXISTS person SCHEMAFULL
    PERMISSIONS
        FOR select WHERE id = $auth
        FOR create, update, delete WHERE false;

DEFINE FIELD IF NOT EXISTS email ON person TYPE string
    ASSERT string::is_email($value);
DEFINE FIELD IF NOT EXISTS pass ON person TYPE string;
DEFINE FIELD IF NOT EXISTS held_tags ON person TYPE array<string> DEFAULT [];

DEFINE INDEX IF NOT EXISTS person_email_idx ON person FIELDS email UNIQUE;

-- ───────────────────────────────────────────────────────────────────────────
-- user_access — record access definition (Path A).
--
-- SurrealDB mints the JWT during SIGNIN; the Worker brokers, never signs.
-- TYPE RECORD is mandatory: TYPE JWT is silently rewritten to
-- `TYPE RECORD WITH JWT` and pre-minted JWTs are rejected in v3.
-- DURATION 1h matches the form transcripts validate end-to-end.
-- ───────────────────────────────────────────────────────────────────────────

DEFINE ACCESS IF NOT EXISTS user_access ON DATABASE TYPE RECORD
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

-- ───────────────────────────────────────────────────────────────────────────
-- Sequence for node.sync_seq.
--
-- The sequence name MUST be a string literal — bareword
-- `sequence::nextval(node_sync_seq)` fails with
-- "Incorrect arguments for function sequence::nextval()" (validated #19).
-- ───────────────────────────────────────────────────────────────────────────

DEFINE SEQUENCE IF NOT EXISTS node_sync_seq;

-- ───────────────────────────────────────────────────────────────────────────
-- node — primary domain table.
--
-- Stamped-ACL RLS: every operation matches the user's `held_tags`
-- against the row's `access_tags`, qualified by suffix
-- (`:read`, `:modify`, `:owner`).
--
-- The `$auth = NONE` short-circuit is for root/operator queries from
-- the bootstrap binary itself. Once a record-access user is signed in,
-- `$auth` is bound to their `person` row.
-- ───────────────────────────────────────────────────────────────────────────

DEFINE TABLE IF NOT EXISTS node SCHEMAFULL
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

DEFINE FIELD IF NOT EXISTS node_type ON node TYPE string;
DEFINE FIELD IF NOT EXISTS content ON node TYPE string DEFAULT '';
DEFINE FIELD IF NOT EXISTS properties ON node TYPE object FLEXIBLE DEFAULT {};
DEFINE FIELD IF NOT EXISTS title ON node TYPE option<string>;
DEFINE FIELD IF NOT EXISTS lifecycle_status ON node TYPE string DEFAULT 'active';
DEFINE FIELD IF NOT EXISTS access_tags ON node TYPE array<string> DEFAULT [];
DEFINE FIELD IF NOT EXISTS version ON node TYPE int DEFAULT 1;
DEFINE FIELD IF NOT EXISTS created_at ON node TYPE datetime DEFAULT time::now();
DEFINE FIELD IF NOT EXISTS modified_at ON node TYPE datetime DEFAULT time::now();
DEFINE FIELD IF NOT EXISTS sync_seq ON node TYPE int
    VALUE $before OR sequence::nextval('node_sync_seq')
    READONLY;

DEFINE INDEX IF NOT EXISTS node_modified_at_idx ON node FIELDS modified_at;
DEFINE INDEX IF NOT EXISTS node_sync_seq_idx ON node FIELDS sync_seq;
DEFINE INDEX IF NOT EXISTS node_lifecycle_idx ON node FIELDS lifecycle_status;

-- ───────────────────────────────────────────────────────────────────────────
-- relationship — directed edges between nodes (parent/child, refs, …).
--
-- RLS authorises traversal by checking the destination node's
-- `access_tags`. RLS form here mirrors `node` but goes through
-- `out.access_tags`. NOT separately probed in #19 — see follow-up
-- validation ticket before this is exercised on the push/pull paths.
-- ───────────────────────────────────────────────────────────────────────────

DEFINE TABLE IF NOT EXISTS relationship SCHEMAFULL TYPE RELATION FROM node TO node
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

DEFINE FIELD IF NOT EXISTS rel_type ON relationship TYPE string;
DEFINE FIELD IF NOT EXISTS created_at ON relationship TYPE datetime DEFAULT time::now();

DEFINE INDEX IF NOT EXISTS relationship_type_idx ON relationship FIELDS rel_type;

-- ───────────────────────────────────────────────────────────────────────────
-- embedding — vector mirror of `node` content.
--
-- RLS mirrors node's read clause; sync writes performed as the
-- embedding processor's identity (root in bootstrap; record-access
-- with the same held_tags as the owning node at runtime).
-- ───────────────────────────────────────────────────────────────────────────

DEFINE TABLE IF NOT EXISTS embedding SCHEMAFULL
    PERMISSIONS
        FOR select WHERE $auth = NONE
            OR array::len(access_tags) = 0
            OR array::any(access_tags, |$col|
                ($col + ":read") IN $auth.held_tags
                OR ($col + ":modify") IN $auth.held_tags
                OR ($col + ":owner") IN $auth.held_tags)
        FOR create, update, delete WHERE $auth = NONE
            OR array::any(access_tags, |$col|
                ($col + ":modify") IN $auth.held_tags
                OR ($col + ":owner") IN $auth.held_tags);

DEFINE FIELD IF NOT EXISTS node_id ON embedding TYPE record<node>;
DEFINE FIELD IF NOT EXISTS vector ON embedding TYPE array<float>;
DEFINE FIELD IF NOT EXISTS model ON embedding TYPE string;
DEFINE FIELD IF NOT EXISTS access_tags ON embedding TYPE array<string> DEFAULT [];
DEFINE FIELD IF NOT EXISTS created_at ON embedding TYPE datetime DEFAULT time::now();

DEFINE INDEX IF NOT EXISTS embedding_node_idx ON embedding FIELDS node_id;
-- v3 divergence: docs say MTREE; v3.0.5 only accepts HNSW for vector indexes.
DEFINE INDEX IF NOT EXISTS embedding_vector_idx ON embedding FIELDS vector HNSW DIMENSION 768 DIST COSINE;
