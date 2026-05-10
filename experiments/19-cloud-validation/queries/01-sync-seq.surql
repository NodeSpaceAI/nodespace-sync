-- #19 ITEM 1 — sync_seq auto-increment.
--
-- The reconnect Phase 3 does:  SELECT * FROM node WHERE sync_seq > $cursor
-- so sync_seq must be:
--   (a) populated server-side on every write
--   (b) strictly monotonic across concurrent writers
--
-- Try Option A first (sequence::next()), fall back to Option C (time::micros()).
-- Concurrency is tested in a separate harness (see harness/01-concurrent-insert.sh).
--
-- This script just sets up: a `node_a` table using sequence::next, a `node_c`
-- table using time::micros. Both have a sync_seq field.

USE NS exp_19 DB main;

-- Option A — named sequence + sequence::next()
DEFINE SEQUENCE IF NOT EXISTS sync_seq_a;
DEFINE TABLE IF NOT EXISTS node_a SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS body ON node_a TYPE string;
-- Note: bareword form `sequence::nextval(sync_seq_a)` fails with "Incorrect arguments"; string-quoted form required.
DEFINE FIELD IF NOT EXISTS sync_seq ON node_a TYPE int VALUE $before OR sequence::nextval('sync_seq_a') READONLY;

-- Option C — time::micros()
DEFINE TABLE IF NOT EXISTS node_c SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS body ON node_c TYPE string;
DEFINE FIELD IF NOT EXISTS sync_seq ON node_c TYPE int VALUE $before OR time::micros() READONLY;

-- Sanity: insert one row in each, observe sync_seq populated.
DELETE FROM node_a;
DELETE FROM node_c;
CREATE node_a CONTENT { body: "first-a" };
CREATE node_c CONTENT { body: "first-c" };

SELECT id, sync_seq, body FROM node_a;
SELECT id, sync_seq, body FROM node_c;

INFO FOR DB;
