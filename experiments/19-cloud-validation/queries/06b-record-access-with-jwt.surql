-- #19 ITEM 6 (continuation) — properly answer $auth vs $token under v3 semantics.
--
-- v3 forces TYPE RECORD WITH JWT (see queries/06-auth-vs-token.surql + transcripts).
-- Set up a minimal `principals` table, an AUTHENTICATE clause that returns the
-- record matching the JWT's `id` claim, and probe both variables.

USE NS exp_19 DB main;

REMOVE ACCESS IF EXISTS probe_access ON DATABASE;

DEFINE TABLE IF NOT EXISTS principals SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS held_tags ON principals TYPE array<string> DEFAULT [];

-- Idempotent test principal.
DELETE principals:alice;
CREATE principals:alice CONTENT { held_tags: ["principal-row:exp:probe"] };

DEFINE ACCESS probe_access ON DATABASE TYPE RECORD WITH JWT ALGORITHM HS256 KEY 'experiment-secret-do-not-ship-do-not-deploy' AUTHENTICATE { RETURN $token.id } DURATION FOR TOKEN 1h, FOR SESSION 1h;

INFO FOR DB;
