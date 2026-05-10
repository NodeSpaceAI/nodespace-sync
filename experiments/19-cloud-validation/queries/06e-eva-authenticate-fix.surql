-- #19 ITEM 6 — RECONCILIATION test 1
-- Eva's claim: pre-minted JWT works if AUTHENTICATE returns a thing, not a string.
-- Test Eva's proposed fix:
--   AUTHENTICATE { LET $rec = (SELECT id FROM ONLY type::record($token.id) LIMIT 1);
--                  IF $rec == NONE { THROW "unknown principal" };
--                  RETURN $rec.id }

USE NS exp_19 DB main;

-- Make sure principals:alice exists (created earlier in 06b experiments).
UPSERT principals:alice CONTENT { held_tags: ["principal-row:exp:probe", "col:demo:owner"] };

REMOVE ACCESS IF EXISTS eva_probe_access ON DATABASE;
DEFINE ACCESS eva_probe_access ON DATABASE TYPE RECORD WITH JWT ALGORITHM HS256 KEY 'experiment-secret-do-not-ship-do-not-deploy' AUTHENTICATE { LET $rec = (SELECT id FROM ONLY type::record($token.id) LIMIT 1); IF $rec == NONE { THROW 'unknown principal' }; RETURN $rec.id } DURATION FOR TOKEN 1h, FOR SESSION 1h;

INFO FOR DB;
