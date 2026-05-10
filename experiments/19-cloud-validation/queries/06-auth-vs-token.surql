-- #19 ITEM 6 — `$auth` vs `$token` for TYPE JWT access.
-- See README.md for context. Each statement is single-line because the
-- surreal-CLI REPL submits on every newline.
--
-- Cleanup at end drops the experiment namespace.

DEFINE NAMESPACE IF NOT EXISTS exp_19;
USE NS exp_19;
DEFINE DATABASE IF NOT EXISTS main;
USE DB main;

DEFINE ACCESS IF NOT EXISTS probe_access ON DATABASE TYPE JWT ALGORITHM HS256 KEY 'experiment-secret-do-not-ship-do-not-deploy' DURATION FOR SESSION 1h;

DEFINE TABLE IF NOT EXISTS probe_via_token SCHEMAFULL PERMISSIONS FOR select WHERE "exp:probe" IN $token.held_tags FOR create, update, delete WHERE false;
DEFINE TABLE IF NOT EXISTS probe_via_auth  SCHEMAFULL PERMISSIONS FOR select WHERE "exp:probe" IN $auth.held_tags FOR create, update, delete WHERE false;

DEFINE FIELD IF NOT EXISTS marker ON probe_via_token TYPE string;
DEFINE FIELD IF NOT EXISTS marker ON probe_via_auth  TYPE string;

DELETE FROM probe_via_token;
DELETE FROM probe_via_auth;

CREATE probe_via_token CONTENT { marker: "via_token_visible_when_token_works" };
CREATE probe_via_auth  CONTENT { marker: "via_auth_visible_when_auth_works"  };

SELECT * FROM probe_via_token;
SELECT * FROM probe_via_auth;

INFO FOR DB;
