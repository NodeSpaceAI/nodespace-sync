-- #19 ITEM 6 (final attempt) — TYPE RECORD access with SIGNUP/SIGNIN clauses.
--
-- Approach: instead of pre-minting a JWT (which v3 rejects for reasons we
-- couldn't pin down), define an access that lets SurrealDB itself mint the
-- JWT during signup/signin. The Rust SDK's `Record` auth path uses this flow.
-- Once a session is established, query $token / $auth / $session to see
-- definitively where JWT claims and the auth record each surface.

USE NS exp_19 DB main;

REMOVE ACCESS IF EXISTS user_access ON DATABASE;
REMOVE TABLE IF EXISTS users;

DEFINE TABLE users SCHEMAFULL PERMISSIONS FOR select WHERE id = $auth FOR create, update, delete WHERE false;
DEFINE FIELD email ON users TYPE string ASSERT string::is_email($value);
DEFINE FIELD pass ON users TYPE string;
DEFINE FIELD held_tags ON users TYPE array<string> DEFAULT [];
DEFINE INDEX users_email_idx ON users FIELDS email UNIQUE;

DEFINE ACCESS user_access ON DATABASE TYPE RECORD SIGNUP { CREATE users SET email = $email, pass = crypto::argon2::generate($pass), held_tags = $held_tags } SIGNIN { SELECT * FROM users WHERE email = $email AND crypto::argon2::compare(pass, $pass) } DURATION FOR TOKEN 1h, FOR SESSION 1h;

INFO FOR DB;
