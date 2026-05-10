//! #19 ITEM 6 — record-based signup/signin to probe $token vs $auth.
//!
//! Experiment harness only — not production code. `.unwrap()`/`.expect()` usage is intentional.
//!
//! Lets SurrealDB itself mint the JWT (via SIGNUP/SIGNIN clauses on a RECORD
//! access), then queries `RETURN { token: $token, auth: $auth, session: $session }`
//! from inside the authenticated session to see definitively where JWT claims
//! and the auth record each live.
//!
//! Reads creds from `.env` at the crate root.
//! Run: cargo run --example 19_record_signin_probe

use std::collections::HashMap;

use surrealdb::engine::remote::ws::Wss;
use surrealdb::opt::auth::Record;
use surrealdb::types::SurrealValue;
use surrealdb::Surreal;

fn read_env() -> HashMap<String, String> {
    let path = std::env::current_dir().unwrap().join(".env");
    let s = std::fs::read_to_string(&path).expect("read .env");
    let mut m = HashMap::new();
    for line in s.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            m.insert(
                k.into(),
                v.trim().trim_matches('\'').trim_matches('"').into(),
            );
        }
    }
    m
}

#[derive(serde::Serialize, SurrealValue)]
struct SignupParams {
    email: String,
    pass: String,
    held_tags: Vec<String>,
}

#[derive(serde::Serialize, SurrealValue)]
struct SigninParams {
    email: String,
    pass: String,
}

#[tokio::main]
async fn main() {
    let env = read_env();
    let host = env["SURREAL_ENDPOINT_URL"]
        .trim_start_matches("https://")
        .trim_start_matches("wss://")
        .trim_end_matches('/')
        .to_string();

    let db = Surreal::new::<Wss>(host).await.expect("connect");

    // signup: SurrealDB runs the SIGNUP block, creates the row, mints a JWT.
    // Re-runs collide with the unique email index — that's fine, we'll just signin.
    let signup_res = db
        .signup(Record {
            namespace: "exp_19".into(),
            database: "main".into(),
            access: "user_access".into(),
            params: SignupParams {
                email: "alice@example.test".into(),
                pass: "wonderland".into(),
                held_tags: vec!["col:demo:owner".into(), "user:alice".into()],
            },
        })
        .await;
    match &signup_res {
        Ok(_) => println!("signup OK (new user created)"),
        Err(e) => println!("signup err (likely already exists): {e}"),
    }

    // signin: works whether or not signup just succeeded. Returns a JWT and
    // the connection is now authenticated as the user record.
    let _jwt = db
        .signin(Record {
            namespace: "exp_19".into(),
            database: "main".into(),
            access: "user_access".into(),
            params: SigninParams {
                email: "alice@example.test".into(),
                pass: "wonderland".into(),
            },
        })
        .await
        .expect("signin");
    println!("signin OK\n");

    // The session is authenticated. Probe what's in $token, $auth, $session.
    let mut resp = db
        .query("RETURN { token: $token, auth: $auth, session: $session }")
        .await
        .expect("query");
    let v: surrealdb::types::Value = resp.take(0).expect("take");
    println!("== $token / $auth / $session ==");
    println!(
        "{}",
        serde_json::to_string_pretty(&v).unwrap_or_else(|_| format!("{v:?}"))
    );

    // Probe: try $auth.held_tags DIRECTLY (Eva's claim) and via subquery (mine).
    let mut resp2 = db
        .query("RETURN { direct: $auth.held_tags, subquery: (SELECT VALUE held_tags FROM ONLY $auth) };")
        .await
        .expect("auth-field probe");
    let v: surrealdb::types::Value = resp2.take(0).expect("take");
    println!("\n== $auth.held_tags direct vs subquery ==");
    println!(
        "{}",
        serde_json::to_string_pretty(&v).unwrap_or_else(|_| format!("{v:?}"))
    );

    // Now define a probe table with RLS using the subquery pattern, and verify
    // it filters correctly under the authenticated session.
    // RLS table setup must happen as ROOT (record-scope users can't DEFINE TABLE).

    // Insert one row as ROOT (need to bypass) — actually we're authed as user.
    // The user can't INSERT (false). Let's just verify SELECT visibility from
    // the authed session AFTER root inserts a row. We'll do this from a second
    // root connection.
    println!("\n== Setting up RLS test row via root ==");
    let host = env["SURREAL_ENDPOINT_URL"]
        .trim_start_matches("https://")
        .trim_start_matches("wss://")
        .trim_end_matches('/')
        .to_string();
    let root_db = Surreal::new::<Wss>(host).await.expect("connect root");
    root_db
        .signin(surrealdb::opt::auth::Root {
            username: env["SURREAL_ROOT_USER"].clone(),
            password: env["SURREAL_ROOT_PASSWORD"].clone(),
        })
        .await
        .expect("root signin");
    root_db
        .use_ns("exp_19")
        .use_db("main")
        .await
        .expect("root use");
    root_db
        .query(
            "REMOVE TABLE IF EXISTS rls_always; \
             DEFINE TABLE rls_always SCHEMAFULL \
               PERMISSIONS FOR select WHERE true FOR create, update, delete WHERE false; \
             DEFINE FIELD body ON rls_always TYPE string; \
             REMOVE TABLE IF EXISTS rls_authcheck; \
             DEFINE TABLE rls_authcheck SCHEMAFULL \
               PERMISSIONS FOR select WHERE $auth IS NOT NONE FOR create, update, delete WHERE false; \
             DEFINE FIELD body ON rls_authcheck TYPE string; \
             REMOVE TABLE IF EXISTS rls_subquery; \
             DEFINE TABLE rls_subquery SCHEMAFULL \
               PERMISSIONS FOR select WHERE 'col:demo:owner' IN (SELECT VALUE held_tags FROM ONLY $auth) FOR create, update, delete WHERE false; \
             DEFINE FIELD body ON rls_subquery TYPE string; \
             CREATE rls_always CONTENT { body: 'always-row' }; \
             CREATE rls_authcheck CONTENT { body: 'auth-row' }; \
             CREATE rls_subquery CONTENT { body: 'sub-row' };",
        )
        .await
        .expect("root setup");

    for table in &["rls_always", "rls_authcheck", "rls_subquery"] {
        let q = format!("SELECT * FROM {};", table);
        let mut r = db.query(&q).await.expect("select rls");
        let v: surrealdb::types::Value = r.take(0).expect("take");
        println!(
            "\n== {} (authed user SELECT) ==\n{}",
            table,
            serde_json::to_string_pretty(&v).unwrap_or_else(|_| format!("{v:?}"))
        );
    }
}
