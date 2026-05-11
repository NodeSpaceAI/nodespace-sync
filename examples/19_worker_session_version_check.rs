//! #19 ITEM 2 (Path A) — Worker pre-signin `session_version` check.
//!
//! Under Path A, the cross-namespace AUTHENTICATE pattern from ADR-025 is
//! replaced by Worker-side gating: before brokering a signin against the
//! tenant namespace, the Worker queries `platform.auth_links` (using its own
//! root connection) and only proceeds if the user's current `session_version`
//! matches what the desktop client claims it has.
//!
//! This example simulates that flow end-to-end:
//!   1. Set up platform.auth_links + tenant.users (this script plays both the
//!      "Worker" and "SurrealDB" — single process, multiple connections).
//!   2. First signin: client-supplied session_version=1 matches stored
//!      session_version=1 → "Worker" brokers signin → JWT returned.
//!   3. Permission revocation: bump stored session_version to 2.
//!   4. Second signin with client-supplied session_version=1 → "Worker"
//!      detects mismatch → refuses signin → no new JWT.
//!   5. The already-issued JWT from step 2 keeps working until TTL expires
//!      (eventual revocation; bounded by the short DURATION FOR TOKEN per
//!      item 5).
//!
//! Run: cargo run --example 19_worker_session_version_check

use std::collections::HashMap;

use surrealdb::engine::remote::ws::Wss;
use surrealdb::opt::auth::{Record, Root};
use surrealdb::types::SurrealValue;
use surrealdb::Surreal;

fn read_env() -> HashMap<String, String> {
    let s = std::fs::read_to_string(".env").expect("read .env");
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
}

#[derive(serde::Serialize, SurrealValue)]
struct SigninParams {
    email: String,
    pass: String,
}

/// Simulates the Worker. Owns the root connection to BOTH namespaces and
/// gates signin on platform.auth_links.session_version.
async fn worker_check_and_broker_signin(
    host: &str,
    user_email: &str,
    user_pass: &str,
    oauth_subject: &str,
    client_claimed_version: i64,
) -> Result<surrealdb::opt::auth::Token, String> {
    // 1. Worker's privileged connection to platform NS.
    let admin = Surreal::new::<Wss>(host.to_string())
        .await
        .map_err(|e| e.to_string())?;
    let env = read_env();
    admin
        .signin(Root {
            username: env["SURREAL_ROOT_USER"].clone(),
            password: env["SURREAL_ROOT_PASSWORD"].clone(),
        })
        .await
        .map_err(|e| e.to_string())?;
    admin
        .use_ns("platform")
        .use_db("main")
        .await
        .map_err(|e| e.to_string())?;

    // 2. Read stored session_version.
    let mut resp = admin
        .query(
            "SELECT VALUE session_version FROM ONLY auth_links WHERE oauth_subject = $sub LIMIT 1",
        )
        .bind(("sub", oauth_subject.to_string()))
        .await
        .map_err(|e| e.to_string())?;
    let stored: Option<i64> = resp.take(0).map_err(|e| e.to_string())?;

    let stored_version = stored.ok_or_else(|| "no auth_link for this oauth_subject".to_string())?;

    if stored_version != client_claimed_version {
        return Err(format!(
            "session_version mismatch (stored={stored_version}, client_claimed={client_claimed_version}) — refusing to broker signin"
        ));
    }

    // 3. Mismatch passed; broker signin against tenant NS via a fresh client connection.
    let client = Surreal::new::<Wss>(host.to_string())
        .await
        .map_err(|e| e.to_string())?;
    let jwt = client
        .signin(Record {
            namespace: "exp_19".into(),
            database: "main".into(),
            access: "session_v_access".into(),
            params: SigninParams {
                email: user_email.into(),
                pass: user_pass.into(),
            },
        })
        .await
        .map_err(|e| e.to_string())?;

    Ok(jwt)
}

#[tokio::main]
async fn main() {
    let env = read_env();
    let host = env["SURREAL_ENDPOINT_URL"]
        .trim_start_matches("https://")
        .trim_start_matches("wss://")
        .trim_end_matches('/')
        .to_string();

    println!("== Setup: platform.auth_links + tenant.users (as root) ==");
    let admin = Surreal::new::<Wss>(host.clone()).await.expect("connect");
    admin
        .signin(Root {
            username: env["SURREAL_ROOT_USER"].clone(),
            password: env["SURREAL_ROOT_PASSWORD"].clone(),
        })
        .await
        .expect("root signin");

    // Platform NS: auth_links table.
    admin
        .query("DEFINE NAMESPACE IF NOT EXISTS platform; USE NS platform; DEFINE DATABASE IF NOT EXISTS main;")
        .await
        .expect("ns platform");
    admin
        .use_ns("platform")
        .use_db("main")
        .await
        .expect("use platform");
    admin
        .query(
            "REMOVE TABLE IF EXISTS auth_links; \
             DEFINE TABLE auth_links SCHEMAFULL; \
             DEFINE FIELD oauth_subject ON auth_links TYPE string; \
             DEFINE FIELD session_version ON auth_links TYPE int DEFAULT 1; \
             DEFINE INDEX auth_links_subject_idx ON auth_links FIELDS oauth_subject UNIQUE;",
        )
        .await
        .expect("auth_links schema");
    admin
        .query("CREATE auth_links SET oauth_subject = 'oauth:bob-uuid', session_version = 1;")
        .await
        .expect("seed auth_link");

    // Tenant NS: users + session_v_access.
    admin
        .use_ns("exp_19")
        .use_db("main")
        .await
        .expect("use exp_19");
    admin
        .query(
            "REMOVE ACCESS IF EXISTS session_v_access ON DATABASE; \
             REMOVE TABLE IF EXISTS session_v_users; \
             DEFINE TABLE session_v_users SCHEMAFULL \
               PERMISSIONS FOR select WHERE id = $auth FOR create, update, delete WHERE false; \
             DEFINE FIELD email ON session_v_users TYPE string; \
             DEFINE FIELD pass ON session_v_users TYPE string; \
             DEFINE INDEX session_v_email_idx ON session_v_users FIELDS email UNIQUE; \
             DEFINE ACCESS session_v_access ON DATABASE TYPE RECORD \
               SIGNUP { CREATE session_v_users SET email = $email, pass = crypto::argon2::generate($pass) } \
               SIGNIN { SELECT * FROM session_v_users WHERE email = $email AND crypto::argon2::compare(pass, $pass) } \
               DURATION FOR TOKEN 5m, FOR SESSION 5m;",
        )
        .await
        .expect("tenant schema");

    // Bootstrap the user once (idempotent — second run will fail signup, that's fine).
    let bootstrap_client = Surreal::new::<Wss>(host.clone())
        .await
        .expect("client connect");
    let _ = bootstrap_client
        .signup(Record {
            namespace: "exp_19".into(),
            database: "main".into(),
            access: "session_v_access".into(),
            params: SignupParams {
                email: "bob@example.test".into(),
                pass: "shortpass".into(),
            },
        })
        .await;

    // ─── Scenario 1: session_version matches → broker should succeed ───
    println!("\n== Scenario 1: client claims v=1, stored v=1 ==");
    match worker_check_and_broker_signin(
        &host,
        "bob@example.test",
        "shortpass",
        "oauth:bob-uuid",
        1,
    )
    .await
    {
        Ok(_jwt) => println!("   ✅ Worker brokered signin successfully (JWT minted by SurrealDB)"),
        Err(e) => println!("   ❌ Worker refused: {e}"),
    }

    // ─── Revocation: admin bumps session_version ───
    println!("\n== Admin revokes Bob: session_version 1 → 2 ==");
    admin
        .use_ns("platform")
        .use_db("main")
        .await
        .expect("use platform");
    admin
        .query("UPDATE auth_links SET session_version = 2 WHERE oauth_subject = 'oauth:bob-uuid'")
        .await
        .expect("bump session_version");
    println!("   session_version bumped");

    // ─── Scenario 2: client still claims v=1, stored v=2 → broker refuses ───
    println!("\n== Scenario 2: client claims v=1 (stale), stored v=2 ==");
    match worker_check_and_broker_signin(
        &host,
        "bob@example.test",
        "shortpass",
        "oauth:bob-uuid",
        1,
    )
    .await
    {
        Ok(_) => println!("   ❌ Worker incorrectly brokered signin (bug)"),
        Err(e) => println!("   ✅ Worker refused: {e}"),
    }

    // ─── Scenario 3: client refreshes its claim to v=2 → broker accepts ───
    println!("\n== Scenario 3: client refreshes to v=2, stored v=2 ==");
    match worker_check_and_broker_signin(
        &host,
        "bob@example.test",
        "shortpass",
        "oauth:bob-uuid",
        2,
    )
    .await
    {
        Ok(_) => println!("   ✅ Worker brokered signin successfully"),
        Err(e) => println!("   ❌ Worker refused: {e}"),
    }

    println!("\n== Cleanup ==");
    admin.use_ns("exp_19").use_db("main").await.expect("use");
    let _ = admin
        .query("REMOVE TABLE IF EXISTS session_v_users; REMOVE ACCESS IF EXISTS session_v_access ON DATABASE;")
        .await;
    admin.use_ns("platform").use_db("main").await.expect("use");
    let _ = admin.query("REMOVE TABLE IF EXISTS auth_links;").await;
    println!("   done");
}
