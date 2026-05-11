//! #19 ITEM 5 (Path A) — kill-switch via short JWT TTL.
//!
//! Under Path A, the kill switch works as: Worker stops brokering signins +
//! existing JWTs expire at TTL. This example verifies the second half — that
//! a JWT with `DURATION FOR TOKEN 30s` is honored, queries succeed during the
//! TTL window, and fail after expiry.
//!
//! Run: cargo run --example 19_short_ttl_kill_switch

use std::collections::HashMap;
use std::time::Duration;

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

#[tokio::main]
async fn main() {
    let env = read_env();
    let host = env["SURREAL_ENDPOINT_URL"]
        .trim_start_matches("https://")
        .trim_start_matches("wss://")
        .trim_end_matches('/')
        .to_string();

    // Set up the short-TTL access as root.
    println!("== Setting up short-TTL access (DURATION FOR TOKEN 30s) ==");
    let root_db = Surreal::new::<Wss>(host.clone())
        .await
        .expect("connect root");
    root_db
        .signin(Root {
            username: env["SURREAL_ROOT_USER"].clone(),
            password: env["SURREAL_ROOT_PASSWORD"].clone(),
        })
        .await
        .expect("root signin");
    root_db.use_ns("exp_19").use_db("main").await.expect("use");
    root_db
        .query(
            "REMOVE ACCESS IF EXISTS shortttl_access ON DATABASE; \
             REMOVE TABLE IF EXISTS shortttl_users; \
             DEFINE TABLE shortttl_users SCHEMAFULL \
               PERMISSIONS FOR select WHERE id = $auth FOR create, update, delete WHERE false; \
             DEFINE FIELD email ON shortttl_users TYPE string; \
             DEFINE FIELD pass ON shortttl_users TYPE string; \
             DEFINE INDEX shortttl_email_idx ON shortttl_users FIELDS email UNIQUE; \
             DEFINE ACCESS shortttl_access ON DATABASE TYPE RECORD \
               SIGNUP { CREATE shortttl_users SET email = $email, pass = crypto::argon2::generate($pass) } \
               SIGNIN { SELECT * FROM shortttl_users WHERE email = $email AND crypto::argon2::compare(pass, $pass) } \
               DURATION FOR TOKEN 30s, FOR SESSION 30s;",
        )
        .await
        .expect("setup");
    println!("   access defined");

    // Signup + signin.
    let db = Surreal::new::<Wss>(host).await.expect("connect user");
    let _ = db
        .signup(Record {
            namespace: "exp_19".into(),
            database: "main".into(),
            access: "shortttl_access".into(),
            params: SignupParams {
                email: "bob@example.test".into(),
                pass: "shortpass".into(),
            },
        })
        .await;
    let _jwt = db
        .signin(Record {
            namespace: "exp_19".into(),
            database: "main".into(),
            access: "shortttl_access".into(),
            params: SigninParams {
                email: "bob@example.test".into(),
                pass: "shortpass".into(),
            },
        })
        .await
        .expect("signin");
    println!("\n== Signin OK ==");

    // Immediate query should succeed.
    let r1 = db.query("RETURN $auth").await;
    println!(
        "T+0  query: {}",
        match &r1 {
            Ok(_) => "OK".to_string(),
            Err(e) => format!("ERR: {e}"),
        }
    );

    // Wait past TTL.
    println!("\n== Sleeping 35s past TTL ==");
    tokio::time::sleep(Duration::from_secs(35)).await;

    // Same session, query should now fail (token expired).
    let r2 = db.query("RETURN $auth").await;
    println!(
        "T+35 query: {}",
        match &r2 {
            Ok(_) => "OK (still alive — TTL not enforced!)".to_string(),
            Err(e) => format!("ERR (expected): {e}"),
        }
    );

    println!("\n== Cleanup ==");
    root_db
        .query("REMOVE TABLE IF EXISTS shortttl_users; REMOVE ACCESS IF EXISTS shortttl_access ON DATABASE;")
        .await
        .expect("cleanup");
}
