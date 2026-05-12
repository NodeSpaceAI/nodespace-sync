//! #29 part 1 — dev signup helper smoke test.
//!
//! Run against a SurrealDB instance that has had `sync-bootstrap` applied
//! (Path A DDL — `person`, `user_access`, `node`, …). Signs up Alice
//! with `col:demo:owner` held tags, then re-runs to prove the
//! signup_or_signin idempotency fallthrough. Finally creates a node
//! and checks that the silently-rejected-write detection (per #31
//! finding) works.
//!
//! Requires the `dev-auth` Cargo feature.
//!
//! Example invocations:
//! ```text
//! cargo run --example 29_dev_signup_smoke --features dev-auth -- \
//!     --endpoint ws://127.0.0.1:8001 --namespace nodespace_demo --database main
//! ```

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use nodespace_sync::auth::dev::{signup_or_signin, DevAuthConfig};
use surrealdb::engine::any;
use tracing::info;
use tracing_subscriber::EnvFilter;

/// Capability tag the smoke user is signed up with and is asserted to
/// hold post-signin. Lifted to a constant so the seed and the
/// expectation can't drift apart.
const EXPECTED_OWNER_TAG: &str = "col:demo:owner";
const USER_TAG: &str = "user:alice";

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, default_value = "ws://127.0.0.1:8001")]
    endpoint: String,
    #[arg(long, default_value = "nodespace_demo")]
    namespace: String,
    #[arg(long, default_value = "main")]
    database: String,
    #[arg(long, default_value = "alice-29-smoke@demo.local")]
    email: String,
    #[arg(long, default_value = "alicePass1")]
    password: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    let config = DevAuthConfig {
        email: args.email.clone(),
        password: args.password.clone(),
        held_tags: vec![EXPECTED_OWNER_TAG.to_string(), USER_TAG.to_string()],
        access: "user_access".to_string(),
        namespace: args.namespace.clone(),
        database: args.database.clone(),
    };

    // === Run 1: signup-or-signin against a fresh email ===
    info!("=== run 1: first call (may create or signin depending on prior state) ===");
    let db = any::connect(&args.endpoint)
        .await
        .with_context(|| format!("connect {}", args.endpoint))?;
    db.use_ns(&args.namespace).use_db(&args.database).await?;
    let _tok1 = signup_or_signin(&db, &config).await?;
    info!("run 1 returned a session token");

    // Probe the session: $auth.held_tags should be populated. Use the
    // subquery form from #19 — it's the empirically-stable shape and
    // returns a single VALUE (avoiding "multiple results" deserialization).
    let mut resp = db.query("SELECT VALUE held_tags FROM ONLY $auth").await?;
    let tags: Vec<String> = resp.take(0)?;
    info!(?tags, "run 1: $auth.held_tags");
    if !tags.iter().any(|t| t == EXPECTED_OWNER_TAG) {
        return Err(anyhow!(
            "expected {EXPECTED_OWNER_TAG} in $auth.held_tags; got {tags:?}"
        ));
    }

    // === Run 2: idempotent fallthrough on second call ===
    info!("=== run 2: second call must succeed via signin fallthrough ===");
    let db2 = any::connect(&args.endpoint).await?;
    db2.use_ns(&args.namespace).use_db(&args.database).await?;
    let _tok2 = signup_or_signin(&db2, &config).await?;
    info!("run 2 returned a session token (idempotent OK)");

    // === Silent-rejection check (per #31 finding) ===
    // The authed user can't CREATE a node with mismatched access_tags
    // because the RLS clause on `node` requires :modify/:owner.
    // Test: try to CREATE a node tagged `col:other` (user only holds col:demo).
    // Expected: query returns OK with an empty result array.
    info!("=== silent-rejection check: CREATE node with mismatched tag ===");
    let mut resp = db2
        .query("CREATE node:n_smoke_rejected SET node_type='text', content='nope', access_tags=['col:other'];")
        .await?;
    let created: Vec<serde_json::Value> = resp.take(0).unwrap_or_default();
    info!(rows = created.len(), "CREATE with mismatched tag returned");
    if !created.is_empty() {
        return Err(anyhow!(
            "expected silent RLS rejection (0 rows) but got {} row(s)",
            created.len()
        ));
    }

    // Positive check: CREATE with a matching tag — should succeed.
    info!("=== positive check: CREATE node with matching tag ===");
    let mut resp = db2
        .query(
            "CREATE node:n_smoke_ok SET node_type='text', content='ok', access_tags=['col:demo'];",
        )
        .await?;
    let created: Vec<serde_json::Value> = resp.take(0).unwrap_or_default();
    info!(rows = created.len(), "CREATE with matching tag returned");
    if created.is_empty() {
        return Err(anyhow!(
            "expected 1 row created with matching tag, got 0 — RLS may have changed"
        ));
    }

    // Cleanup
    db2.query("DELETE node:n_smoke_ok; DELETE node:n_smoke_rejected;")
        .await?;

    info!("ALL CHECKS PASSED");
    Ok(())
}
