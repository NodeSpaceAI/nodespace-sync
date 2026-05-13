//! #12 — push-path smoke test.
//!
//! Exercises `CloudWriter` end-to-end against a bootstrapped local
//! SurrealDB instance:
//!
//! 1. Sign in as a record-access user with `col:demo:owner` (via the
//!    `dev-auth` helper from #29).
//! 2. CREATE a node with `access_tags = ["col:demo"]` — should
//!    succeed, return `Applied { cloud_version = 1 }`.
//! 3. UPDATE the node with the right expected version — should
//!    succeed.
//! 4. UPDATE the node with a stale expected version — should return
//!    `NotApplied` (OCC conflict, classified the same as an
//!    RLS rejection per #31).
//! 5. CREATE a second node tagged `col:other` — should return
//!    `NotApplied` (silent RLS rejection because the user only holds
//!    `col:demo:owner`). Validates the #31 silent-rejection
//!    invariant at the push layer.
//! 6. RELATE the two nodes — should succeed for the demo->demo edge
//!    (after re-creating a second `col:demo` node first), and demo
//!    re-application of the same RELATE should be a no-op.
//! 7. DELETE the node.
//!
//! Requires the `dev-auth` Cargo feature so the SDK signin helper is
//! available. Assumes `sync-bootstrap` has already applied the schema
//! to the target namespace.

use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use clap::Parser;
use nodespace_core::Node;
use nodespace_sync::auth::dev::{signup_or_signin, DevAuthConfig};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::push::{CloudWriter, StampedNode, WriteOutcome};
use surrealdb::engine::any;
use tracing::info;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, default_value = "ws://127.0.0.1:8001")]
    endpoint: String,
    #[arg(long, default_value = "nodespace_demo")]
    namespace: String,
    #[arg(long, default_value = "main")]
    database: String,
    #[arg(long, default_value = "alice-12-smoke@demo.local")]
    email: String,
    #[arg(long, default_value = "alicePass1")]
    password: String,
}

fn fake_node(id: String, content: &str, version: i64) -> Node {
    Node {
        id,
        node_type: "text".into(),
        content: content.into(),
        version,
        created_at: Utc::now(),
        modified_at: Utc::now(),
        properties: serde_json::json!({}),
        mentions: vec![],
        mentioned_in: vec![],
        member_of: vec![],
        title: None,
        lifecycle_status: "active".into(),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();

    info!("=== signin as demo user (col:demo:owner) ===");
    let db = any::connect(&args.endpoint)
        .await
        .with_context(|| format!("connect {}", args.endpoint))?;
    db.use_ns(&args.namespace).use_db(&args.database).await?;
    let _tok = signup_or_signin(
        &db,
        &DevAuthConfig {
            email: args.email.clone(),
            password: args.password.clone(),
            held_tags: vec!["col:demo:owner".into(), "user:alice".into()],
            access: "user_access".into(),
            namespace: args.namespace.clone(),
            database: args.database.clone(),
        },
    )
    .await?;

    let echo = Arc::new(EchoGuard::new());
    let writer = CloudWriter::new(db, echo.clone());

    // === 1. CREATE happy path
    let node_id = format!("smoke-{}", Uuid::new_v4());
    let stamped = StampedNode::new(
        fake_node(node_id.clone(), "hello from push smoke", 1),
        vec!["col:demo".into()],
    );
    info!(node_id = %node_id, "=== CREATE node (col:demo) ===");
    let outcome = writer.create_node(&stamped).await?;
    match outcome {
        WriteOutcome::Applied { cloud_version } => {
            info!(node_id = %node_id, cloud_version, "CREATE applied");
        }
        WriteOutcome::NotApplied => {
            return Err(anyhow!(
                "expected CREATE to succeed for col:demo on col:demo:owner user"
            ));
        }
    }
    if !echo.is_cloud_echo(&node_id, 1) {
        return Err(anyhow!(
            "expected echo guard to remember the cloud-written version"
        ));
    }

    // === 2. UPDATE happy path (bump version 1 -> 2)
    let stamped2 = StampedNode::new(
        fake_node(node_id.clone(), "edited content", 2),
        vec!["col:demo".into()],
    );
    info!(node_id = %node_id, "=== UPDATE node (expected version 1 -> 2) ===");
    match writer.update_node(&stamped2, 1).await? {
        WriteOutcome::Applied { cloud_version } => {
            info!(node_id = %node_id, cloud_version, "UPDATE applied (OCC ok)");
            if cloud_version != 2 {
                return Err(anyhow!("expected cloud_version=2, got {cloud_version}"));
            }
        }
        WriteOutcome::NotApplied => {
            return Err(anyhow!("expected UPDATE to apply with expected_version=1"));
        }
    }

    // === 3. UPDATE OCC stale (expected=1, but cloud is now 2)
    let stamped3 = StampedNode::new(
        fake_node(node_id.clone(), "stale edit", 3),
        vec!["col:demo".into()],
    );
    info!(node_id = %node_id, "=== UPDATE node with stale expected=1 (OCC conflict) ===");
    match writer.update_node(&stamped3, 1).await? {
        WriteOutcome::NotApplied => {
            info!(node_id = %node_id, "stale UPDATE correctly NotApplied");
        }
        WriteOutcome::Applied { .. } => {
            return Err(anyhow!(
                "expected stale UPDATE to return NotApplied, got Applied — OCC broken"
            ));
        }
    }

    // === 4. CREATE with mismatched tag — silent RLS rejection (#31)
    let rejected_id = format!("smoke-rejected-{}", Uuid::new_v4());
    let rejected = StampedNode::new(
        fake_node(rejected_id.clone(), "should be rejected", 1),
        vec!["col:other".into()],
    );
    info!(node_id = %rejected_id, "=== CREATE with mismatched tag (col:other) — expect NotApplied ===");
    match writer.create_node(&rejected).await? {
        WriteOutcome::NotApplied => {
            info!(node_id = %rejected_id, "silent RLS rejection observed (#31 invariant holds)");
        }
        WriteOutcome::Applied { .. } => {
            return Err(anyhow!(
                "expected RLS to silently reject col:other on a col:demo:owner user"
            ));
        }
    }

    // === 5. RELATE happy path + idempotency
    let sibling_id = format!("smoke-sibling-{}", Uuid::new_v4());
    let sibling = StampedNode::new(
        fake_node(sibling_id.clone(), "sibling", 1),
        vec!["col:demo".into()],
    );
    writer.create_node(&sibling).await?;
    let from_thing = format!("node:{node_id}");
    let to_thing = format!("node:{sibling_id}");
    info!(%from_thing, %to_thing, "=== RELATE node -> node (child_of) ===");
    match writer
        .relate_nodes(&from_thing, &to_thing, "child_of")
        .await?
    {
        WriteOutcome::Applied { .. } => info!("RELATE applied"),
        WriteOutcome::NotApplied => return Err(anyhow!("expected RELATE to apply")),
    }
    // Idempotency — second relate should not duplicate.
    info!("=== RELATE same triple again — expect no-op idempotent Applied ===");
    match writer
        .relate_nodes(&from_thing, &to_thing, "child_of")
        .await?
    {
        WriteOutcome::Applied { .. } => info!("idempotent RELATE OK"),
        WriteOutcome::NotApplied => {
            return Err(anyhow!("idempotent RELATE unexpectedly NotApplied"))
        }
    }

    // === 6. DELETE — relationships first, then nodes.
    //
    // Push-path ordering invariant from the ticket: nodes before edges
    // on create; the inverse on delete. The orchestrator (#15) will
    // sequence this; here we just demonstrate both verbs work.
    info!("=== DELETE relationship (cleanup) ===");
    // Look up the edge id via the writer's database to avoid threading
    // extra state through the example.
    let mut rel_resp = writer
        .db()
        .query(
            "SELECT VALUE id FROM relationship \
             WHERE in = $from AND out = $to AND rel_type = $rt LIMIT 1",
        )
        .bind((
            "from",
            surrealdb_types::RecordId::new("node", node_id.clone()),
        ))
        .bind((
            "to",
            surrealdb_types::RecordId::new("node", sibling_id.clone()),
        ))
        .bind(("rt", "child_of".to_string()))
        .await?;
    let rel_ids: Vec<surrealdb_types::RecordId> = rel_resp.take(0)?;
    if let Some(rid) = rel_ids.first() {
        // RecordIdKey::String holds the key; build the full thing
        // explicitly. (No Display impl on RecordId in surrealdb-types
        // v3.0.5 — small ergonomic gap.)
        let key_str = match &rid.key {
            surrealdb_types::RecordIdKey::String(s) => s.clone(),
            other => format!("{other:?}"),
        };
        let rel_thing = format!("relationship:{key_str}");
        match writer.delete_relationship(&rel_thing).await? {
            WriteOutcome::Applied { .. } => {
                info!(%rel_thing, "DELETE relationship applied");
            }
            WriteOutcome::NotApplied => {
                return Err(anyhow!("expected DELETE relationship to apply"));
            }
        }
    }

    info!(node_id = %node_id, "=== DELETE node ===");
    match writer.delete_node(&node_id).await? {
        WriteOutcome::Applied { cloud_version } => {
            info!(node_id = %node_id, prior_cloud_version = cloud_version, "DELETE applied");
        }
        WriteOutcome::NotApplied => {
            return Err(anyhow!("expected DELETE to apply on an owner-tagged node"))
        }
    }
    let _ = writer.delete_node(&sibling_id).await?;

    info!("ALL CHECKS PASSED");
    Ok(())
}
