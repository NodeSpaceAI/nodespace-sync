//! #13 — pull-path smoke test.
//!
//! Exercises the LIVE SELECT bridge end-to-end against a bootstrapped
//! local SurrealDB instance:
//!
//! 1. Two record-access sessions sign in:
//!    - **Alice** (col:demo:owner) — the writer
//!    - **Bob** (col:demo:owner) — the subscriber
//! 2. Bob runs an [`EventProcessor`] in a background Tokio task,
//!    collecting every applied [`RemoteChange`] into a Vec the main
//!    task can poll.
//! 3. Alice CREATEs / UPDATEs / DELETEs a node tagged `col:demo`.
//! 4. Each cloud event is observed by Bob's subscriber, classified
//!    (Upsert / Delete), and recorded.
//! 5. Echo gate check: Bob does his own push of a node; Bob's pull
//!    stream still fires (cloud notifies every subscriber regardless
//!    of origin), but Bob's [`EchoGuard`] L2 cache (populated by his
//!    [`CloudWriter`]) skips the event before it reaches the apply
//!    closure.
//!
//! Requires the `dev-auth` Cargo feature for SDK signin.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use clap::Parser;
use nodespace_core::Node;
use nodespace_sync::auth::dev::{signup_or_signin, DevAuthConfig};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::pull::{subscribe, EventProcessor, RemoteChange};
use nodespace_sync::push::{CloudWriter, StampedNode, WriteOutcome};
use surrealdb::engine::any;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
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

async fn signin_user(
    args: &Args,
    email: &str,
) -> Result<surrealdb::Surreal<surrealdb::engine::any::Any>> {
    let db = any::connect(&args.endpoint)
        .await
        .with_context(|| format!("connect {}", args.endpoint))?;
    db.use_ns(&args.namespace).use_db(&args.database).await?;
    let _tok = signup_or_signin(
        &db,
        &DevAuthConfig {
            email: email.into(),
            password: "p1".into(),
            held_tags: vec!["col:demo:owner".into()],
            access: "user_access".into(),
            namespace: args.namespace.clone(),
            database: args.database.clone(),
        },
    )
    .await?;
    Ok(db)
}

/// Wait up to `timeout` for the predicate to return true, polling
/// every 50ms. Returns the snapshot of changes if successful.
async fn wait_for(
    changes: &Arc<Mutex<Vec<RemoteChange>>>,
    timeout: Duration,
    predicate: impl Fn(&[RemoteChange]) -> bool,
) -> Result<Vec<RemoteChange>> {
    let start = tokio::time::Instant::now();
    loop {
        let snap = changes.lock().await.clone();
        if predicate(&snap) {
            return Ok(snap);
        }
        if start.elapsed() > timeout {
            return Err(anyhow!(
                "timed out after {:?} waiting for predicate; saw {} changes",
                timeout,
                snap.len()
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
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

    info!("=== signin alice (writer) ===");
    let alice = signin_user(&args, "alice-13-smoke@demo.local").await?;
    let alice_echo = Arc::new(EchoGuard::new());
    let alice_writer = CloudWriter::new(alice, alice_echo.clone());

    info!("=== signin bob (subscriber + own-writer) ===");
    let bob_db = signin_user(&args, "bob-13-smoke@demo.local").await?;
    let bob_echo = Arc::new(EchoGuard::new());
    // Construct bob's writer first (consumes bob_db), then subscribe
    // via writer.db() so we don't clone bob_db (cloning loses auth
    // state in v3 per the #12 finding).
    let bob_writer = CloudWriter::new(bob_db, bob_echo.clone());

    info!("=== bob subscribes to LIVE SELECT FROM node ===");
    let stream = subscribe(bob_writer.db()).await?;

    // Apply closure: record each RemoteChange that passes the echo
    // gate into a shared Vec.
    let changes: Arc<Mutex<Vec<RemoteChange>>> = Arc::new(Mutex::new(Vec::new()));
    let changes_for_apply = changes.clone();
    let apply = move |change: RemoteChange| {
        let changes = changes_for_apply.clone();
        async move {
            changes.lock().await.push(change);
            Ok(())
        }
    };

    let cancel = CancellationToken::new();
    let processor = EventProcessor::new(stream, bob_echo.clone(), apply, cancel.clone());
    let processor_handle = tokio::spawn(processor.run());

    // Give the subscription a beat to settle.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // === 1. Alice CREATE — Bob should observe it
    let node_id = format!("smoke-{}", Uuid::new_v4());
    let stamped = StampedNode::new(
        fake_node(node_id.clone(), "hello from alice", 1),
        vec!["col:demo".into()],
    );
    info!(%node_id, "alice CREATEs node");
    match alice_writer.create_node(&stamped).await? {
        WriteOutcome::Applied { .. } => {}
        WriteOutcome::NotApplied => return Err(anyhow!("alice CREATE NotApplied")),
    }
    let snap = wait_for(&changes, Duration::from_secs(3), |c| {
        c.iter()
            .any(|ch| matches!(ch, RemoteChange::Upsert { node, .. } if node.key() == node_id))
    })
    .await?;
    info!(observed = snap.len(), "bob observed alice's CREATE");

    // === 2. Alice UPDATE — Bob should observe it (cloud_version=2)
    let stamped2 = StampedNode::new(
        fake_node(node_id.clone(), "edited by alice", 2),
        vec!["col:demo".into()],
    );
    info!(%node_id, "alice UPDATEs node");
    alice_writer.update_node(&stamped2, 1).await?;
    let snap = wait_for(&changes, Duration::from_secs(3), |c| {
        c.iter().any(|ch| {
            matches!(ch, RemoteChange::Upsert { cloud_version, node, .. }
                if *cloud_version == 2 && node.key() == node_id)
        })
    })
    .await?;
    info!(observed = snap.len(), "bob observed alice's UPDATE @v2");

    // === 3. Echo gate — Bob does his own push.
    //
    // Bob's own CloudWriter records the new (node_id, version) into
    // his EchoGuard via record_cloud_write. The LIVE notification
    // for the same row arrives at Bob's pull stream (cloud sends it
    // to every subscriber, including the originator), the
    // event_processor consults the echo guard, and skips before
    // reaching the apply closure. Net effect: `changes` doesn't
    // gain an entry for bob's own write.
    let bob_node_id = format!("smoke-bob-{}", Uuid::new_v4());
    let bob_stamped = StampedNode::new(
        fake_node(bob_node_id.clone(), "bob's own write", 1),
        vec!["col:demo".into()],
    );
    let pre_len = changes.lock().await.len();
    info!(%bob_node_id, "bob CREATEs his own node");
    bob_writer.create_node(&bob_stamped).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let post_len = changes.lock().await.len();
    if post_len != pre_len {
        let snap = changes.lock().await.clone();
        let saw_own = snap
            .iter()
            .skip(pre_len)
            .any(|ch| matches!(ch, RemoteChange::Upsert { node, .. } if node.key() == bob_node_id));
        if saw_own {
            return Err(anyhow!(
                "echo gate failed: bob's own write {bob_node_id} round-tripped through pull"
            ));
        }
    }
    info!("echo gate held — bob's own write did NOT round-trip through apply");

    // === 4. Alice DELETE — Bob should observe it
    info!(%node_id, "alice DELETEs node");
    alice_writer.delete_node(&node_id).await?;
    let snap = wait_for(&changes, Duration::from_secs(3), |c| {
        c.iter()
            .any(|ch| matches!(ch, RemoteChange::Delete { id, .. } if id == &node_id))
    })
    .await?;
    info!(observed = snap.len(), "bob observed alice's DELETE");

    // Cleanup
    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), processor_handle).await;
    let _ = bob_writer.delete_node(&bob_node_id).await;

    info!("ALL CHECKS PASSED");
    Ok(())
}
