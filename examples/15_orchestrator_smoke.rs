//! #15 — full orchestrator smoke.
//!
//! Builds two `CloudSyncService` instances (Alice + Bob) against a
//! bootstrapped local SurrealDB and proves the orchestrator wires
//! push + pull + echo gate correctly:
//!
//! 1. Alice fires a local `DomainEvent::NodeCreated` for a fresh
//!    node. Alice's `CloudSyncService` (push side) picks it up,
//!    `fetch_stamped` resolves to the `StampedNode`, the writer
//!    CREATEs on cloud, `record_cloud_write` updates Alice's echo
//!    cache.
//! 2. Bob's `CloudSyncService` (pull side) sees the LIVE SELECT
//!    event, the gate misses (Bob hasn't written this), the apply
//!    closure records it into Bob's "local DB" (a `Mutex<HashMap>`
//!    stand-in).
//! 3. Bob does his own local-event push. Bob's pull stream still
//!    fires (cloud notifies every subscriber), but Bob's L2 cache —
//!    populated by his writer — skips the apply.
//!
//! The orchestrator owning the spawn / cancellation / status
//! watch-channel is the structural property we want to lock in.
//! `examples/12_push_smoke` and `examples/13_pull_smoke` cover the
//! lower-level primitives end-to-end; this one is the full integration.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use clap::Parser;
use nodespace_core::{DomainEvent, Node};
use nodespace_sync::auth::dev::{signup_or_signin, DevAuthConfig};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::pull::RemoteChange;
use nodespace_sync::push::event_consumer::FetchedStamped;
use nodespace_sync::push::StampedNode;
use nodespace_sync::{CloudSyncConfig, CloudSyncService, SyncStatus};
use surrealdb::engine::any;
use tokio::sync::{broadcast, Mutex};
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

/// Stand-in for a local NodeService — the orchestrator's
/// `fetch_stamped` and `apply` closures read/write through it.
///
/// `applied_ids` records every `RemoteChange` id the apply closure
/// sees. Tracked independently of `nodes` so the echo-gate check
/// can detect a regression that `HashMap::insert`-overwrites a
/// pre-seeded entry (which wouldn't change `nodes.len()` and would
/// otherwise pass as false coverage).
#[derive(Default)]
struct LocalDb {
    nodes: HashMap<String, Node>,
    cloud_versions: HashMap<String, i64>,
    applied_ids: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();

    // === Alice ===
    info!("=== alice: signin + build CloudSyncService ===");
    let alice_db = signin_user(&args, "alice-15-smoke@demo.local").await?;
    let alice_echo = Arc::new(EchoGuard::new());
    let alice_local: Arc<Mutex<LocalDb>> = Arc::new(Mutex::new(LocalDb::default()));
    let (alice_bus, alice_rx) = broadcast::channel::<DomainEvent>(64);
    let alice_cancel = CancellationToken::new();

    // Push fetcher: pull the Node out of Alice's local DB and stamp it.
    let alice_local_for_fetch = alice_local.clone();
    let alice_fetch = move |node_id: String| {
        let local = alice_local_for_fetch.clone();
        async move {
            let l = local.lock().await;
            let Some(node) = l.nodes.get(&node_id).cloned() else {
                return Ok(None);
            };
            let expected = l.cloud_versions.get(&node_id).copied();
            Ok(Some(FetchedStamped {
                stamped: StampedNode::new(node, vec!["col:demo".into()]),
                expected_cloud_version: expected,
            }))
        }
    };

    // Pull apply: write the remote change into Alice's local DB.
    // (Alice should never actually receive her own writes back —
    // that's exactly the echo-gate invariant — so this closure is
    // mostly defensive.)
    let alice_local_for_apply = alice_local.clone();
    let alice_apply = move |change: RemoteChange| {
        let local = alice_local_for_apply.clone();
        async move {
            apply_change(&local, change).await;
            Ok(())
        }
    };

    let alice_svc = CloudSyncService::new(CloudSyncConfig {
        db: alice_db,
        echo: alice_echo.clone(),
        domain_events: alice_rx,
        fetch_stamped: alice_fetch,
        apply: alice_apply,
        cancel: alice_cancel.clone(),
    });
    let mut alice_status = alice_svc.subscribe_status();
    let alice_handle = tokio::spawn(alice_svc.run());

    // === Bob ===
    info!("=== bob: signin + build CloudSyncService ===");
    let bob_db = signin_user(&args, "bob-15-smoke@demo.local").await?;
    let bob_echo = Arc::new(EchoGuard::new());
    let bob_local: Arc<Mutex<LocalDb>> = Arc::new(Mutex::new(LocalDb::default()));
    let (bob_bus, bob_rx) = broadcast::channel::<DomainEvent>(64);
    let bob_cancel = CancellationToken::new();

    let bob_local_for_fetch = bob_local.clone();
    let bob_fetch = move |node_id: String| {
        let local = bob_local_for_fetch.clone();
        async move {
            let l = local.lock().await;
            let Some(node) = l.nodes.get(&node_id).cloned() else {
                return Ok(None);
            };
            let expected = l.cloud_versions.get(&node_id).copied();
            Ok(Some(FetchedStamped {
                stamped: StampedNode::new(node, vec!["col:demo".into()]),
                expected_cloud_version: expected,
            }))
        }
    };
    let bob_local_for_apply = bob_local.clone();
    let bob_apply = move |change: RemoteChange| {
        let local = bob_local_for_apply.clone();
        async move {
            apply_change(&local, change).await;
            Ok(())
        }
    };

    let bob_svc = CloudSyncService::new(CloudSyncConfig {
        db: bob_db,
        echo: bob_echo.clone(),
        domain_events: bob_rx,
        fetch_stamped: bob_fetch,
        apply: bob_apply,
        cancel: bob_cancel.clone(),
    });
    let mut bob_status = bob_svc.subscribe_status();
    let bob_handle = tokio::spawn(bob_svc.run());

    // Wait for both services to reach Connected.
    wait_for_status(&mut alice_status, SyncStatus::Connected, "alice").await?;
    wait_for_status(&mut bob_status, SyncStatus::Connected, "bob").await?;

    // === 1. Alice creates a node — push → bob's pull observes ===
    let node_id = format!("smoke-{}", Uuid::new_v4());
    {
        let mut l = alice_local.lock().await;
        l.nodes.insert(
            node_id.clone(),
            fake_node(node_id.clone(), "hi from alice", 1),
        );
    }
    info!(%node_id, "alice fires DomainEvent::NodeCreated");
    alice_bus
        .send(DomainEvent::NodeCreated {
            node_id: node_id.clone(),
            node_type: "text".into(),
            source_client_id: Some("alice-local".into()),
        })
        .map_err(|e| anyhow!("alice broadcast send failed: {e}"))?;

    // Wait for bob to see it in his local DB.
    {
        let want_id = node_id.clone();
        wait_until(Duration::from_secs(5), || {
            let local = bob_local.clone();
            let want = want_id.clone();
            async move { local.lock().await.nodes.contains_key(&want) }
        })
        .await
        .context("bob never observed alice's CREATE")?;
    }
    info!(%node_id, "bob's local DB now carries alice's node");

    // === 2. Bob fires his own CREATE — his own write must NOT
    //    round-trip through his apply closure (echo gate). ===
    //
    // We assert on `applied_ids` rather than `nodes.len()`: a
    // regression where the apply closure ran and HashMap-inserted
    // the same bob_node_id would overwrite-in-place and leave len()
    // unchanged (false-coverage trap). `applied_ids` grows
    // monotonically per apply call, so it catches the regression.
    let bob_node_id = format!("smoke-bob-{}", Uuid::new_v4());
    {
        let mut l = bob_local.lock().await;
        l.nodes.insert(
            bob_node_id.clone(),
            fake_node(bob_node_id.clone(), "bob's own", 1),
        );
    }
    let applied_before = bob_local.lock().await.applied_ids.clone();
    info!(%bob_node_id, "bob fires his own NodeCreated");
    bob_bus
        .send(DomainEvent::NodeCreated {
            node_id: bob_node_id.clone(),
            node_type: "text".into(),
            source_client_id: Some("bob-local".into()),
        })
        .map_err(|e| anyhow!("bob broadcast send failed: {e}"))?;

    // Wait for the cloud write to settle (push side).
    tokio::time::sleep(Duration::from_millis(600)).await;
    let applied_after = bob_local.lock().await.applied_ids.clone();
    let new_applies = &applied_after[applied_before.len()..];
    let echoed_own = new_applies.iter().any(|id| id == &bob_node_id);
    if echoed_own {
        return Err(anyhow!(
            "echo gate failed: bob's own write round-tripped through apply (new applies: {:?})",
            new_applies
        ));
    }
    info!(
        new_applies = new_applies.len(),
        "echo gate held — bob's own write did NOT reach apply closure"
    );

    // === Shutdown ===
    info!("=== shutting down both services ===");
    alice_cancel.cancel();
    bob_cancel.cancel();

    let _ = tokio::time::timeout(Duration::from_secs(3), alice_handle).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), bob_handle).await;

    info!("ALL CHECKS PASSED");
    Ok(())
}

async fn apply_change(local: &Arc<Mutex<LocalDb>>, change: RemoteChange) {
    let mut l = local.lock().await;
    match change {
        RemoteChange::Upsert {
            node,
            cloud_version,
        } => {
            let core = node.to_core_node();
            l.applied_ids.push(core.id.clone());
            l.cloud_versions.insert(core.id.clone(), cloud_version);
            l.nodes.insert(core.id.clone(), core);
        }
        RemoteChange::Delete { id, .. } => {
            l.applied_ids.push(id.clone());
            l.nodes.remove(&id);
            l.cloud_versions.remove(&id);
        }
    }
}

async fn wait_for_status(
    rx: &mut tokio::sync::watch::Receiver<SyncStatus>,
    target: SyncStatus,
    who: &str,
) -> Result<()> {
    let start = tokio::time::Instant::now();
    loop {
        if *rx.borrow() == target {
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(5) {
            return Err(anyhow!(
                "{who} never reached {target:?}; last = {:?}",
                *rx.borrow()
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_until<F, Fut>(timeout: Duration, predicate: F) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = tokio::time::Instant::now();
    loop {
        if predicate().await {
            return Ok(());
        }
        if start.elapsed() > timeout {
            return Err(anyhow!("timed out after {:?}", timeout));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
