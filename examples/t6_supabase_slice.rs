//! T6 — Supabase validation slice (the **M1 gate**, epic
//! NodeSpaceAI/nodespace-sync#88, ADR-036).
//!
//! Proves the *composition* the three experiments only proved in isolation:
//! two local "devices" (separate embedded SurrealDB stores) sync as the **same
//! Supabase user** through [`SupabaseSyncService`]. Device A creates and edits a
//! node; we assert it round-trips to Device B — **push (OCC, PostgREST) → Supabase
//! → Realtime (RLS-filtered) → pull-apply** — with no echo loop and no lost write.
//!
//! This is a live, network + DB integration check (not a unit test). Run it with
//! the seeded `tenant_demo` credentials:
//!
//! ```bash
//! SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co \
//! SUPABASE_ANON_KEY=… SUPABASE_SCHEMA=tenant_demo \
//! SUPABASE_OWNER_EMAIL=t4-owner@example.com SUPABASE_OWNER_PASSWORD=… \
//! RUST_LOG=info cargo run -p nodespace-sync --example t6_supabase_slice
//! ```
//!
//! Exit code 0 + `M1 SLICE: PASS` ⇒ the architecture is validated.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use nodespace_core::{Node, NodeService, NodeUpdate, SqliteStore};
use nodespace_sync::auth::supabase::sign_in_password;
use nodespace_sync::conflict::CloudTimeCache;
use nodespace_sync::echo::{replicated_apply_service, EchoGuard};
use nodespace_sync::pull::realtime::RealtimeConfig;
use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply};
use nodespace_sync::push::postgrest::PostgrestConfig;
use nodespace_sync::push::supabase::{LocalParent, PushNode};
use nodespace_sync::supabase_sync::{SupabaseSyncConfig, SupabaseSyncService};
use nodespace_sync::sync_service::SyncStatus;
use serde_json::json;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::info;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

/// Tables both directions replicate. `relationships` rows (the atomic insert's
/// `member_of` edge) arrive too but are ignored by the node-focused apply.
const TABLES: &[&str] = &["nodes", "relationships"];

fn env(key: &str) -> Result<String> {
    std::env::var(key).with_context(|| format!("missing env var {key}"))
}

/// Pull-apply: write a decoded cloud change to a local `NodeService` tagged
/// `sync-service` so the resulting domain event is L1-skipped on the push side.
struct LocalApply {
    /// `sync-service`-tagged handle (shares the event bus with the user handle).
    ns: Arc<NodeService>,
}

impl ApplySupabase for LocalApply {
    fn apply(
        &self,
        change: RemoteApply,
    ) -> Pin<Box<dyn Future<Output = Result<Option<u64>>> + Send + '_>> {
        let ns = self.ns.clone();
        Box::pin(async move {
            // The LOCAL version each write landed at — the echo key the apply loop
            // records. Never the cloud version: an update lands at
            // `existing.version + 1`, which can sit below it.
            let mut landed = None;
            match change {
                RemoteApply::NodeUpsert { node } => {
                    let core = node.to_core_node();
                    let id = core.id.clone();
                    match ns.get_node(&id).await.ok().flatten() {
                        // Only ever move forward — re-applying an equal/older
                        // version would bump local for no content change and
                        // desync OCC (the echo gate normally filters these; this
                        // is the belt-and-braces guard).
                        Some(existing) if existing.version < core.version => {
                            let updated = ns
                                .update_node(
                                    &id,
                                    existing.version,
                                    NodeUpdate {
                                        content: Some(core.content.clone()),
                                        ..Default::default()
                                    },
                                )
                                .await
                                .map_err(|e| anyhow!(e.to_string()))?;
                            landed = Some(updated.version.max(0) as u64);
                        }
                        Some(_) => {}
                        None => {
                            let created_version = core.version.max(0) as u64;
                            ns.create_node(core)
                                .await
                                .map_err(|e| anyhow!(e.to_string()))?;
                            landed = Some(created_version);
                        }
                    }
                }
                RemoteApply::NodeDelete { id } => {
                    if let Some(existing) = ns.get_node(&id).await.ok().flatten() {
                        ns.delete_node(&id, existing.version)
                            .await
                            .map_err(|e| anyhow!(e.to_string()))?;
                    }
                }
                // Relationships are secondary to the node round-trip the slice
                // proves; membership is created atomically with the node.
                RemoteApply::RelUpsert { .. }
                | RemoteApply::RelDelete { .. }
                | RemoteApply::RelDeleteById { .. } => {}
            }
            Ok(landed)
        })
    }

    /// The slice keeps no cursor and runs no catch-up: a row Realtime could not carry
    /// whole is only reported.
    fn refetch_node(
        &self,
        sync_seq: u64,
        _node_id: Option<String>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            info!(
                sync_seq,
                "slice: a node row arrived incomplete and was not applied"
            );
        })
    }
}

/// A running "device": its user-facing NodeService + the orchestrator task.
struct Device {
    user_ns: Arc<NodeService>,
    status: watch::Receiver<SyncStatus>,
    handle: JoinHandle<Result<()>>,
    // Hold the embedded-store temp dir open for the life of the run.
    _dir: tempfile::TempDir,
}

async fn spawn_device(
    base_url: String,
    anon_key: String,
    schema: String,
    collection: String,
    jwt: String,
    cancel: CancellationToken,
) -> Result<Device> {
    let dir = tempfile::tempdir().context("tempdir")?;
    let mut store = Arc::new(
        SqliteStore::new(dir.path().join("db"))
            .await
            .map_err(|e| anyhow!(e.to_string()))
            .context("init SqliteStore")?,
    );
    let user_ns = Arc::new(
        NodeService::new(&mut store)
            .await
            .map_err(|e| anyhow!(e.to_string()))
            .context("init NodeService")?,
    );
    let sync_ns = Arc::new(replicated_apply_service(&user_ns));
    let echo = Arc::new(EchoGuard::new());

    // The realtime config owns the user JWT; the orchestrator reuses it for the
    // push path, so there is a single source of truth for the acting identity.
    let realtime = RealtimeConfig::new(
        base_url.clone(),
        anon_key.clone(),
        jwt,
        schema.clone(),
        TABLES.iter().map(|s| s.to_string()).collect(),
    );
    let postgrest = PostgrestConfig::new(base_url, anon_key, schema);
    let domain_events = user_ns.subscribe_to_events();

    // Push-side resolver: node_id → cloud-row payload. First push (version 1) has
    // no expected cloud version ⇒ atomic node+member_of into the collection.
    let fetch_ns = user_ns.clone();
    let fetch = move |node_id: String| {
        let ns = fetch_ns.clone();
        let collection = collection.clone();
        async move {
            let Some(node) = ns
                .get_node(&node_id)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
            else {
                return Ok::<Option<PushNode>, anyhow::Error>(None);
            };
            // Only the columns the tenant `nodes` table actually has — `title`
            // and `lifecycle_status` are local-only Core fields the T1 schema
            // doesn't replicate (the pull side defaults them). Sending them makes
            // a direct PATCH fail PGRST204 on the unknown column.
            let row = json!({
                "id": node.id,
                "node_type": node.node_type,
                "content": node.content,
                "properties": node.properties,
                "version": node.version,
                // Carry the writer's edit time so a content UPDATE advances cloud
                // modified_at — the true-LWW (#114) tie-break input.
                "modified_at": node.modified_at.to_rfc3339(),
            });
            let expected = if node.version <= 1 {
                None
            } else {
                Some(node.version - 1)
            };
            let collection_id = expected.is_none().then(|| collection.clone());
            let local_parent_id =
                LocalParent::from_lookup(ns.get_parent(&node_id).await.map(|p| p.map(|n| n.id)));
            Ok(Some(PushNode {
                row,
                expected_cloud_version: expected,
                collection_id,
                version: node.version,
                local_modified_at: node.modified_at,
                local_parent_id,
                local_parent_order: None,
                local_parent_edge_modified_at: None,
            }))
        }
    };

    let svc = SupabaseSyncService::new(SupabaseSyncConfig {
        realtime,
        postgrest,
        echo,
        cloud_time: Arc::new(CloudTimeCache::new()),
        domain_events,
        // Validation slice has no consent surface — sync is always on.
        sync_enabled_rx: tokio::sync::watch::channel(true).1,
        fetch,
        apply: LocalApply { ns: sync_ns },
        session: None,
        external_token_rx: None,
        cancel,
        sync_state: None,
        conflicts: None,
        rls_rejection: None,
        push_failed: None,
        chat_gate: nodespace_sync::chat_policy::ChatGate::by_type_only(),
        built_in_gate: Default::default(),
    });
    let status = svc.subscribe_status();
    let handle = tokio::spawn(svc.run());
    Ok(Device {
        user_ns,
        status,
        handle,
        _dir: dir,
    })
}

async fn wait_connected(rx: &mut watch::Receiver<SyncStatus>) -> Result<()> {
    loop {
        if matches!(*rx.borrow(), SyncStatus::Connected) {
            return Ok(());
        }
        rx.changed()
            .await
            .context("status channel closed before Connected")?;
    }
}

/// Poll a device's local DB until `pred` holds for the node, or timeout.
async fn poll_until(
    ns: &Arc<NodeService>,
    id: &str,
    pred: impl Fn(&Node) -> bool,
    timeout: Duration,
) -> Option<Node> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(n) = ns.get_node(id).await.ok().flatten() {
            if pred(&n) {
                return Some(n);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // surrealdb (ring) + reqwest (aws-lc-rs) + tokio-tungstenite (ring) all link
    // rustls 0.23, leaving its process-level CryptoProvider ambiguous — TLS would
    // panic on first use. Install one explicitly before any network call. The
    // real Supabase daemon (T6-proper) must do the same at its entry point.
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .try_init()
        .ok();

    let base_url = env("SUPABASE_URL")?;
    let anon = env("SUPABASE_ANON_KEY")?;
    let schema = std::env::var("SUPABASE_SCHEMA").unwrap_or_else(|_| "tenant_demo".into());
    let collection = std::env::var("SUPABASE_COLLECTION").unwrap_or_default();

    // Acquire the owner *user* JWT (RLS applies to it). Two ways in:
    //   - SUPABASE_OWNER_JWT — a pre-acquired session (e.g. minted headlessly via
    //     the Auth admin `generate_link` → `verify` flow), or
    //   - SUPABASE_OWNER_EMAIL + SUPABASE_OWNER_PASSWORD — the password grant.
    let jwt = if let Ok(jwt) = std::env::var("SUPABASE_OWNER_JWT") {
        info!("slice: using pre-acquired SUPABASE_OWNER_JWT");
        jwt
    } else {
        let email = env("SUPABASE_OWNER_EMAIL")?;
        let password = env("SUPABASE_OWNER_PASSWORD")?;
        info!(%email, "slice: signing in as owner via password grant");
        sign_in_password(&base_url, &anon, &email, &password)
            .await
            .context("owner sign-in")?
            .access_token
    };

    let cancel = CancellationToken::new();
    let mut a = spawn_device(
        base_url.clone(),
        anon.clone(),
        schema.clone(),
        collection.clone(),
        jwt.clone(),
        cancel.clone(),
    )
    .await
    .context("spawn device A")?;
    let mut b = spawn_device(
        base_url.clone(),
        anon.clone(),
        schema.clone(),
        collection.clone(),
        jwt.clone(),
        cancel.clone(),
    )
    .await
    .context("spawn device B")?;

    wait_connected(&mut a.status)
        .await
        .context("device A connect")?;
    wait_connected(&mut b.status)
        .await
        .context("device B connect")?;
    info!("slice: both devices connected — letting Realtime joins confirm");
    tokio::time::sleep(Duration::from_secs(3)).await;

    let mut ok = true;

    // --- Device A creates a node ---
    let id = Uuid::new_v4().to_string();
    let node = Node {
        id: id.clone(),
        node_type: "text".into(),
        content: "hello from A".into(),
        version: 1,
        created_at: Utc::now(),
        modified_at: Utc::now(),
        properties: json!({}),
        mentions: vec![],
        mentioned_in: vec![],
        title: None,
        lifecycle_status: "active".into(),
    };
    a.user_ns
        .create_node(node)
        .await
        .map_err(|e| anyhow!(e.to_string()))
        .context("A create_node")?;
    info!(%id, "slice: A created node");

    match poll_until(
        &b.user_ns,
        &id,
        |n| n.content == "hello from A",
        Duration::from_secs(20),
    )
    .await
    {
        Some(n) => {
            info!(%id, content = %n.content, version = n.version, "✅ B received the create")
        }
        None => {
            ok = false;
            eprintln!("❌ B never received node {id} (create did not round-trip)");
        }
    }

    // --- Device A edits; assert the update propagates ---
    if ok {
        let cur = a
            .user_ns
            .get_node(&id)
            .await
            .ok()
            .flatten()
            .ok_or_else(|| anyhow!("A lost its own node"))?;
        a.user_ns
            .update_node(
                &id,
                cur.version,
                NodeUpdate {
                    content: Some("edited by A".into()),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| anyhow!(e.to_string()))
            .context("A update_node")?;
        info!(%id, "slice: A edited node");
        match poll_until(
            &b.user_ns,
            &id,
            |n| n.content == "edited by A",
            Duration::from_secs(20),
        )
        .await
        {
            Some(n) => {
                info!(%id, content = %n.content, version = n.version, "✅ B received the edit")
            }
            None => {
                ok = false;
                eprintln!("❌ B never received the edit");
            }
        }
    }

    // --- Echo-loop guard: after settling, versions must be stable (a runaway
    //     push↔pull loop would keep bumping the version unbounded) ---
    if ok {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let a_node = a.user_ns.get_node(&id).await.ok().flatten();
        let b_node = b.user_ns.get_node(&id).await.ok().flatten();
        info!(
            a = ?a_node.as_ref().map(|n| (&n.content, n.version)),
            b = ?b_node.as_ref().map(|n| (&n.content, n.version)),
            "slice: final state"
        );
        if let Some(a_node) = a_node {
            // create=v1, edit=v2. Anything well past that is an echo loop.
            if a_node.version > 3 {
                ok = false;
                eprintln!(
                    "❌ echo loop suspected — A node version={} (expected ~2)",
                    a_node.version
                );
            }
        }
    }

    cancel.cancel();
    let _ = a.handle.await;
    let _ = b.handle.await;

    if ok {
        println!("\nM1 SLICE: PASS — node round-tripped A→cloud→B, edit propagated, no echo loop");
        Ok(())
    } else {
        bail!("M1 SLICE: FAIL — see ❌ above");
    }
}
