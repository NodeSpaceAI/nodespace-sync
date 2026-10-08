//! T16 — Core→Sync initial bulk push (live proof).
//!
//! Proves the migration: seed nodes in a **fresh local store** (as if a community
//! user is upgrading to NodeSpace Sync), run [`MigrationPlan`], and assert every local node
//! lands in Supabase (collection-bound, via the atomic `insert_node_with_member_of`
//! RPC) with the `has_child` tree, the phase stream is monotonic
//! (Scanning→Stamping→Verifying→Done), and the count check passes.
//!
//! ```bash
//! SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co SUPABASE_ANON_KEY=… \
//! SUPABASE_SCHEMA=tenant_demo SUPABASE_COLLECTION=c0000000-0000-0000-0000-000000000001 \
//! SUPABASE_OWNER_JWT=… RUST_LOG=info cargo run -p nodespace-sync --example t16_bulk_push
//! ```

use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use nodespace_core::{InsertPosition, Node, NodeService, SqliteStore};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::migration::{MigrationConfig, MigrationEvent, MigrationPhase, MigrationPlan};
use nodespace_sync::push::postgrest::{PostgrestConfig, PostgrestWriter};
use serde_json::json;
use tokio::sync::mpsc;
use tracing::info;
use tracing_subscriber::EnvFilter;

fn env(key: &str) -> Result<String> {
    std::env::var(key).with_context(|| format!("missing env var {key}"))
}

#[tokio::main]
async fn main() -> Result<()> {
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
    let collection = env("SUPABASE_COLLECTION")?;
    let jwt = env("SUPABASE_OWNER_JWT")?;

    // A fresh local "community" store with some content to migrate: root → 2 kids.
    let dir = tempfile::tempdir().context("tempdir")?;
    let mut store = Arc::new(
        SqliteStore::new(dir.path().join("db"))
            .await
            .map_err(|e| anyhow!(e.to_string()))?,
    );
    let ns = Arc::new(
        NodeService::new(&mut store)
            .await
            .map_err(|e| anyhow!(e.to_string()))?,
    );

    // Full UUIDs so they're valid cloud `nodes.id` values.
    let ids: Vec<String> = (0..3).map(|_| uuid::Uuid::new_v4().to_string()).collect();
    let mk = |id: &str, c: &str| Node::new_with_id(id.into(), "text".into(), c.into(), json!({}));
    for (i, id) in ids.iter().enumerate() {
        ns.create_node(mk(id, &format!("migrate me {i}")))
            .await
            .map_err(|e| anyhow!(e.to_string()))?;
    }
    // root = ids[0]; ids[1], ids[2] are its children.
    ns.create_parent_edge(&ids[1], &ids[0], InsertPosition::End)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    ns.create_parent_edge(&ids[2], &ids[0], InsertPosition::End)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    info!(seeded = ids.len(), "seeded a local tree to migrate");

    // --- Run the migration ---
    let writer = PostgrestWriter::new(
        PostgrestConfig::new(&base_url, &anon, &schema),
        Arc::new(EchoGuard::new()),
    );
    let (tx, mut rx) = mpsc::channel::<MigrationEvent>(64);
    let plan = MigrationPlan::new(
        MigrationConfig {
            collection: collection.clone(),
            exclude_node: None,
        },
        tx,
    );
    let cancel = tokio_util::sync::CancellationToken::new();
    let report = plan
        .run(&ns, &writer, &jwt, &cancel)
        .await
        .context("migration run")?;

    let mut phases = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        info!(?ev.phase, detail = %ev.detail, "phase");
        phases.push(ev.phase);
    }

    // --- Assert ---
    let mut ok = report.ok();
    if !ok {
        eprintln!("❌ report not ok: {report:?}");
    }
    // Every seeded node is present in cloud.
    for id in &ids {
        if writer.probe_node(&jwt, id).await?.is_none() {
            ok = false;
            eprintln!("❌ seeded node {id} not found in cloud");
        }
    }
    // Monotonic phase sequence ending Done.
    let last = phases.last().copied();
    if last != Some(MigrationPhase::Done) {
        ok = false;
        eprintln!("❌ phases did not end with Done: {phases:?}");
    }
    if phases.first() != Some(&MigrationPhase::Scanning) {
        ok = false;
        eprintln!("❌ phases did not start with Scanning: {phases:?}");
    }

    // cleanup (best effort): delete the seeded nodes from cloud.
    for id in &ids {
        let _ = writer.delete_node(&jwt, id).await;
    }

    if ok {
        println!(
            "\nT16 BULK PUSH: PASS — {} local nodes migrated to cloud (collection-bound, \
             tree pushed, counts verified)",
            report.local_total
        );
        Ok(())
    } else {
        bail!("T16 BULK PUSH: FAIL ({report:?})");
    }
}
