//! T9 — reconnect replay (offline catch-up) live proof.
//!
//! Realtime only delivers while connected. This proves the daemon's
//! reconnect-replay path: a change made to cloud **while a device was offline**
//! (here: a direct PostgREST insert, as if another device wrote it) is caught up
//! purely by `replay_nodes_since(cursor)` → local apply → cursor advance — no
//! live subscription involved.
//!
//! ```bash
//! SUPABASE_URL=… SUPABASE_ANON_KEY=… SUPABASE_SCHEMA=tenant_demo \
//! SUPABASE_OWNER_JWT=… \
//! RUST_LOG=info cargo run -p nodespace-sync --example t9_reconnect_replay
//! ```

use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use nodespace_core::{NodeService, SqliteStore};
use nodespace_sync::echo::{replicated_apply_service, EchoGuard};
use nodespace_sync::pull::replay::{replay_nodes_since, OverlapState};
use nodespace_sync::pull::supabase::RemoteApply;
use nodespace_sync::push::postgrest::{InsertNodeOutcome, PostgrestConfig, PostgrestWriter};
use serde_json::json;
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
    let collection = std::env::var("SUPABASE_COLLECTION").unwrap_or_default();
    let jwt = env("SUPABASE_OWNER_JWT")?;

    // A local "device" that is OFFLINE — no live sync running.
    let dir = tempfile::tempdir().context("tempdir")?;
    let mut store = Arc::new(
        SqliteStore::new(dir.path().join("db"))
            .await
            .map_err(|e| anyhow!(e.to_string()))?,
    );
    let local = Arc::new(replicated_apply_service(
        &NodeService::new(&mut store)
            .await
            .map_err(|e| anyhow!(e.to_string()))?,
    ));

    // --- A change lands in cloud while we're offline (another writer) ---
    let writer = PostgrestWriter::new(
        PostgrestConfig::new(&base_url, &anon, &schema),
        Arc::new(EchoGuard::new()),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let node =
        json!({ "id": id, "node_type": "text", "content": "made while offline", "version": 1 });
    let o = writer
        .insert_node_with_member_of(&jwt, &node, &collection, 1)
        .await?;
    if !matches!(o, InsertNodeOutcome::Inserted { .. }) {
        bail!("seed cloud insert not applied: {o:?}");
    }
    info!(%id, "offline: a node was created in cloud by another writer");

    // Local device has NOT seen it (it was offline).
    assert!(
        local.get_node(&id).await.ok().flatten().is_none(),
        "precondition: offline device must not have the node yet"
    );

    // --- Reconnect: replay from cursor 0, apply locally, advance cursor ---
    let http = reqwest::Client::new();
    let (applies, new_cursor, _) = replay_nodes_since(
        &http,
        &base_url,
        &anon,
        &schema,
        &jwt,
        Some(0),
        OverlapState::default(),
    )
    .await
    .context("reconnect replay")?;
    for change in applies {
        if let RemoteApply::NodeUpsert { node } = change {
            let core = node.to_core_node();
            if local.get_node(&core.id).await.ok().flatten().is_none() {
                local
                    .create_node(core)
                    .await
                    .map_err(|e| anyhow!(e.to_string()))?;
            }
        }
    }
    info!(cursor = ?new_cursor, "reconnect: replay applied");

    // --- Assert catch-up ---
    let mut ok = true;
    match local.get_node(&id).await.ok().flatten() {
        Some(n) if n.content == "made while offline" => {
            info!(%id, "✅ offline device caught up via replay (content + node present)")
        }
        other => {
            ok = false;
            eprintln!("❌ replay did not catch up: {other:?}");
        }
    }
    if new_cursor.unwrap_or(0) == 0 {
        ok = false;
        eprintln!("❌ cursor did not advance past 0");
    }

    // cleanup
    let _ = writer.delete_node(&jwt, &id).await;

    if ok {
        println!("\nT9 RECONNECT REPLAY: PASS — offline change caught up via cursor replay");
        Ok(())
    } else {
        bail!("T9 RECONNECT REPLAY: FAIL");
    }
}
