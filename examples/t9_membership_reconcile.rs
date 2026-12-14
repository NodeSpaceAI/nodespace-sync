//! T9 — membership reconciliation (live proof).
//!
//! Realtime only streams post-join changes and cursor replay only ever *adds*
//! rows with `sync_seq > cursor`. So a collection **gained** while offline (its
//! rows predate the cursor) is invisible to both — reconnect must diff the user's
//! live membership against the last-known set and replay the gained collections.
//!
//! This proves the lib-level pieces end-to-end against a real project:
//!   1. `my_collection_ids()` RPC (nodespace-cloud#19) returns the caller's set.
//!   2. A fresh device with `known = []` computes the whole set as *gained* and a
//!      replay catches up a node it never saw live.
//!   3. A phantom collection in `known` (not in current) is computed as *lost*
//!      (the daemon drops that collection's local subtree — see `cloud_sync.rs`).
//!
//! Requires the `my_collection_ids` RPC deployed to the tenant (re-provision after
//! nodespace-cloud#20 merges).
//!
//! ```bash
//! SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co SUPABASE_ANON_KEY=… \
//! SUPABASE_SCHEMA=tenant_demo \
//! SUPABASE_OWNER_EMAIL=t4-owner@example.com SUPABASE_OWNER_PASSWORD=… \
//! RUST_LOG=info cargo run -p nodespace-sync --example t9_membership_reconcile
//! ```

use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use nodespace_core::{NodeService, SqliteStore};
mod common;
use common::sign_in_password;
use nodespace_sync::echo::{replicated_apply_service, EchoGuard};
use nodespace_sync::pull::membership::{diff_membership, fetch_my_collections};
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

    // Pre-acquired SUPABASE_OWNER_JWT (e.g. minted headlessly) or the password grant.
    let jwt = if let Ok(jwt) = std::env::var("SUPABASE_OWNER_JWT") {
        info!("using pre-acquired SUPABASE_OWNER_JWT");
        jwt
    } else {
        let email = env("SUPABASE_OWNER_EMAIL")?;
        let password = env("SUPABASE_OWNER_PASSWORD")?;
        sign_in_password(&base_url, &anon, &email, &password)
            .await
            .context("owner sign-in")?
            .access_token
    };
    let http = reqwest::Client::new();

    // --- 1. RPC: the user's live collection set ---
    let current = fetch_my_collections(&http, &base_url, &anon, &schema, &jwt)
        .await
        .context("my_collection_ids RPC")?;
    info!(?current, "membership: my_collection_ids returned");
    if !current.contains(&collection) {
        bail!("RPC did not return the expected collection {collection}; got {current:?}");
    }
    info!("✅ RPC returned the caller's membership including {collection}");

    // A node lands in cloud (as if another device wrote it) that our fresh device
    // has never seen live — it must be caught up via the gained-collection replay.
    let writer = PostgrestWriter::new(
        PostgrestConfig::new(&base_url, &anon, &schema),
        Arc::new(EchoGuard::new()),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let node = json!({ "id": id, "node_type": "text", "content": "gained-collection catch-up", "version": 1 });
    if !matches!(
        writer
            .insert_node_with_member_of(&jwt, &node, &collection, 1)
            .await?,
        InsertNodeOutcome::Inserted { .. }
    ) {
        bail!("seed cloud insert not applied");
    }
    info!(%id, "seeded a cloud node in the collection");

    // --- 2. Fresh device: known = [] ⇒ everything is gained ⇒ replay catches up ---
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

    let known: Vec<String> = vec![]; // brand-new device
    let delta = diff_membership(&known, &current);
    if delta.gained.is_empty() {
        bail!("expected gained collections on a fresh device, got none");
    }
    info!(gained = ?delta.gained, "membership: fresh device gained collections — replaying from 0");

    let (applies, _cursor, _) = replay_nodes_since(
        &http,
        &base_url,
        &anon,
        &schema,
        &jwt,
        Some(0),
        OverlapState::default(),
    )
    .await
    .context("gained-collection replay")?;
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

    let caught_up = matches!(
        local.get_node(&id).await.ok().flatten(),
        Some(n) if n.content == "gained-collection catch-up"
    );

    // --- 3. Lost: a phantom known collection no longer in the live set ---
    let phantom = "c0000000-0000-0000-0000-0000000000ff".to_string();
    let mut known_with_phantom = current.clone();
    known_with_phantom.push(phantom.clone());
    let lost_delta = diff_membership(&known_with_phantom, &current);
    let lost_ok = lost_delta.lost == vec![phantom.clone()] && lost_delta.gained.is_empty();
    info!(lost = ?lost_delta.lost, "membership: phantom collection computed as lost (daemon drops its subtree)");

    // cleanup
    let _ = writer.delete_node(&jwt, &id).await;

    if caught_up && lost_ok {
        println!(
            "\nT9 MEMBERSHIP RECONCILE: PASS — RPC returned the live set; a gained collection \
             was caught up via replay; a revoked collection was identified as lost"
        );
        Ok(())
    } else {
        bail!("T9 MEMBERSHIP RECONCILE: FAIL (caught_up={caught_up}, lost_ok={lost_ok})");
    }
}
