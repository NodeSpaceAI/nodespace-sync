//! T9 — JWT refresh + identity reset (live proof).
//!
//! Supabase access tokens expire (~60 min). The realtime socket carries the JWT
//! in every `phx_join`, so a refresh must `phx_leave`+`phx_join` to re-bind RLS
//! (WALRUS) to the fresh token; the push path must rotate its `Authorization`
//! header. This proves both, on one live socket, by refreshing mid-session and
//! showing live delivery + a write continue to work under the *new* identity.
//!
//! Flow: sign in (password grant → access + refresh token) → start realtime on
//! the token bus → confirm a write under the OLD token is delivered live → call
//! `refresh_session`, publish the new token (client leaves+re-joins) → confirm a
//! write under the NEW token is delivered live. The second leg only passes if the
//! identity reset re-subscribed under the refreshed JWT.
//!
//! ```bash
//! SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co SUPABASE_ANON_KEY=… \
//! SUPABASE_SCHEMA=tenant_demo SUPABASE_COLLECTION=c0000000-0000-0000-0000-000000000001 \
//! SUPABASE_OWNER_EMAIL=t4-owner@example.com SUPABASE_OWNER_PASSWORD=… \
//! RUST_LOG=info cargo run -p nodespace-sync --example t9_identity_reset
//! ```

use std::time::Duration;

use anyhow::{bail, Context, Result};
use nodespace_sync::auth::supabase::{refresh_session, sign_in_password};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::pull::realtime::{PullEvent, RealtimeClient, RealtimeConfig};
use nodespace_sync::push::postgrest::{InsertNodeOutcome, PostgrestConfig, PostgrestWriter};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::info;
use tracing_subscriber::EnvFilter;

fn env(key: &str) -> Result<String> {
    std::env::var(key).with_context(|| format!("missing env var {key}"))
}

/// Insert a node via PostgREST under `jwt`, then wait (with timeout) for the
/// realtime stream to deliver a change carrying that node's id — i.e. the live
/// subscription is active for the identity behind `jwt`.
async fn insert_and_await_live(
    writer: &PostgrestWriter,
    jwt: &str,
    collection: &str,
    rx: &mut mpsc::Receiver<PullEvent>,
    label: &str,
) -> Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    let node = serde_json::json!({
        "id": id, "node_type": "text", "content": format!("identity-reset probe ({label})"), "version": 1
    });
    let o = writer
        .insert_node_with_member_of(jwt, &node, collection, 1)
        .await
        .with_context(|| format!("insert under {label} token"))?;
    if !matches!(o, InsertNodeOutcome::Inserted { .. }) {
        bail!("{label}: insert not applied: {o:?}");
    }
    info!(%id, "{label}: inserted; awaiting live delivery");

    let deadline = Duration::from_secs(15);
    loop {
        match tokio::time::timeout(deadline, rx.recv()).await {
            Ok(Some(PullEvent::Change(change))) => {
                let got = change.record.get("id").and_then(|v| v.as_str());
                if got == Some(id.as_str()) {
                    info!(%id, "{label}: ✅ delivered live");
                    return Ok(id);
                }
                // A different row (echo of an earlier probe) — keep waiting.
            }
            // Coverage markers bracket the rotation's leave + re-join; the probe
            // only cares about row delivery, so note them and keep waiting.
            Ok(Some(marker)) => info!(?marker, "{label}: subscription coverage changed"),
            Ok(None) => bail!("{label}: realtime channel closed before delivery"),
            Err(_) => {
                bail!("{label}: timed out waiting for live delivery (identity not subscribed?)")
            }
        }
    }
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

    // Two ways to obtain the owner session (both yield an access + refresh token):
    //   - SUPABASE_OWNER_JWT + SUPABASE_OWNER_REFRESH_TOKEN — a pre-minted session
    //     (e.g. via the admin generate_link→verify flow; no password needed).
    //   - SUPABASE_OWNER_EMAIL + SUPABASE_OWNER_PASSWORD — the password grant.
    let (access_token, refresh_token) = if let Ok(jwt) = std::env::var("SUPABASE_OWNER_JWT") {
        let rt = env("SUPABASE_OWNER_REFRESH_TOKEN")
            .context("SUPABASE_OWNER_JWT set but SUPABASE_OWNER_REFRESH_TOKEN missing")?;
        info!("using pre-acquired SUPABASE_OWNER_JWT + refresh token");
        (jwt, rt)
    } else {
        let email = env("SUPABASE_OWNER_EMAIL")?;
        let password = env("SUPABASE_OWNER_PASSWORD")?;
        let session = sign_in_password(&base_url, &anon, &email, &password)
            .await
            .context("owner sign-in")?;
        let rt = session
            .refresh_token
            .clone()
            .context("password grant returned no refresh_token (can't prove refresh)")?;
        info!(%email, "signed in — have refresh token");
        (session.access_token, rt)
    };

    // The token bus, seeded with the initial (OLD) access token.
    let (token_tx, token_rx) = watch::channel(access_token.clone());

    // Realtime on the `nodes` channel, reading from the bus.
    let (changes_tx, mut changes_rx) = mpsc::channel::<PullEvent>(64);
    let cancel = CancellationToken::new();
    let (est_tx, mut est_rx) = watch::channel(false);
    let client = RealtimeClient::new(RealtimeConfig::new(
        &base_url,
        &anon,
        access_token.clone(),
        &schema,
        vec!["nodes".into()],
    ))
    .with_established_signal(est_tx)
    .with_token_source(token_rx);
    let realtime = {
        let cancel = cancel.clone();
        tokio::spawn(async move { client.run(cancel, changes_tx).await })
    };

    // Wait for the first confirmed join (old identity).
    tokio::time::timeout(Duration::from_secs(15), async {
        while !*est_rx.borrow() {
            if est_rx.changed().await.is_err() {
                break;
            }
        }
    })
    .await
    .context("realtime did not establish")?;
    info!("realtime established under the OLD identity");

    let writer = PostgrestWriter::new(
        PostgrestConfig::new(&base_url, &anon, &schema),
        Arc::new(EchoGuard::new()),
    );

    // Supabase confirms `phx_join` (which flips `established`) slightly BEFORE the
    // `postgres_changes` CDC subscription is actually live, so an insert in that
    // window is missed. Settle before the first write. (Product steady-state isn't
    // affected — this is just the cold-start race a test triggers.)
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Leg 1 — live delivery under the OLD token.
    let id_old =
        insert_and_await_live(&writer, &access_token, &collection, &mut changes_rx, "OLD").await?;

    // --- Refresh: rotate the token and publish it (client leaves + re-joins) ---
    let fresh = refresh_session(&reqwest::Client::new(), &base_url, &anon, &refresh_token)
        .await
        .context("refresh_session")?;
    if fresh.access_token == access_token {
        bail!("refresh returned the same access token — can't prove a real rotation");
    }
    info!("refreshed access token; publishing onto the bus (triggers identity reset)");
    token_tx
        .send(fresh.access_token.clone())
        .context("token bus closed")?;
    // Let the client leave + re-join under the new identity AND the CDC
    // subscription re-activate before the next write (same cold-start race).
    tokio::time::sleep(Duration::from_secs(5)).await;

    // Leg 2 — live delivery under the NEW token (proves leave+rejoin worked AND
    // the push path accepts the rotated token).
    let id_new = insert_and_await_live(
        &writer,
        &fresh.access_token,
        &collection,
        &mut changes_rx,
        "NEW",
    )
    .await?;

    // Cleanup (best effort) under the current token.
    let _ = writer.delete_node(&fresh.access_token, &id_old).await;
    let _ = writer.delete_node(&fresh.access_token, &id_new).await;
    cancel.cancel();
    let _ = realtime.await;

    println!(
        "\nT9 IDENTITY RESET: PASS — live delivery + push continued across a JWT refresh \
         (leave+re-join re-bound RLS to the new identity)"
    );
    Ok(())
}
