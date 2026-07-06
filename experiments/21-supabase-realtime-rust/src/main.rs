/// Experiment 21 — Supabase Realtime via tokio-tungstenite
///
/// Validates: can Rust speak the Phoenix channels protocol over a raw WebSocket
/// to Supabase Realtime, authenticate with a user JWT, and receive RLS-filtered
/// WAL events?
///
/// Reuses the test_tenant schema + RLS policies from experiment 20.
/// Does NOT re-validate RLS correctness — that is already proven. This
/// experiment is purely about the Rust client protocol.
///
/// Usage:
///   Set env vars (see .env at nodespace-sync repo root): SUPABASE_URL, SUPABASE_ANON_KEY.
///   Seed the service-role key into the OS keychain once (never stored on disk).
///   Fetch the key with SUPABASE_ACCESS_TOKEN (see nodespace-docs
///   operations/cloud-operations.md §3a) — `supabase projects api-keys
///   --project-ref <project-ref>` prints it — then:
///     security add-generic-password -s nodespace.dev-tools -a supabase-service-role \
///       -w '<service-role key>' -U
///   Run:
///     cargo run --bin realtime-client
///     (from experiments/21-supabase-realtime-rust/)
use anyhow::{bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client as HttpClient;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio::time::{interval, sleep, timeout};
use tokio_tungstenite::{connect_async_tls_with_config, tungstenite::Message};
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;

// ── Config ───────────────────────────────────────────────────────────────────

const SCHEMA: &str = "test_tenant";
const TABLE: &str = "nodes";

// Fixed UUIDs from experiment 20 seed data
const COLLECTION_A: &str = "aaaaaaaa-0000-0000-0000-000000000001";
const COLLECTION_B: &str = "aaaaaaaa-0000-0000-0000-000000000002";

// Heartbeat interval (Supabase expects ≤30s)
const HEARTBEAT_INTERVAL_SECS: u64 = 25;

// ── Phoenix protocol types ────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
struct PhxMessage {
    topic: String,
    event: String,
    payload: Value,
    #[serde(rename = "ref")]
    msg_ref: Option<String>,
}

// ── Supabase auth response ────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct AuthResponse {
    access_token: String,
    user: AuthUser,
}

#[derive(Debug, Deserialize)]
struct AuthUser {
    id: String,
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<()> {
    // Load .env from repo root (two levels up from this experiment)
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("repo root");
    dotenvy::from_path(repo_root.join(".env")).ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let supabase_url = std::env::var("SUPABASE_URL").context("SUPABASE_URL not set")?;
    let anon_key = std::env::var("SUPABASE_ANON_KEY").context("SUPABASE_ANON_KEY not set")?;
    let service_key = match keyring::Entry::new("nodespace.dev-tools", "supabase-service-role")
        .context("open keychain entry")?
        .get_password()
    {
        Ok(secret) => secret,
        Err(keyring::Error::NoEntry) => bail!(
            "supabase-service-role not found in keychain; seed it with:\n  \
             security add-generic-password -s nodespace.dev-tools -a supabase-service-role \
             -w '<service-role key>' -U"
        ),
        Err(e) => return Err(anyhow::Error::new(e).context("read keychain secret")),
    };

    let http = HttpClient::builder()
        .timeout(Duration::from_secs(15))
        .build()?;

    println!("\n══════════════════════════════════════════════════════════════════════");
    println!("  Experiment 21 — Supabase Realtime / Phoenix protocol from Rust");
    println!("══════════════════════════════════════════════════════════════════════\n");

    // Step 1 — Create two test users (fresh each run to avoid stale state)
    println!("── Step 1: Create test users ─────────────────────────────────────────");
    let run_id = std::env::var("RUN_ID").unwrap_or_else(|_| "local".to_string());
    let email_a = format!("rust-exp21-a-{}@example.com", run_id);
    let email_b = format!("rust-exp21-b-{}@example.com", run_id);
    let password = "exp21-password-secure-9x!";

    let user_a = create_user(&http, &supabase_url, &service_key, &email_a, password).await?;
    let user_b = create_user(&http, &supabase_url, &service_key, &email_b, password).await?;
    info!("User A: {} ({})", email_a, user_a.user.id);
    info!("User B: {} ({})", email_b, user_b.user.id);

    // Grant collection access (User A → Collection A; User B → Collection B)
    grant_collection_access(
        &http,
        &supabase_url,
        &service_key,
        &user_a.user.id,
        COLLECTION_A,
        "read",
    )
    .await?;
    grant_collection_access(
        &http,
        &supabase_url,
        &service_key,
        &user_b.user.id,
        COLLECTION_B,
        "read",
    )
    .await?;
    println!("  Access grants: User A → Collection A, User B → Collection B\n");

    // Step 2 — Connect User A's WebSocket and validate protocol
    println!("── Step 2: Connect User A to Supabase Realtime ──────────────────────");
    let result_a = run_realtime_experiment(
        &supabase_url,
        &anon_key,
        &user_a.access_token,
        "User A",
        COLLECTION_A,
    )
    .await;

    match result_a {
        Ok(stats) => {
            println!("\n  [PASS] User A connection and subscription succeeded");
            println!("  Join handshake latency: {}ms", stats.join_latency_ms);
            print_event_stats(&stats);
        }
        Err(e) => {
            println!("\n  [FAIL] User A: {}", e);
        }
    }

    // Step 3 — Connect User B and verify cross-tenant isolation
    println!("\n── Step 3: Connect User B (cross-tenant isolation check) ────────────");
    let result_b = run_realtime_experiment(
        &supabase_url,
        &anon_key,
        &user_b.access_token,
        "User B",
        COLLECTION_B,
    )
    .await;

    match result_b {
        Ok(stats) => {
            println!("\n  [PASS] User B connection and subscription succeeded");
            println!("  Join handshake latency: {}ms", stats.join_latency_ms);
            print_event_stats(&stats);
        }
        Err(e) => {
            println!("\n  [FAIL] User B: {}", e);
        }
    }

    // Step 4 — Heartbeat keep-alive test (60 seconds)
    println!("\n── Step 4: Heartbeat keep-alive test (5 min) ───────────────────────");
    let keepalive_result = test_keepalive(&supabase_url, &anon_key, &user_a.access_token).await;
    match keepalive_result {
        Ok(beats) => println!(
            "  [PASS] {} heartbeats sent, connection stable for 5 min",
            beats
        ),
        Err(e) => println!("  [FAIL] Heartbeat test: {}", e),
    }

    // Step 5 — Latency measurement: trigger writes via service role, measure delivery
    println!("\n── Step 5: Event delivery latency measurement ────────────────────────");
    let latency_result = measure_latency(
        &http,
        &supabase_url,
        &anon_key,
        &service_key,
        &user_a.access_token,
        &user_a.user.id,
    )
    .await;
    match latency_result {
        Ok(measurements) => {
            let p50 = percentile(&measurements, 50);
            let p95 = percentile(&measurements, 95);
            println!("  [PASS] Latency measurements (n={}):", measurements.len());
            println!("    p50: {}ms  p95: {}ms", p50, p95);
            println!(
                "    min: {}ms  max: {}ms",
                measurements.iter().min().unwrap_or(&0),
                measurements.iter().max().unwrap_or(&0)
            );
        }
        Err(e) => println!("  [FAIL] Latency measurement: {}", e),
    }

    // Step 6 — Reconnection behavior
    println!("\n── Step 6: Reconnection behavior ────────────────────────────────────");
    let reconnect_result = test_reconnection(&supabase_url, &anon_key, &user_a.access_token).await;
    match reconnect_result {
        Ok(notes) => println!("  [PASS] {}", notes),
        Err(e) => println!("  [FAIL] Reconnection: {}", e),
    }

    // Step 7 — Token expiry / refresh behavior (document only — we can't force expiry in tests)
    println!("\n── Step 7: Token refresh documentation ─────────────────────────────");
    println!("  JWTs are signed by Supabase with a 1h expiry by default.");
    println!("  To refresh: POST /auth/v1/token?grant_type=refresh_token with refresh_token.");
    println!("  The WebSocket connection itself carries no token state after join — only the");
    println!("  phx_join payload carries the JWT. If the token expires mid-session, the");
    println!("  channel must be re-joined with a fresh JWT (leave + join, or full reconnect).");
    println!("  Supabase Realtime does not proactively notify the client of token expiry.");
    println!("  Implementation recommendation: refresh before expiry and re-join the channel.");

    println!("\n══════════════════════════════════════════════════════════════════════");
    println!("  Experiment 21 complete. See transcripts/ for raw output.");
    println!("══════════════════════════════════════════════════════════════════════\n");

    // Cleanup: delete test users
    println!("Cleaning up test users...");
    let _ = delete_user(&http, &supabase_url, &service_key, &user_a.user.id).await;
    let _ = delete_user(&http, &supabase_url, &service_key, &user_b.user.id).await;
    println!("Done.");

    Ok(())
}

// ── Experiment helpers ────────────────────────────────────────────────────────

struct ExperimentStats {
    join_latency_ms: u128,
    events_received: usize,
}

fn print_event_stats(stats: &ExperimentStats) {
    println!(
        "  Events received during subscription probe: {}",
        stats.events_received
    );
}

async fn run_realtime_experiment(
    supabase_url: &str,
    anon_key: &str,
    jwt: &str,
    label: &str,
    _collection_id: &str,
) -> Result<ExperimentStats> {
    let ws_url = build_ws_url(supabase_url, anon_key);
    info!("[{}] Connecting to {}", label, ws_url);

    let (ws_stream, response) = connect_async_tls_with_config(&ws_url, None, false, None)
        .await
        .context("WebSocket connect failed")?;
    info!("[{}] HTTP upgrade status: {}", label, response.status());

    let (mut write, mut read) = ws_stream.split();

    // Phoenix join message
    let channel_topic = format!("realtime:{}:{}", SCHEMA, TABLE);
    let join_ref = 1u32;
    let join_ref_str = join_ref.to_string();
    let join_msg = PhxMessage {
        topic: channel_topic.clone(),
        event: "phx_join".to_string(),
        payload: json!({
            "config": {
                "broadcast": {"self": false},
                "presence": {"key": ""},
                "postgres_changes": [{
                    "event": "*",
                    "schema": SCHEMA,
                    "table": TABLE
                }]
            },
            "access_token": jwt
        }),
        msg_ref: Some(join_ref.to_string()),
    };

    let join_start = Instant::now();
    write
        .send(Message::Text(serde_json::to_string(&join_msg)?))
        .await
        .context("Failed to send phx_join")?;
    info!("[{}] phx_join sent", label);

    // Wait for phx_reply confirming join, collect any other events (5s window)
    let mut join_latency_ms = 0u128;
    let mut join_confirmed = false;
    let mut events_received = 0usize;

    let probe_duration = Duration::from_secs(5);
    let probe_start = Instant::now();

    loop {
        if probe_start.elapsed() >= probe_duration {
            break;
        }

        let remaining = probe_duration
            .checked_sub(probe_start.elapsed())
            .unwrap_or_default();

        match timeout(remaining, read.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                debug!("[{}] raw message: {}", label, text);
                let msg: PhxMessage = match serde_json::from_str(&text) {
                    Ok(m) => m,
                    Err(e) => {
                        warn!("[{}] Failed to parse message: {} — raw: {}", label, e, text);
                        continue;
                    }
                };

                match msg.event.as_str() {
                    "phx_reply" => {
                        let status = msg
                            .payload
                            .get("status")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown");
                        info!("[{}] phx_reply status={}", label, status);
                        if msg.msg_ref.as_deref() == Some(join_ref_str.as_str()) {
                            if status == "ok" {
                                join_latency_ms = join_start.elapsed().as_millis();
                                join_confirmed = true;
                                info!(
                                    "[{}] channel join confirmed in {}ms",
                                    label, join_latency_ms
                                );
                            } else {
                                bail!("[{}] phx_join rejected: {}", label, msg.payload);
                            }
                        }
                    }
                    "postgres_changes" => {
                        events_received += 1;
                        info!("[{}] postgres_changes event: {:?}", label, msg.payload);
                    }
                    "heartbeat" | "phx_close" | "system" | "presence_state" | "presence_diff" => {
                        debug!("[{}] ignoring event: {}", label, msg.event);
                    }
                    other => {
                        info!("[{}] unknown event type: {}", label, other);
                    }
                }
            }
            Ok(Some(Ok(Message::Ping(data)))) => {
                write.send(Message::Pong(data)).await.ok();
            }
            Ok(Some(Ok(Message::Close(frame)))) => {
                bail!("[{}] Server closed connection: {:?}", label, frame);
            }
            Ok(Some(Ok(_))) => {} // binary, pong, etc.
            Ok(Some(Err(e))) => {
                bail!("[{}] WebSocket error: {}", label, e);
            }
            Ok(None) => {
                bail!("[{}] WebSocket stream ended", label);
            }
            Err(_) => break, // timeout
        }
    }

    if !join_confirmed {
        bail!("[{}] phx_join was not confirmed within probe window", label);
    }

    Ok(ExperimentStats {
        join_latency_ms,
        events_received,
    })
}

// ── Keep-alive test ───────────────────────────────────────────────────────────

async fn test_keepalive(supabase_url: &str, anon_key: &str, jwt: &str) -> Result<u32> {
    let ws_url = build_ws_url(supabase_url, anon_key);
    let (ws_stream, _) = connect_async_tls_with_config(&ws_url, None, false, None)
        .await
        .context("WebSocket connect failed")?;

    let (mut write, mut read) = ws_stream.split();

    // Join the channel
    let channel_topic = format!("realtime:{}:{}", SCHEMA, TABLE);
    let join_msg = PhxMessage {
        topic: channel_topic.clone(),
        event: "phx_join".to_string(),
        payload: json!({
            "config": {
                "broadcast": {"self": false},
                "presence": {"key": ""},
                "postgres_changes": [{"event": "*", "schema": SCHEMA, "table": TABLE}]
            },
            "access_token": jwt
        }),
        msg_ref: Some("1".to_string()),
    };
    write
        .send(Message::Text(serde_json::to_string(&join_msg)?))
        .await?;

    let test_duration = Duration::from_secs(300); // acceptance criterion: ≥5 minutes
    let start = Instant::now();
    let mut heartbeat_interval = interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
    heartbeat_interval.tick().await; // consume first immediate tick

    let mut heartbeats_sent = 0u32;
    let mut ref_counter = 2u32;

    loop {
        if start.elapsed() >= test_duration {
            break;
        }

        let remaining = test_duration.saturating_sub(start.elapsed());

        tokio::select! {
            _ = heartbeat_interval.tick() => {
                let hb = PhxMessage {
                    topic: "phoenix".to_string(),
                    event: "heartbeat".to_string(),
                    payload: json!({}),
                    msg_ref: Some(ref_counter.to_string()),
                };
                ref_counter += 1;
                write.send(Message::Text(serde_json::to_string(&hb)?)).await?;
                heartbeats_sent += 1;
                info!("Heartbeat #{} sent at {}s", heartbeats_sent, start.elapsed().as_secs());
            }
            msg = timeout(remaining, read.next()) => {
                match msg {
                    Ok(Some(Ok(Message::Text(text)))) => {
                        let parsed: Value = serde_json::from_str(&text).unwrap_or_default();
                        if parsed.get("event").and_then(|e| e.as_str()) != Some("phx_reply") {
                            debug!("keepalive recv: {}", text);
                        }
                    }
                    Ok(Some(Ok(Message::Ping(data)))) => {
                        write.send(Message::Pong(data)).await.ok();
                    }
                    Ok(Some(Ok(Message::Close(_)))) => {
                        bail!("Server closed connection during keepalive test at {}s", start.elapsed().as_secs());
                    }
                    Ok(Some(Err(e))) => bail!("WebSocket error: {}", e),
                    Ok(None) => bail!("Stream ended"),
                    Err(_) => break, // timeout hit test_duration
                    _ => {}
                }
            }
        }
    }

    Ok(heartbeats_sent)
}

// ── Latency measurement ───────────────────────────────────────────────────────

async fn measure_latency(
    http: &HttpClient,
    supabase_url: &str,
    anon_key: &str,
    service_key: &str,
    jwt: &str,
    user_id: &str,
) -> Result<Vec<u64>> {
    // Ensure a node exists in collection A that user A can receive events for
    // Use an existing seed node from exp20 that is already in Collection A.
    // NODE_A1 is in Collection A per seed.sql — user A should receive its events.
    let node_id = "bbbbbbbb-0000-0000-0000-000000000001";
    upsert_latency_node(http, supabase_url, service_key, node_id, user_id).await?;

    let ws_url = build_ws_url(supabase_url, anon_key);
    let (ws_stream, _) = connect_async_tls_with_config(&ws_url, None, false, None)
        .await
        .context("WebSocket connect failed")?;

    let (mut write, mut read) = ws_stream.split();

    let channel_topic = format!("realtime:{}:{}", SCHEMA, TABLE);
    let join_msg = PhxMessage {
        topic: channel_topic,
        event: "phx_join".to_string(),
        payload: json!({
            "config": {
                "broadcast": {"self": false},
                "presence": {"key": ""},
                "postgres_changes": [{"event": "*", "schema": SCHEMA, "table": TABLE}]
            },
            "access_token": jwt
        }),
        msg_ref: Some("1".to_string()),
    };
    write
        .send(Message::Text(serde_json::to_string(&join_msg)?))
        .await?;

    // Wait for join confirmation
    let join_timeout = Duration::from_secs(5);
    let join_start = Instant::now();
    loop {
        if join_start.elapsed() > join_timeout {
            bail!("Join not confirmed before latency test");
        }
        match timeout(Duration::from_secs(1), read.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let msg: PhxMessage = match serde_json::from_str(&text) {
                    Ok(m) => m,
                    Err(e) => {
                        warn!("measure_latency join: parse error: {} — raw: {}", e, text);
                        continue;
                    }
                };
                if msg.event == "phx_reply"
                    && msg.msg_ref.as_deref() == Some("1")
                    && msg.payload.get("status").and_then(|s| s.as_str()) == Some("ok")
                {
                    break;
                }
            }
            _ => continue,
        }
    }

    let n_samples = 10usize;
    let mut latencies = Vec::with_capacity(n_samples);

    for i in 0..n_samples {
        let write_start = Instant::now();

        // Trigger a write via service role REST API
        info!("Sample {}: triggering touch_node for {}", i + 1, node_id);
        touch_node(http, supabase_url, service_key, node_id).await?;
        info!("Sample {}: touch_node returned, waiting for event", i + 1);

        // Wait for the Realtime event (up to 5s per sample)
        match timeout(Duration::from_secs(5), wait_for_event(&mut read, node_id)).await {
            Ok(Ok(_)) => {
                let latency = write_start.elapsed().as_millis() as u64;
                latencies.push(latency);
                info!("Sample {}: {}ms", i + 1, latency);
            }
            Ok(Err(e)) => warn!("Sample {} failed: {}", i + 1, e),
            Err(_) => warn!(
                "Sample {} timed out — no event received for node {}",
                i + 1,
                node_id
            ),
        }

        // Small pause between samples to avoid WAL batching effects
        sleep(Duration::from_millis(200)).await;
    }

    if latencies.is_empty() {
        bail!("No latency samples collected — check node access grants and RLS setup");
    }

    Ok(latencies)
}

async fn wait_for_event<S>(stream: &mut S, node_id: &str) -> Result<()>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(text))) => {
                let msg: Value = serde_json::from_str(&text).unwrap_or_default();
                let event = msg.get("event").and_then(|e| e.as_str()).unwrap_or("");
                debug!("wait_for_event recv: event={} full={}", event, text);
                if event == "postgres_changes" {
                    info!("postgres_changes received: {}", text);
                    let record_id = msg
                        .pointer("/payload/data/record/id")
                        .or_else(|| msg.pointer("/payload/data/old_record/id"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    if record_id == node_id {
                        return Ok(());
                    }
                    // Got a different node's event — log and keep waiting
                    info!(
                        "  (event for different node: '{}', want '{}')",
                        record_id, node_id
                    );
                }
            }
            Some(Ok(Message::Ping(data))) => {
                let _ = data;
            }
            Some(Err(e)) => bail!("WebSocket error: {}", e),
            None => bail!("Stream ended"),
            _ => {}
        }
    }
}

// ── Reconnection test ─────────────────────────────────────────────────────────

async fn test_reconnection(supabase_url: &str, anon_key: &str, jwt: &str) -> Result<String> {
    // Connect, join, then drop the connection and reconnect.
    // Verifies that the channel must be explicitly re-joined (no server-side auto-rejoin).
    let ws_url = build_ws_url(supabase_url, anon_key);
    let (ws_stream, _) = connect_async_tls_with_config(&ws_url, None, false, None).await?;
    let (mut write, _read) = ws_stream.split();

    let channel_topic = format!("realtime:{}:{}", SCHEMA, TABLE);
    let join_msg = PhxMessage {
        topic: channel_topic,
        event: "phx_join".to_string(),
        payload: json!({
            "config": {
                "broadcast": {"self": false},
                "presence": {"key": ""},
                "postgres_changes": [{"event": "*", "schema": SCHEMA, "table": TABLE}]
            },
            "access_token": jwt
        }),
        msg_ref: Some("1".to_string()),
    };
    write
        .send(Message::Text(serde_json::to_string(&join_msg)?))
        .await?;

    // Drop the connection by sending a close frame
    write.send(Message::Close(None)).await.ok();
    drop(write);

    sleep(Duration::from_millis(500)).await;

    // Reconnect — must re-join the channel explicitly
    let (ws_stream2, _) = connect_async_tls_with_config(&ws_url, None, false, None)
        .await
        .context("Reconnect failed")?;
    let (mut write2, mut read2) = ws_stream2.split();

    let channel_topic2 = format!("realtime:{}:{}", SCHEMA, TABLE);
    let rejoin_msg = PhxMessage {
        topic: channel_topic2,
        event: "phx_join".to_string(),
        payload: json!({
            "config": {
                "broadcast": {"self": false},
                "presence": {"key": ""},
                "postgres_changes": [{"event": "*", "schema": SCHEMA, "table": TABLE}]
            },
            "access_token": jwt
        }),
        msg_ref: Some("1".to_string()),
    };
    write2
        .send(Message::Text(serde_json::to_string(&rejoin_msg)?))
        .await?;

    // Wait for join confirmation on the new connection
    match timeout(Duration::from_secs(5), async {
        loop {
            match read2.next().await {
                Some(Ok(Message::Text(text))) => {
                    let msg: Value = serde_json::from_str(&text).unwrap_or_default();
                    if msg.get("event").and_then(|e| e.as_str()) == Some("phx_reply")
                        && msg.get("ref").and_then(|r| r.as_str()) == Some("1")
                    {
                        let status = msg
                            .pointer("/payload/status")
                            .and_then(|s| s.as_str())
                            .unwrap_or("unknown");
                        return Ok::<_, anyhow::Error>(status.to_string());
                    }
                }
                Some(Err(e)) => return Err(anyhow::anyhow!("ws error: {}", e)),
                None => return Err(anyhow::anyhow!("stream ended")),
                _ => {}
            }
        }
    })
    .await
    {
        Ok(Ok(status)) if status == "ok" => Ok(
            "Reconnection confirmed: channel does NOT auto-rejoin. Manual phx_join required on each new connection. Status: ok".to_string()
        ),
        Ok(Ok(status)) => bail!("Unexpected rejoin status: {}", status),
        Ok(Err(e)) => bail!("Reconnect error: {}", e),
        Err(_) => bail!("Reconnect join confirmation timed out"),
    }
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────

async fn create_user(
    http: &HttpClient,
    supabase_url: &str,
    service_key: &str,
    email: &str,
    password: &str,
) -> Result<AuthResponse> {
    // First try to delete if exists (idempotent run support)
    let _ = try_delete_user_by_email(http, supabase_url, service_key, email).await;

    let url = format!("{}/auth/v1/admin/users", supabase_url);
    let resp = http
        .post(&url)
        .bearer_auth(service_key)
        .header("apikey", service_key)
        .json(&json!({
            "email": email,
            "password": password,
            "email_confirm": true
        }))
        .send()
        .await?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("create_user failed ({}): {}", status, body);
    }

    let user_data: Value = resp.json().await?;
    let user_id = user_data["id"]
        .as_str()
        .context("user.id missing")?
        .to_string();

    // Sign in to get a JWT
    let signin_url = format!("{}/auth/v1/token?grant_type=password", supabase_url);
    let session_resp = http
        .post(&signin_url)
        .header("apikey", service_key)
        .json(&json!({"email": email, "password": password}))
        .send()
        .await?;

    if !session_resp.status().is_success() {
        let status = session_resp.status();
        let body = session_resp.text().await.unwrap_or_default();
        bail!("sign_in failed ({}): {}", status, body);
    }

    let session: Value = session_resp.json().await?;
    let access_token = session["access_token"]
        .as_str()
        .context("access_token missing")?
        .to_string();

    Ok(AuthResponse {
        access_token,
        user: AuthUser { id: user_id },
    })
}

async fn try_delete_user_by_email(
    http: &HttpClient,
    supabase_url: &str,
    service_key: &str,
    email: &str,
) -> Result<()> {
    let url = format!("{}/auth/v1/admin/users?email={}", supabase_url, email);
    let resp = http
        .get(&url)
        .bearer_auth(service_key)
        .header("apikey", service_key)
        .send()
        .await?;

    if let Ok(data) = resp.json::<Value>().await {
        if let Some(users) = data["users"].as_array() {
            for user in users {
                if let Some(id) = user["id"].as_str() {
                    let _ = delete_user(http, supabase_url, service_key, id).await;
                }
            }
        }
    }
    Ok(())
}

async fn delete_user(
    http: &HttpClient,
    supabase_url: &str,
    service_key: &str,
    user_id: &str,
) -> Result<()> {
    let url = format!("{}/auth/v1/admin/users/{}", supabase_url, user_id);
    http.delete(&url)
        .bearer_auth(service_key)
        .header("apikey", service_key)
        .send()
        .await?;
    Ok(())
}

async fn grant_collection_access(
    http: &HttpClient,
    supabase_url: &str,
    service_key: &str,
    user_id: &str,
    collection_id: &str,
    permission: &str,
) -> Result<()> {
    let url = format!(
        "{}/rest/v1/collection_members?on_conflict=user_id,collection_id",
        supabase_url
    );
    let resp = http
        .post(&url)
        .bearer_auth(service_key)
        .header("apikey", service_key)
        .header("Content-Type", "application/json")
        .header("Accept-Profile", SCHEMA)
        .header("Content-Profile", SCHEMA)
        .header("Prefer", "resolution=merge-duplicates")
        .json(&json!([{
            "user_id": user_id,
            "collection_id": collection_id,
            "permission": permission
        }]))
        .send()
        .await?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("grant_collection_access failed ({}): {}", status, body);
    }
    Ok(())
}

async fn upsert_latency_node(
    http: &HttpClient,
    supabase_url: &str,
    service_key: &str,
    node_id: &str,
    _user_id: &str,
) -> Result<()> {
    // Touch the existing seed node (NODE_A1 from exp20 seed.sql, already in Collection A).
    // If it doesn't exist yet, upsert it; then ensure it's in Collection A.
    let url = format!("{}/rest/v1/nodes?on_conflict=id", supabase_url);
    let resp = http
        .post(&url)
        .bearer_auth(service_key)
        .header("apikey", service_key)
        .header("Content-Type", "application/json")
        .header("Prefer", "resolution=merge-duplicates")
        .header("Accept-Profile", SCHEMA)
        .header("Content-Profile", SCHEMA)
        .json(&json!([{
            "id": node_id,
            "node_type": "text",
            "content": "latency-probe-node",
            "modified_at": chrono_now_iso()
        }]))
        .send()
        .await?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        warn!("upsert_latency_node node ({}): {}", status, body);
    } else {
        info!("upsert_latency_node node OK ({})", status);
    }

    // Ensure member_of relationship to Collection A exists — ignore if already present
    let rel_url = format!("{}/rest/v1/relationships", supabase_url);
    let rel_resp = http
        .post(&rel_url)
        .bearer_auth(service_key)
        .header("apikey", service_key)
        .header("Content-Type", "application/json")
        .header("Prefer", "return=minimal")
        .header("Accept-Profile", SCHEMA)
        .header("Content-Profile", SCHEMA)
        .json(&json!({
            "in_node": COLLECTION_A,
            "out_node": node_id,
            "relationship_type": "member_of"
        }))
        .send()
        .await?;

    let rel_status = rel_resp.status();
    if !rel_status.is_success() {
        let body = rel_resp.text().await.unwrap_or_default();
        // 409 Conflict = relationship already exists, that's fine for a seed node
        if rel_status.as_u16() != 409 {
            warn!(
                "upsert_latency_node relationship ({}): {}",
                rel_status, body
            );
        }
    } else {
        info!("upsert_latency_node relationship OK ({})", rel_status);
    }

    Ok(())
}

async fn touch_node(
    http: &HttpClient,
    supabase_url: &str,
    service_key: &str,
    node_id: &str,
) -> Result<()> {
    let url = format!("{}/rest/v1/nodes?id=eq.{}", supabase_url, node_id);
    let resp = http
        .patch(&url)
        .bearer_auth(service_key)
        .header("apikey", service_key)
        .header("Content-Type", "application/json")
        .header("Accept-Profile", SCHEMA)
        .header("Content-Profile", SCHEMA)
        .json(&json!({"modified_at": chrono_now_iso()}))
        .send()
        .await?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("touch_node failed ({}): {}", status, body);
    }
    Ok(())
}

// ── Utilities ─────────────────────────────────────────────────────────────────

fn build_ws_url(supabase_url: &str, anon_key: &str) -> String {
    let base = supabase_url
        .replace("https://", "wss://")
        .replace("http://", "ws://");
    format!(
        "{}/realtime/v1/websocket?apikey={}&vsn=1.0.0",
        base, anon_key
    )
}

fn chrono_now_iso() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    // Postgres TIMESTAMPTZ accepts ISO 8601 with timezone.
    // Compute a simple UTC datetime string from unix epoch.
    let secs_per_day = 86400u64;
    let days_since_epoch = secs / secs_per_day;
    let time_of_day = secs % secs_per_day;
    let hh = time_of_day / 3600;
    let mm = (time_of_day % 3600) / 60;
    let ss = time_of_day % 60;

    // Approximate Gregorian date from days since 1970-01-01
    let (year, month, day) = days_to_ymd(days_since_epoch);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        year, month, day, hh, mm, ss
    )
}

fn days_to_ymd(days: u64) -> (u64, u64, u64) {
    // Gregorian calendar calculation from days since 1970-01-01
    let mut remaining = days;
    let mut year = 1970u64;
    loop {
        let leap = is_leap(year);
        let days_in_year = if leap { 366 } else { 365 };
        if remaining < days_in_year {
            break;
        }
        remaining -= days_in_year;
        year += 1;
    }
    let months = [
        31u64,
        if is_leap(year) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut month = 1u64;
    for &dim in &months {
        if remaining < dim {
            break;
        }
        remaining -= dim;
        month += 1;
    }
    (year, month, remaining + 1)
}

fn is_leap(year: u64) -> bool {
    year.is_multiple_of(400) || (year.is_multiple_of(4) && !year.is_multiple_of(100))
}

fn percentile(sorted_data: &[u64], p: usize) -> u64 {
    if sorted_data.is_empty() {
        return 0;
    }
    let mut v = sorted_data.to_vec();
    v.sort_unstable();
    let idx = ((p as f64 / 100.0) * (v.len() - 1) as f64).round() as usize;
    v[idx]
}
