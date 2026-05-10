//! #19 ITEM 3 — LIVE SELECT subscription + delivery test.
//!
//! Experiment harness only — not production code. `.unwrap()`/`.expect()` usage is intentional.
//!
//! Connects to SurrealDB Cloud as root, opens a LIVE SELECT on `live_probe`,
//! then on a separate connection writes N rows. Counts events received,
//! measures end-to-end latency, and reports any drops.
//!
//! Reads credentials from `.env` at the crate root.
//! Run: cargo run --example 19_live_select_probe -- 100

use std::collections::HashMap;
use std::time::{Duration, Instant};

use futures::StreamExt;
use surrealdb::engine::remote::ws::{Client, Wss};
use surrealdb::opt::auth::Root;
use surrealdb::Surreal;

fn read_env() -> HashMap<String, String> {
    let path = std::env::current_dir().unwrap().join(".env");
    let s = std::fs::read_to_string(&path).expect("read .env");
    let mut m = HashMap::new();
    for line in s.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let v = v.trim().trim_matches('\'').trim_matches('"').to_string();
        m.insert(k.to_string(), v);
    }
    m
}

async fn connect(env: &HashMap<String, String>) -> Surreal<Client> {
    let endpoint = env["SURREAL_ENDPOINT_URL"].clone();
    let host = endpoint
        .trim_start_matches("https://")
        .trim_start_matches("wss://")
        .trim_end_matches('/')
        .to_string();
    let db = Surreal::new::<Wss>(host).await.expect("connect");
    db.signin(Root {
        username: env["SURREAL_ROOT_USER"].clone(),
        password: env["SURREAL_ROOT_PASSWORD"].clone(),
    })
    .await
    .expect("signin");
    db.use_ns("exp_19").use_db("main").await.expect("use ns/db");
    db
}

#[tokio::main]
async fn main() {
    let row_count: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let env = read_env();

    println!("== Setup (subscriber connection) ==");
    let sub = connect(&env).await;

    sub.query(
        "REMOVE TABLE IF EXISTS live_probe; \
         DEFINE TABLE live_probe SCHEMAFULL; \
         DEFINE FIELD seq ON live_probe TYPE int; \
         DEFINE FIELD sent_at_ms ON live_probe TYPE int;",
    )
    .await
    .expect("reset");

    let mut stream = sub
        .select::<Vec<serde_json::Value>>("live_probe")
        .live()
        .await
        .expect("live select");

    println!("== Writer connection — inserting {} rows ==", row_count);
    let writer = connect(&env).await;
    let writer_start = Instant::now();
    for i in 0..row_count {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let q = format!(
            "CREATE live_probe CONTENT {{ seq: {}, sent_at_ms: {} }};",
            i, now_ms
        );
        writer.query(&q).await.expect("insert");
    }
    let writer_done = writer_start.elapsed();
    println!("   writer done in {:?}", writer_done);

    println!("== Receiving notifications ==");
    let mut received: Vec<(i64, i64)> = Vec::new();
    let recv_deadline = Instant::now() + Duration::from_secs(30);
    while received.len() < row_count {
        let remaining = recv_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(notification))) => {
                let v = &notification.data;
                let seq = v.get("seq").and_then(|x| x.as_i64()).unwrap_or(-1);
                let sent_at_ms = v.get("sent_at_ms").and_then(|x| x.as_i64()).unwrap_or(0);
                let now = chrono::Utc::now().timestamp_millis();
                let lat = now - sent_at_ms;
                received.push((seq, lat));
            }
            Ok(Some(Err(e))) => {
                eprintln!("notification error: {e:?}");
                break;
            }
            Ok(None) => {
                eprintln!("stream closed");
                break;
            }
            Err(_) => {
                eprintln!("timeout waiting for notifications");
                break;
            }
        }
    }

    let mut seqs: Vec<i64> = received.iter().map(|(s, _)| *s).collect();
    seqs.sort();
    let unique: std::collections::HashSet<_> = seqs.iter().collect();
    let dupes = seqs.len() - unique.len();

    let mut lats: Vec<i64> = received.iter().map(|(_, l)| *l).collect();
    lats.sort();
    let p50 = lats.get(lats.len() / 2).copied().unwrap_or(-1);
    let p95 = lats.get((lats.len() - 1) * 95 / 100).copied().unwrap_or(-1);
    let max = lats.last().copied().unwrap_or(-1);

    println!();
    println!("== Result ==");
    println!("  rows inserted:   {}", row_count);
    println!("  events received: {}", received.len());
    println!("  duplicates:      {}", dupes);
    println!(
        "  missing:         {}",
        row_count.saturating_sub(received.len())
    );
    println!(
        "  delivery latency p50/p95/max ms: {} / {} / {}",
        p50, p95, max
    );

    let _ = sub.query("REMOVE TABLE IF EXISTS live_probe").await;
}
