//! Two-daemon propagation smoke.
//!
//! Spins gRPC clients against a daemon-A and daemon-B already running
//! with `--auto-signin` against a shared cloud namespace. Creates a
//! node on A and waits for it to appear on B (via the orchestrator's
//! push → pull pipeline).
//!
//! Two real `nodespaced-pro` daemons sync through **Supabase** (Realtime +
//! PostgREST) — the headless precursor to the two-window UI demo (M3/#75). Both
//! sign in as the same Supabase user (two devices) sharing a collection; an edit
//! on A round-trips to B through the cloud.
//!
//! Driven by `scripts/two-daemon-smoke.sh`, which mints a JWT headlessly and
//! launches both daemons with `NODESPACED_PRO_ACCESS_TOKEN` + `--auto-signin` +
//! `NODESPACED_ADDR` (dev/test TCP), then runs this client. Manual shape:
//!
//! ```bash
//! # A: NODESPACED_ADDR='[::1]:50071' NODESPACED_DB_PATH=/tmp/nspro-a/db \
//! #    NODESPACED_PRO_SUPABASE_URL=… NODESPACED_PRO_ANON_KEY=… \
//! #    NODESPACED_PRO_ACCESS_TOKEN=<jwt> \
//! #    cargo run -p nodespaced-pro -- --user-id smoke-a --auto-signin &
//! # B: same with :50072, /tmp/nspro-b/db, --user-id smoke-b &
//! # then: cargo run -p nodespaced-pro --example propagation_smoke
//! ```

use anyhow::{Context, Result};
use std::time::Duration;
use tokio_stream::StreamExt;

pub mod pb {
    tonic::include_proto!("nodespace.pro.v1");
}

use nodespace_daemon::nodespace::{CreateNodeRequest, GetNodeRequest};
use nodespace_daemon::NodeServiceClient;
use pb::cloud_sync_service_client::CloudSyncServiceClient;
use pb::sync_status_event::State as PbState;
use pb::WatchSyncStatusRequest;

const ADDR_A: &str = "http://[::1]:50071";
const ADDR_B: &str = "http://[::1]:50072";

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let ch_a = tonic::transport::Channel::from_static(ADDR_A)
        .connect_timeout(Duration::from_secs(3))
        .connect()
        .await
        .context("connect A")?;
    let ch_b = tonic::transport::Channel::from_static(ADDR_B)
        .connect_timeout(Duration::from_secs(3))
        .connect()
        .await
        .context("connect B")?;

    let mut node_a = NodeServiceClient::new(ch_a.clone());
    let mut node_b = NodeServiceClient::new(ch_b.clone());
    let mut sync_a = CloudSyncServiceClient::new(ch_a);
    let mut sync_b = CloudSyncServiceClient::new(ch_b);

    // 1. Wait for both daemons to reach CONNECTED.
    println!("⏳ waiting for daemon A to reach CONNECTED ...");
    wait_connected(&mut sync_a, "A").await?;
    println!("⏳ waiting for daemon B to reach CONNECTED ...");
    wait_connected(&mut sync_b, "B").await?;

    // 2. Create a node on A.
    let marker = format!("propagation-test-{}", chrono::Utc::now().timestamp_millis());
    let create = node_a
        .create_node(CreateNodeRequest {
            node_type: "text".into(),
            content: marker.clone(),
            parent_id: String::new(),
            properties: "{}".into(),
            collection: String::new(),
            lifecycle_status: String::new(),
            id: String::new(),
            insert_after_node_id: String::new(),
        })
        .await
        .context("A.CreateNode")?
        .into_inner();
    let node_id = create.node_id.clone();
    println!("✓ created on A: id={node_id} content={marker:?}");

    // 3. Poll B until the node lands. Cloud round-trip is typically
    //    sub-second on a local SurrealDB.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut last_err = String::new();
    let propagated = loop {
        match node_b
            .get_node(GetNodeRequest {
                node_id: node_id.clone(),
            })
            .await
        {
            Ok(resp) => {
                if let Some(data) = resp.into_inner().node_data {
                    if data.content == marker {
                        break true;
                    }
                }
            }
            Err(e) => last_err = e.message().to_string(),
        }
        if std::time::Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };

    if propagated {
        println!("✓ propagated to B: id={node_id}");
        println!("\nALL OK — two-daemon propagation works through nodespaced-pro.");
        Ok(())
    } else {
        anyhow::bail!("B did not see node {node_id} within 15s (last error: {last_err:?})");
    }
}

/// Subscribe to `WatchSyncStatus`, return when the state reaches
/// `CONNECTED` or after 30s.
async fn wait_connected(
    client: &mut CloudSyncServiceClient<tonic::transport::Channel>,
    label: &str,
) -> Result<()> {
    let mut stream = client
        .watch_sync_status(WatchSyncStatusRequest {})
        .await
        .with_context(|| format!("WatchSyncStatus({label})"))?
        .into_inner();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let remaining = deadline
            .checked_duration_since(std::time::Instant::now())
            .unwrap_or(Duration::ZERO);
        if remaining.is_zero() {
            anyhow::bail!("{label}: never reached CONNECTED");
        }
        let evt = tokio::time::timeout(remaining, stream.next())
            .await
            .with_context(|| format!("{label}: WatchSyncStatus timeout"))?
            .with_context(|| format!("{label}: stream ended"))?
            .with_context(|| format!("{label}: stream error"))?;
        let state = PbState::try_from(evt.state).unwrap_or(PbState::Unspecified);
        println!("  {label}: {state:?} {detail:?}", detail = evt.detail);
        if state == PbState::Connected {
            return Ok(());
        }
        if state == PbState::Error {
            anyhow::bail!("{label}: error state — {}", evt.detail);
        }
    }
}
