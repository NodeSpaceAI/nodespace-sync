//! Two-daemon propagation smoke.
//!
//! Spins gRPC clients against a daemon-A and daemon-B already running
//! with `--auto-signin` against a shared cloud namespace. Creates a
//! node on A and waits for it to appear on B (via the orchestrator's
//! push → pull pipeline).
//!
//! Two real `nodespaced` daemons sync through **Supabase** (Realtime +
//! PostgREST) — the headless precursor to the two-window UI demo (M3/#75). Both
//! sign in as the same Supabase user (two devices) sharing a collection; an edit
//! on A round-trips to B through the cloud.
//!
//! Driven by `scripts/two-daemon-smoke.sh`, which mints a JWT headlessly and
//! launches both daemons with `NODESPACED_SYNC_ACCESS_TOKEN` + `--auto-signin` +
//! `NODESPACED_ADDR` (dev/test TCP), then runs this client. Manual shape:
//!
//! ```bash
//! # A: NODESPACED_ADDR='[::1]:50071' NODESPACED_DB_PATH=/tmp/nssync-a/db \
//! #    NODESPACED_SYNC_SUPABASE_URL=… NODESPACED_SYNC_ANON_KEY=… \
//! #    NODESPACED_SYNC_ACCESS_TOKEN=<jwt> \
//! #    cargo run -p nodespaced-sync --bin nodespaced -- --user-id smoke-a --auto-signin &
//! # B: same with :50072, /tmp/nssync-b/db, --user-id smoke-b &
//! # then: cargo run -p nodespaced-sync --example propagation_smoke
//! ```

use anyhow::{Context, Result};
use std::time::Duration;
use tokio_stream::StreamExt;

pub mod pb {
    tonic::include_proto!("nodespace.sync.v1");
}

use nodespace_daemon::nodespace::{
    create_node_request::Position, CreateNodeRequest, GetChildrenRequest, GetNodeRequest,
    UpdateNodeRequest,
};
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
            parent_id: None,
            properties: "{}".into(),
            collections: vec![],
            collection_ids: vec![],
            relationships: vec![],
            compare_skills: false,
            lifecycle_status: None,
            id: None,
            position: None,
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

    if !propagated {
        anyhow::bail!("B did not see node {node_id} within 15s (last error: {last_err:?})");
    }
    println!("✓ propagated to B: id={node_id}");

    // 4. Date-page child (the real two-window case, #119). A child typed on
    //    today's date page has a SYMBOLIC parent id (`YYYY-MM-DD`) that can't sit
    //    in the cloud's UUID columns. The symbolic bridge maps it to a
    //    deterministic UUID on push and restores it on pull, so the child must
    //    land on B *under the same date page* — verified via GetChildren.
    // A date-page id (`YYYY-MM-DD`) exercises the symbolic→UUID bridge. Use a
    // per-run future date so repeated runs don't pile up on one cloud row (the
    // real app uses *today*; any YYYY-MM-DD travels the identical code path).
    let nonce_days = chrono::Utc::now().timestamp_millis() % 9000 + 1000;
    let today = (chrono::Utc::now() + chrono::Duration::days(nonce_days))
        .format("%Y-%m-%d")
        .to_string();
    // Materialise the date page first — mirrors the desktop app, which opens (and
    // persists) today's page on launch. A pushes the date-page node (mapped to a
    // UUID via the symbolic bridge) + its member_of edge, so the child's has_child
    // edge passes the relationships INSERT RLS check.
    let _ = node_a
        .create_node(CreateNodeRequest {
            node_type: "date".into(),
            content: today.clone(),
            parent_id: None,
            properties: "{}".into(),
            collections: vec![],
            collection_ids: vec![],
            relationships: vec![],
            compare_skills: false,
            lifecycle_status: None,
            id: Some(today.clone()),
            position: None,
        })
        .await
        .context("A.CreateNode (date page)")?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let dmarker = format!("datepage-test-{}", chrono::Utc::now().timestamp_millis());
    let dchild = node_a
        .create_node(CreateNodeRequest {
            node_type: "text".into(),
            content: dmarker.clone(),
            parent_id: Some(today.clone()),
            properties: "{}".into(),
            collections: vec![],
            collection_ids: vec![],
            relationships: vec![],
            compare_skills: false,
            lifecycle_status: None,
            id: None,
            position: None,
        })
        .await
        .context("A.CreateNode (date-page child)")?
        .into_inner()
        .node_id;
    println!("✓ created date-page child on A: id={dchild} parent={today}");

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut last = String::new();
    let dprop = loop {
        // The child must appear on B AND be parented under B's local date page.
        match node_b
            .get_children(GetChildrenRequest {
                node_id: today.clone(),
            })
            .await
        {
            Ok(resp) => {
                if resp.into_inner().nodes.iter().any(|n| n.content == dmarker) {
                    break true;
                }
            }
            Err(e) => last = e.message().to_string(),
        }
        if std::time::Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };

    if !dprop {
        anyhow::bail!(
            "B did not see date-page child {dchild} under {today} within 20s (last error: {last:?})"
        );
    }
    println!("✓ propagated to B under date page {today}: child id={dchild}");

    // 5. Insert ORDERING (the "Enter jumps to line 1" bug). Pressing Enter on a
    //    middle line makes the desktop app send position = After(<that line>).
    //    The daemon must place the new node directly AFTER that sibling. If the
    //    daemon doesn't understand the position field (the proto skew that caused
    //    the bug), the node defaults to the FIRST position (the top). Create three
    //    siblings, insert a fourth after the middle one, and assert index == 2.
    let mk = |content: &str, parent: Option<String>, pos: Option<Position>| CreateNodeRequest {
        node_type: "text".into(),
        content: content.into(),
        parent_id: parent,
        properties: "{}".into(),
        collections: vec![],
        collection_ids: vec![],
        relationships: vec![],
        compare_skills: false,
        lifecycle_status: None,
        id: None,
        position: pos,
    };
    let oparent = node_a
        .create_node(mk("order-parent", None, None))
        .await?
        .into_inner()
        .node_id;
    let mut sibs = Vec::new();
    for i in 0..3 {
        sibs.push(
            node_a
                .create_node(mk(&format!("sib-{i}"), Some(oparent.clone()), None))
                .await?
                .into_inner()
                .node_id,
        );
    }
    // Enter on the middle line → insert after sib-1.
    let _ = node_a
        .create_node(mk(
            "inserted-after-middle",
            Some(oparent.clone()),
            Some(Position::After(sibs[1].clone())),
        ))
        .await?;
    let order: Vec<String> = node_a
        .get_children(GetChildrenRequest {
            node_id: oparent.clone(),
        })
        .await?
        .into_inner()
        .nodes
        .iter()
        .map(|n| n.content.clone())
        .collect();
    let idx = order.iter().position(|c| c == "inserted-after-middle");
    println!("  sibling order after insert-after-middle: {order:?}");
    if idx == Some(2) {
        println!("✓ ordering OK: new node landed directly after the middle sibling (index 2), not at the top");
    } else {
        anyhow::bail!(
            "ordering BUG (Enter→line 1): inserted node at index {idx:?}, expected 2. order={order:?}"
        );
    }

    // 6. Rapid edits (the "trailing words don't sync" bug). Typing a long sentence
    //    fast bumps the local version many times between network round-trips, so the
    //    OCC base (local.version-1) overshoots cloud and every UPDATE misses unless
    //    the push catches cloud up. Update one node 30× back-to-back (no sleep),
    //    then assert B receives the FINAL content — every word, including the last.
    let rapid_id = node_a
        .create_node(mk("w0", None, None))
        .await?
        .into_inner()
        .node_id;
    // Let the node land in cloud first (mirrors a user creating a line, then
    // typing into it — the create isn't racing the edits).
    let cdl = std::time::Instant::now() + Duration::from_secs(15);
    while std::time::Instant::now() < cdl {
        if let Ok(r) = node_b
            .get_node(GetNodeRequest {
                node_id: rapid_id.clone(),
            })
            .await
        {
            if r.into_inner().node_data.map(|d| d.content).as_deref() == Some("w0") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let mut final_content = String::from("w0");
    for i in 1..30 {
        final_content = format!("{final_content} w{i}");
        node_a
            .update_node(UpdateNodeRequest {
                node_id: rapid_id.clone(),
                version: None, // auto-fetch current — mirrors the editor's rapid writes
                content: Some(final_content.clone()),
                ..Default::default()
            })
            .await
            .context("A.UpdateNode (rapid)")?;
    }
    println!("✓ fired 30 rapid edits on A; final ends with \"...w29\"");
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    let mut got = String::new();
    let rapid_ok = loop {
        if let Ok(r) = node_b
            .get_node(GetNodeRequest {
                node_id: rapid_id.clone(),
            })
            .await
        {
            if let Some(d) = r.into_inner().node_data {
                got = d.content;
                if got == final_content {
                    break true;
                }
            }
        }
        if std::time::Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    if rapid_ok {
        println!("✓ B received the COMPLETE final sentence (all 30 words incl. the last)");
    } else {
        anyhow::bail!(
            "trailing-words BUG: B's content is truncated.\n  expected last word: w29\n  got: {got:?}"
        );
    }

    // 7. Create-race (the "typing into a freshly-created line doesn't sync" bug).
    //    Create a node and IMMEDIATELY fire rapid edits with NO settle wait — the
    //    version races past 1 before the create push runs, so it takes the UPDATE
    //    path and the node is never inserted. The cloud-absent re-insert must
    //    recover it so the line still syncs.
    let race_id = node_a
        .create_node(mk("c0", None, None))
        .await?
        .into_inner()
        .node_id;
    let mut rc = String::from("c0");
    for i in 1..25 {
        rc = format!("{rc} c{i}");
        node_a
            .update_node(UpdateNodeRequest {
                node_id: race_id.clone(),
                version: None,
                content: Some(rc.clone()),
                ..Default::default()
            })
            .await
            .context("A.UpdateNode (create-race)")?;
    }
    println!("✓ created + immediately fired 24 edits (no settle) — the create-race");
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    let mut rgot = String::new();
    let race_ok = loop {
        if let Ok(r) = node_b
            .get_node(GetNodeRequest {
                node_id: race_id.clone(),
            })
            .await
        {
            if let Some(d) = r.into_inner().node_data {
                rgot = d.content;
                if rgot == rc {
                    break true;
                }
            }
        }
        if std::time::Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    if race_ok {
        println!("✓ create-race recovered: B received the freshly-created line's full content");
    } else {
        anyhow::bail!("create-race BUG: B never got the freshly-created line. got={rgot:?}");
    }

    println!(
        "\nALL OK — propagation (#119) + ordering (#77) + trailing-words + create-race all work."
    );
    Ok(())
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
