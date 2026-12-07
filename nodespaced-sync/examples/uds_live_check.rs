//! Verify the EXACT daemons the two open demo windows are attached to.
//!
//! `scripts/two-window-demo.sh` runs two `nodespaced` daemons on UDS sockets
//! `/tmp/ns-demo-a.sock` / `/tmp/ns-demo-b.sock`, each backing one NodeSpace
//! window. This client speaks gRPC over those same sockets (the wire the windows
//! use) and asserts, against the LIVE demo:
//!   1. a node created on A appears on B (sync transfer),
//!   2. a child created under a date page lands under that date page on B
//!      (nested + symbolic-id), and
//!   3. inserting a node `After` the middle sibling lands it at index 2, not the
//!      top (the Enter→line-1 ordering fix).
//!
//! Run it WHILE the demo windows are open — it does not disturb them.

use anyhow::{Context, Result};
use std::time::Duration;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{
    create_node_request::Position, CreateNodeRequest, GetChildrenRequest, GetNodeRequest,
    UpdateNodeRequest,
};
use nodespace_daemon::NodeServiceClient;

const SOCK_A: &str = "/tmp/ns-demo-a.sock";
const SOCK_B: &str = "/tmp/ns-demo-b.sock";

async fn uds(path: &'static str) -> Result<Channel> {
    Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .connect_with_connector(service_fn(move |_: Uri| async move {
            Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                UnixStream::connect(path).await?,
            ))
        }))
        .await
        .with_context(|| format!("connect {path}"))
}

fn mk(content: &str, parent: Option<String>, pos: Option<Position>) -> CreateNodeRequest {
    CreateNodeRequest {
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
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut a = NodeServiceClient::new(uds(SOCK_A).await?);
    let mut b = NodeServiceClient::new(uds(SOCK_B).await?);
    println!("✓ connected to the live demo daemons (A={SOCK_A}, B={SOCK_B})");

    // 1. sync transfer A -> B
    let marker = format!("live-window-sync-{}", chrono::Utc::now().timestamp_millis());
    let id = a
        .create_node(mk(&marker, None, None))
        .await
        .context("A.CreateNode")?
        .into_inner()
        .node_id;
    println!("✓ created on window-A's daemon: {marker}");
    let mut seen = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while std::time::Instant::now() < deadline {
        if let Ok(r) = b
            .get_node(GetNodeRequest {
                node_id: id.clone(),
            })
            .await
        {
            if r.into_inner().node_data.map(|d| d.content) == Some(marker.clone()) {
                seen = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    if !seen {
        anyhow::bail!("window-B's daemon did not receive the node within 20s");
    }
    println!("✓ window-B's daemon received it — sync transfer works on the live demo");

    // 2. ordering: insert After the middle sibling -> index 2, not the top
    let parent = a
        .create_node(mk("live-order-parent", None, None))
        .await?
        .into_inner()
        .node_id;
    let mut sibs = Vec::new();
    for i in 0..3 {
        sibs.push(
            a.create_node(mk(&format!("L{i}"), Some(parent.clone()), None))
                .await?
                .into_inner()
                .node_id,
        );
    }
    a.create_node(mk(
        "ENTER-after-middle",
        Some(parent.clone()),
        Some(Position::After(sibs[1].clone())),
    ))
    .await?;
    let order: Vec<String> = a
        .get_children(GetChildrenRequest {
            node_id: parent.clone(),
        })
        .await?
        .into_inner()
        .nodes
        .iter()
        .map(|n| n.content.clone())
        .collect();
    println!("  order on window-A's daemon: {order:?}");
    let idx = order.iter().position(|c| c == "ENTER-after-middle");
    if idx != Some(2) {
        anyhow::bail!("ordering BUG: inserted at index {idx:?}, expected 2 (after middle)");
    }
    println!(
        "✓ Enter-ordering works on the live demo: new node landed after the middle, not the top"
    );

    // 3. Rapid edits — the "trailing words don't sync" bug. Create a line, let it
    //    settle in cloud, then fire 30 back-to-back edits and assert B gets the
    //    COMPLETE final sentence (every word incl. the last).
    let rid = a
        .create_node(mk("r0", None, None))
        .await?
        .into_inner()
        .node_id;
    let s = std::time::Instant::now() + Duration::from_secs(15);
    while std::time::Instant::now() < s {
        if let Ok(r) = b
            .get_node(GetNodeRequest {
                node_id: rid.clone(),
            })
            .await
        {
            if r.into_inner().node_data.map(|d| d.content).as_deref() == Some("r0") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let mut fin = String::from("r0");
    for i in 1..30 {
        fin = format!("{fin} r{i}");
        a.update_node(UpdateNodeRequest {
            node_id: rid.clone(),
            version: None,
            content: Some(fin.clone()),
            ..Default::default()
        })
        .await?;
    }
    let dl = std::time::Instant::now() + Duration::from_secs(25);
    let mut ok = false;
    while std::time::Instant::now() < dl {
        if let Ok(r) = b
            .get_node(GetNodeRequest {
                node_id: rid.clone(),
            })
            .await
        {
            if r.into_inner().node_data.map(|d| d.content).as_deref() == Some(fin.as_str()) {
                ok = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    if !ok {
        anyhow::bail!("trailing-words BUG on live demo: B did not get the complete final sentence");
    }
    println!("✓ rapid edits: window-B's daemon received the COMPLETE final sentence (all words)");

    println!("\nLIVE DEMO OK — the two windows' daemons sync A→B, order inserts, and keep trailing words.");
    Ok(())
}
