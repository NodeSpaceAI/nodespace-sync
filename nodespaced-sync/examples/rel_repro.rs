//! Focused repro of the UI "Enter then Tab to make a child" case (epic #162).
//!
//! Mimics exactly what the desktop app does when you type a node, press Enter to
//! make a sibling, then Tab to indent it under the first node — INCLUDING that the
//! second node is created EMPTY and its content is typed AFTER the indent. Asserts
//! the receiver (B) shows node1 with node2 as its CHILD, not two flat siblings.
//!
//! Run like structural_sync_check (two daemons on :50071/:50072). RUST_LOG=debug
//! to see the apply path.

use anyhow::{Context, Result};
use std::time::{Duration, Instant};

use nodespace_daemon::nodespace::{
    move_node_request::Position as MovePos, CreateNodeRequest, GetChildrenRequest, GetNodeRequest,
    MoveNodeRequest, UpdateNodeRequest,
};
use nodespace_daemon::NodeServiceClient;
use tonic::transport::Channel;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let ch_a = Channel::from_static("http://[::1]:50071")
        .connect()
        .await
        .context("connect A")?;
    let ch_b = Channel::from_static("http://[::1]:50072")
        .connect()
        .await
        .context("connect B")?;
    let mut a = NodeServiceClient::new(ch_a);
    let mut b = NodeServiceClient::new(ch_b);

    // Fresh per-run date page so we don't fight accumulated state.
    let nonce = chrono::Utc::now().timestamp_millis() % 9000 + 1000;
    let dpage = (chrono::Utc::now() + chrono::Duration::days(nonce))
        .format("%Y-%m-%d")
        .to_string();
    a.create_node(mk("date", &dpage, None, Some(dpage.clone())))
        .await
        .context("date page")?;
    tokio::time::sleep(Duration::from_millis(600)).await;

    // 1. Type "rel test" → node1 under the date page.
    let n1 = a
        .create_node(mk("text", "rel test", Some(dpage.clone()), None))
        .await?
        .into_inner()
        .node_id;
    eprintln!("A: created node1 (rel test) = {n1}");

    // 2. Enter → node2, EMPTY, sibling of node1 under the date page.
    let n2 = a
        .create_node(mk("text", "", Some(dpage.clone()), None))
        .await?
        .into_inner()
        .node_id;
    eprintln!("A: created node2 (empty) = {n2}");

    // 3. Tab → indent node2 under node1 (the preceding sibling), as indentNode does.
    let v = a
        .get_node(GetNodeRequest {
            node_id: n2.clone(),
        })
        .await?
        .into_inner()
        .node_data
        .unwrap()
        .version;
    a.move_node(MoveNodeRequest {
        node_id: n2.clone(),
        version: v,
        new_parent_id: Some(n1.clone()),
        position: Some(MovePos::End(true)),
    })
    .await
    .context("Tab/indent move")?;
    eprintln!("A: moved node2 under node1 (Tab)");

    // 4. Type "child of rel test" → node2 content.
    let v = a
        .get_node(GetNodeRequest {
            node_id: n2.clone(),
        })
        .await?
        .into_inner()
        .node_data
        .unwrap()
        .version;
    a.update_node(UpdateNodeRequest {
        node_id: n2.clone(),
        version: Some(v),
        content: Some("child of rel test".into()),
        ..Default::default()
    })
    .await
    .context("type child content")?;
    eprintln!("A: set node2 content");

    // Poll B: node2 must be a CHILD of node1, and NOT a direct child of the date page.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let under_n1 = children(&mut b, &n1).await;
        let under_dp = children(&mut b, &dpage).await;
        let child_ok = under_n1.iter().any(|(id, _)| id == &n2);
        let not_sibling = !under_dp.iter().any(|(id, _)| id == &n2);
        if child_ok && not_sibling {
            eprintln!("\n✅ B: node2 is a CHILD of node1 (correct).");
            eprintln!(
                "   B children of node1: {:?}",
                under_n1.iter().map(|(_, c)| c).collect::<Vec<_>>()
            );
            return Ok(());
        }
        if Instant::now() > deadline {
            eprintln!("\n❌ B WRONG after 20s:");
            eprintln!(
                "   B children of date page: {:?}",
                under_dp.iter().map(|(_, c)| c).collect::<Vec<_>>()
            );
            eprintln!(
                "   B children of node1:     {:?}",
                under_n1.iter().map(|(_, c)| c).collect::<Vec<_>>()
            );
            eprintln!(
                "   (node2={n2})  child_under_n1={child_ok}  removed_from_datepage={not_sibling}"
            );
            anyhow::bail!("repro failed: node2 not nested under node1 on B");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

fn mk(
    node_type: &str,
    content: &str,
    parent: Option<String>,
    id: Option<String>,
) -> CreateNodeRequest {
    CreateNodeRequest {
        node_type: node_type.into(),
        content: content.into(),
        parent_id: parent,
        properties: "{}".into(),
        collections: vec![],
        collection_ids: vec![],
        relationships: vec![],
        compare_skills: false,
        lifecycle_status: None,
        id,
        position: None,
    }
}

async fn children(node: &mut NodeServiceClient<Channel>, parent: &str) -> Vec<(String, String)> {
    match node
        .get_children(GetChildrenRequest {
            node_id: parent.into(),
        })
        .await
    {
        Ok(r) => r
            .into_inner()
            .nodes
            .into_iter()
            .map(|n| (n.id, n.content))
            .collect(),
        Err(_) => vec![],
    }
}
