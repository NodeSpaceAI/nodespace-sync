//! Stress the has_child orphan-edge race (the "typed line doesn't appear in the
//! other window" bug). Rapidly create N children under a date page on daemon A
//! with NO settle, so the node + has_child realtime events interleave and edges
//! frequently beat their nodes on B. Every child must still attach under B's
//! date page — proving the pull-side buffer-and-retry (drain_pending_edges).
//!
//!   NS_SOCK_A=/tmp/ns-demo-a.sock NS_SOCK_B=/tmp/ns-demo-b.sock \
//!     cargo run -p nodespaced-sync --example race_datepage_check

use anyhow::{Context, Result};
use std::time::Duration;
use tokio::net::UnixStream;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{CreateNodeRequest, GetChildrenRequest};
use nodespace_daemon::NodeServiceClient;

async fn connect(sock: String) -> Result<NodeServiceClient<tonic::transport::Channel>> {
    let ch = Endpoint::try_from("http://[::]:50051")?
        .connect_with_connector(service_fn(move |_: Uri| {
            let s = sock.clone();
            async move {
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(UnixStream::connect(s).await?))
            }
        }))
        .await
        .context("connect uds")?;
    Ok(NodeServiceClient::new(ch))
}

fn mk(content: &str, parent: Option<String>, id: Option<String>, ntype: &str) -> CreateNodeRequest {
    CreateNodeRequest {
        node_type: ntype.into(),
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

#[tokio::main]
async fn main() -> Result<()> {
    let sock_a = std::env::var("NS_SOCK_A").unwrap_or_else(|_| "/tmp/ns-demo-a.sock".into());
    let sock_b = std::env::var("NS_SOCK_B").unwrap_or_else(|_| "/tmp/ns-demo-b.sock".into());
    let mut node_a = connect(sock_a).await?;
    let mut node_b = connect(sock_b).await?;

    // A fresh per-run date page so we count only this run's children.
    let nonce = 4000 + (chrono::Utc::now().timestamp_millis() % 4000);
    let date = (chrono::Utc::now() + chrono::Duration::days(nonce))
        .format("%Y-%m-%d")
        .to_string();
    // BOTH windows independently materialise the same date page locally (each
    // desktop app creates today's page on launch) — so the date node exists on B
    // as a LOCAL node, not one pulled from A. This is the real two-window setup and
    // reproduces the date-page create-conflict the live demo hit.
    node_a
        .create_node(mk(&date, None, Some(date.clone()), "date"))
        .await
        .context("A.create date page")?;
    node_b
        .create_node(mk(&date, None, Some(date.clone()), "date"))
        .await
        .context("B.create date page")?;
    tokio::time::sleep(Duration::from_millis(800)).await;

    const N: usize = 15;
    for i in 0..N {
        node_a
            .create_node(mk(
                &format!("race-line-{i}"),
                Some(date.clone()),
                None,
                "text",
            ))
            .await
            .with_context(|| format!("A.create child {i}"))?;
        // No settle — hammer so edges interleave with / beat their nodes on B.
    }
    println!("✓ created {N} children under {date} on A with no settle");

    // B must end up with all N attached UNDER the date page (not orphaned).
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut best = 0;
    loop {
        let count = node_b
            .get_children(GetChildrenRequest {
                node_id: date.clone(),
            })
            .await
            .map(|r| {
                r.into_inner()
                    .nodes
                    .iter()
                    .filter(|n| n.content.starts_with("race-line-"))
                    .count()
            })
            .unwrap_or(0);
        best = best.max(count);
        if count >= N {
            println!("✓ all {N} children attached under B's date page — orphan-edge race handled");
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            anyhow::bail!(
                "BUG: only {best}/{N} children attached under B's date page — \
                 {} edges orphaned (node landed but has_child never (re)applied)",
                N - best
            );
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
}
