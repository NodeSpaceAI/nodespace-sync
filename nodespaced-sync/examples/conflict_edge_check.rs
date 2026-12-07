//! Reproduce the live "typed line vanishes from the other window" failure: a
//! child is created on B, pulled by A, then BOTH edit it (the echo/concurrent
//! conflict). After the conflict settles, the child must STILL be attached under
//! the date page on BOTH windows — the live demo lost the edge on the loser side.
//!
//!   NS_SOCK_A=/tmp/ns-demo-a.sock NS_SOCK_B=/tmp/ns-demo-b.sock \
//!     cargo run -p nodespaced-sync --example conflict_edge_check

use anyhow::{Context, Result};
use std::time::Duration;
use tokio::net::UnixStream;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{CreateNodeRequest, GetChildrenRequest, UpdateNodeRequest};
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

async fn attached(
    cli: &mut NodeServiceClient<tonic::transport::Channel>,
    date: &str,
    child: &str,
) -> bool {
    cli.get_children(GetChildrenRequest {
        node_id: date.into(),
    })
    .await
    .map(|r| r.into_inner().nodes.iter().any(|n| n.id == child))
    .unwrap_or(false)
}

#[tokio::main]
async fn main() -> Result<()> {
    let sock_a = std::env::var("NS_SOCK_A").unwrap_or_else(|_| "/tmp/ns-demo-a.sock".into());
    let sock_b = std::env::var("NS_SOCK_B").unwrap_or_else(|_| "/tmp/ns-demo-b.sock".into());
    let mut a = connect(sock_a).await?;
    let mut b = connect(sock_b).await?;

    let nonce = 5000 + (chrono::Utc::now().timestamp_millis() % 3000);
    let date = (chrono::Utc::now() + chrono::Duration::days(nonce))
        .format("%Y-%m-%d")
        .to_string();
    for cli in [&mut a, &mut b] {
        cli.create_node(CreateNodeRequest {
            node_type: "date".into(),
            content: date.clone(),
            parent_id: None,
            properties: "{}".into(),
            collections: vec![],
            collection_ids: vec![],
            relationships: vec![],
            compare_skills: false,
            lifecycle_status: None,
            id: Some(date.clone()),
            position: None,
        })
        .await
        .context("create date page")?;
    }
    tokio::time::sleep(Duration::from_millis(700)).await;

    // B creates the child (user typing in window B).
    let child = b
        .create_node(CreateNodeRequest {
            node_type: "text".into(),
            content: "Node space".into(),
            parent_id: Some(date.clone()),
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
        .context("B create child")?
        .into_inner()
        .node_id;
    println!("✓ B created child {child} under {date}");

    // Wait for A to pull it AND attach it.
    let mut a_has = false;
    for _ in 0..40 {
        if attached(&mut a, &date, &child).await {
            a_has = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!("  A attached the pulled child: {a_has}");

    // Now BOTH edit the same node near-simultaneously (echo + user) → conflict.
    let _ = b
        .update_node(UpdateNodeRequest {
            node_id: child.clone(),
            version: None,
            content: Some("Node space B".into()),
            ..Default::default()
        })
        .await;
    let _ = a
        .update_node(UpdateNodeRequest {
            node_id: child.clone(),
            version: None,
            content: Some("Node space A".into()),
            ..Default::default()
        })
        .await;
    println!("✓ both windows edited the same child (conflict induced)");
    tokio::time::sleep(Duration::from_millis(2500)).await;

    let a_final = attached(&mut a, &date, &child).await;
    let b_final = attached(&mut b, &date, &child).await;
    println!("\nAfter conflict: child attached under date page —  A={a_final}  B={b_final}");
    if a_final && b_final {
        println!("✓ child stayed attached on BOTH after conflict");
        Ok(())
    } else {
        anyhow::bail!("BUG REPRODUCED: child orphaned after conflict (A={a_final} B={b_final}) — the has_child edge was lost on the conflict path");
    }
}
