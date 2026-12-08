//! Live two-window write: create a line under TODAY's date page on A and confirm
//! it appears UNDER the same date page on B (not orphaned). Run against the demo.
//!   NS_DATE=2026-06-08 NS_SOCK_A=/tmp/ns-demo-a.sock NS_SOCK_B=/tmp/ns-demo-b.sock \
//!     cargo run -p nodespaced-sync --example live_write_check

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

#[tokio::main]
async fn main() -> Result<()> {
    let date = std::env::var("NS_DATE").unwrap_or_else(|_| "2026-06-08".into());
    let mut a =
        connect(std::env::var("NS_SOCK_A").unwrap_or_else(|_| "/tmp/ns-demo-a.sock".into()))
            .await?;
    let mut b =
        connect(std::env::var("NS_SOCK_B").unwrap_or_else(|_| "/tmp/ns-demo-b.sock".into()))
            .await?;

    let marker = format!("LIVE-A->B-{}", chrono::Utc::now().timestamp_millis());
    let id = a
        .create_node(CreateNodeRequest {
            node_type: "text".into(),
            content: marker.clone(),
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
        .context("A create child under date")?
        .into_inner()
        .node_id;
    println!("✓ A created {marker:?} ({id}) under {date}");

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let on_b = b
            .get_children(GetChildrenRequest {
                node_id: date.clone(),
            })
            .await
            .map(|r| r.into_inner().nodes.iter().any(|n| n.content == marker))
            .unwrap_or(false);
        if on_b {
            println!("✓ appeared UNDER B's date page — live two-window sync works");
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            anyhow::bail!("BUG: line never appeared under B's date page within 20s");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}
