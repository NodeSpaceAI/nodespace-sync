//! Does a PULLED change reach the desktop window? (the "typing doesn't appear
//! in the next window" bug)
//!
//! The desktop app learns of node changes by consuming the daemon's `WatchNodes`
//! gRPC stream (see desktop-app `watcher.rs`). When daemon B applies a change it
//! PULLED from cloud (origin-tagged `sync-service` for echo prevention), it must
//! still emit a `NodeEvent` on that stream — otherwise window B never re-renders
//! and the edit "doesn't transfer" even though B's local DB has it.
//!
//! This harness opens a `WatchNodes` stream on daemon B, creates+edits a node on
//! daemon A, and asserts B's stream delivers the created/updated event. Run
//! against the live demo sockets:
//!   NS_SOCK_A=/tmp/ns-demo-a.sock NS_SOCK_B=/tmp/ns-demo-b.sock \
//!     cargo run -p nodespaced-sync --example watch_notify_check

use anyhow::{Context, Result};
use std::time::Duration;
use tokio::net::UnixStream;
use tokio_stream::StreamExt;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{
    node_event::Event as NodeEventKind, CreateNodeRequest, WatchRequest,
};
use nodespace_daemon::NodeServiceClient;

fn mk(content: &str, parent: Option<String>) -> CreateNodeRequest {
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
        position: None,
    }
}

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
    let sock_a = std::env::var("NS_SOCK_A").unwrap_or_else(|_| "/tmp/ns-demo-a.sock".into());
    let sock_b = std::env::var("NS_SOCK_B").unwrap_or_else(|_| "/tmp/ns-demo-b.sock".into());

    let mut node_a = connect(sock_a).await?;
    let mut node_b = connect(sock_b.clone()).await?;

    // Open the WatchNodes stream on B — exactly what window B's watcher does.
    let mut stream = node_b
        .watch_nodes(WatchRequest::default())
        .await
        .context("B.WatchNodes")?
        .into_inner();
    println!("✓ opened WatchNodes stream on window-B's daemon");

    // The REAL two-window case: typing on a date page creates a CHILD of the date
    // node. For it to appear in window B the stream must deliver BOTH the child's
    // node:created AND the has_child relationship:created (the latter attaches it
    // to the page tree via `applyHasChildCreated`). Create a parent, then a child.
    let stamp = chrono::Utc::now().timestamp_millis();
    let parent_id = node_a
        .create_node(mk(&format!("wn-parent-{stamp}"), None))
        .await
        .context("A.CreateNode parent")?
        .into_inner()
        .node_id;
    let child_id = node_a
        .create_node(mk(&format!("wn-child-{stamp}"), Some(parent_id.clone())))
        .await
        .context("A.CreateNode child")?
        .into_inner()
        .node_id;
    println!("✓ created parent+child on window-A's daemon (child={child_id})");

    // Watch B's stream for: (1) the child node:created, (2) the has_child
    // relationship:created linking parent→child. Both are required for the node
    // to actually render under the page in window B.
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    let mut saw_node = false;
    let mut saw_edge = false;
    while !(saw_node && saw_edge) {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            anyhow::bail!(
                "BUG: B stream incomplete — node:created={saw_node} has_child rel:created={saw_edge}. \
                 If the node arrived but NOT the has_child edge, the child lands in B's store but is \
                 never attached to the page tree → 'typing doesn't appear in the next window'."
            );
        }
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(ev))) => match &ev.event {
                Some(NodeEventKind::Created(c)) if c.id == child_id => {
                    println!("  B: node:created for child");
                    saw_node = true;
                }
                Some(NodeEventKind::RelationshipCreated(r))
                    if r.relationship_type == "has_child" && r.to_id.ends_with(&child_id) =>
                {
                    println!(
                        "  B: relationship:created has_child {} -> {}",
                        r.from_id, r.to_id
                    );
                    saw_edge = true;
                }
                _ => {}
            },
            Ok(Some(Err(e))) => anyhow::bail!("B stream error: {e}"),
            Ok(None) => anyhow::bail!("B stream closed unexpectedly"),
            Err(_) => {}
        }
    }
    println!(
        "\n✓ window-B's stream delivered BOTH the child node AND its has_child edge — \
         a node typed on a page in window A WILL render under that page in window B."
    );
    Ok(())
}
