//! Drive the "rel test → Enter → Tab → type" sequence on the LIVE two-window-demo
//! daemon A (UDS), so the change flows A → cloud → daemon B → window B's app. With
//! NS_FRONTEND_LOG set (two-window-demo.sh), window B's Svelte console lands in
//! /tmp/ns-fe-b.log — read it to see how the UI handles the synced reparent.
//!
//! Run while the two-window demo is up:  cargo run -p nodespaced-sync --example drive_rel_uds

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{
    move_node_request::Position as MovePos, CreateNodeRequest, GetNodeRequest, MoveNodeRequest,
    UpdateNodeRequest,
};
use nodespace_daemon::NodeServiceClient;

const SOCK_A: &str = "/tmp/ns-demo-a.sock";

async fn uds(path: &'static str) -> Result<Channel> {
    Endpoint::try_from("http://[::]:50051")?
        .connect_with_connector(service_fn(move |_: Uri| async move {
            Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                UnixStream::connect(path).await?,
            ))
        }))
        .await
        .context("connect UDS")
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut a = NodeServiceClient::new(uds(SOCK_A).await?);
    println!("✓ connected to demo daemon A ({SOCK_A})");

    // Use TODAY's date page (what the demo windows show). Materialise it first.
    let today = chrono::Local::now().format("%Y-%m-%d").to_string();
    let _ = a
        .create_node(mk("date", &today, None, Some(today.clone())))
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;

    // 1. "rel test"
    let n1 = a
        .create_node(mk("text", "rel test", Some(today.clone()), None))
        .await?
        .into_inner()
        .node_id;
    println!("✓ node1 (rel test) = {n1}");

    // 2. Enter → empty node2
    let n2 = a
        .create_node(mk("text", "", Some(today.clone()), None))
        .await?
        .into_inner()
        .node_id;
    println!("✓ node2 (empty) = {n2}");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // 3. Tab → indent node2 under node1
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
    .context("Tab/indent")?;
    println!("✓ indented node2 under node1");

    // 4. type content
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
    .await?;
    println!("✓ set node2 content — watch window B + /tmp/ns-fe-b.log");
    Ok(())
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
