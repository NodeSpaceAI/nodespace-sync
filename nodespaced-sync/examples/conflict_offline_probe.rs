//! gRPC probe used by `scripts/conflict-offline-check.sh` (#189) to drive one
//! daemon while the orchestration script handles daemon lifecycle (kill/restart)
//! and the offline edit (direct sqlite write while the daemon is down).
//!
//! Also driven by `scripts/conflict-delete-check.sh`, the delete-vs-concurrent-edit
//! variant, which reuses these same ops (create/read/delete) to assert delete-wins.
//!
//! Ops (via NS_OP):
//!   create  — create a date page + a text child under it on NS_SOCK; prints
//!             `ID=<child>` and `DATE=<date>`.
//!   edit    — update NS_NODE_ID's content to NS_CONTENT on NS_SOCK.
//!   read    — print `CONTENT=<content>` of NS_NODE_ID under NS_DATE on NS_SOCK.

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{
    CreateNodeRequest, DeleteNodeRequest, GetChildrenRequest, UpdateNodeRequest,
};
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
    let sock = std::env::var("NS_SOCK").context("NS_SOCK required")?;
    let op = std::env::var("NS_OP").context("NS_OP required")?;
    let mut cli = connect(sock).await?;

    match op.as_str() {
        "create" => {
            let date = std::env::var("NS_DATE").context("NS_DATE required")?;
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
            let id = cli
                .create_node(CreateNodeRequest {
                    node_type: "text".into(),
                    content: "base".into(),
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
                .context("create child")?
                .into_inner()
                .node_id;
            println!("ID={id}");
            println!("DATE={date}");
        }
        "edit" => {
            let id = std::env::var("NS_NODE_ID").context("NS_NODE_ID required")?;
            let content = std::env::var("NS_CONTENT").context("NS_CONTENT required")?;
            cli.update_node(UpdateNodeRequest {
                node_id: id,
                version: None,
                content: Some(content),
                ..Default::default()
            })
            .await
            .context("edit node")?;
            println!("OK");
        }
        "delete" => {
            let id = std::env::var("NS_NODE_ID").context("NS_NODE_ID required")?;
            cli.delete_node(DeleteNodeRequest {
                node_id: id,
                version: None,
                dry_run: false,
                expected_descendant_count: None,
                expected_node_type: None,
            })
            .await
            .context("delete node")?;
            println!("OK");
        }
        "read" => {
            let id = std::env::var("NS_NODE_ID").context("NS_NODE_ID required")?;
            let date = std::env::var("NS_DATE").context("NS_DATE required")?;
            let content = cli
                .get_children(GetChildrenRequest { node_id: date })
                .await
                .context("get_children")?
                .into_inner()
                .nodes
                .into_iter()
                .find(|n| n.id == id)
                .map(|n| n.content)
                .unwrap_or_default();
            println!("CONTENT={content}");
        }
        other => anyhow::bail!("unknown NS_OP={other}"),
    }
    Ok(())
}
