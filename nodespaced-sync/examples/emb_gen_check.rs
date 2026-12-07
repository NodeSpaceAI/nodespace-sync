//! Create a TOP-LEVEL text node on demo daemon A (UDS) — its own embeddable
//! root, unlike a node under a date page (date containers aren't embedded). Used
//! by the #180 embedding round-trip check: A generates a vector → push sweep →
//! cloud → B's pull sweep. `DRIVE_SOCK=b` targets daemon B instead.

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::CreateNodeRequest;
use nodespace_daemon::NodeServiceClient;

const SOCK_A: &str = "/tmp/ns-demo-a.sock";
const SOCK_B: &str = "/tmp/ns-demo-b.sock";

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
    let sock = if std::env::var("DRIVE_SOCK").as_deref() == Ok("b") {
        SOCK_B
    } else {
        SOCK_A
    };
    let mut c = NodeServiceClient::new(uds(sock).await?);

    let resp = c
        .create_node(CreateNodeRequest {
            node_type: "text".into(),
            content: "EMBTEST semantic search: the quick brown fox jumps over the lazy dog by the riverbank at dawn.".into(),
            parent_id: None, // top-level → its own embeddable root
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
        .context("create_node")?;
    println!(
        "✓ created top-level text node id={}",
        resp.into_inner().node_id
    );
    Ok(())
}
