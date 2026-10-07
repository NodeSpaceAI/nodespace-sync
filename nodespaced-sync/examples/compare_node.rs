//! Compare a node + its children between the two live demo daemons.
//!   NS_ROOT=<id> NS_SOCK_A=/tmp/ns-demo-a.sock NS_SOCK_B=/tmp/ns-demo-b.sock \
//!     cargo run -p nodespaced-sync --example compare_node

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{GetChildrenRequest, GetNodeRequest};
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

async fn dump(label: &str, sock: String, root: &str) -> Result<()> {
    let mut c = connect(sock).await?;
    let node = c
        .get_node(GetNodeRequest {
            node_id: root.into(),
        })
        .await
        .ok()
        .and_then(|r| r.into_inner().node_data);
    match node {
        Some(n) => println!(
            "[{label}] root {root}: type={} content={:?}",
            n.node_type, n.content
        ),
        None => println!("[{label}] root {root}: ABSENT"),
    }
    let kids = c
        .get_children(GetChildrenRequest {
            node_id: root.into(),
        })
        .await
        .map(|r| r.into_inner().nodes)
        .unwrap_or_default();
    println!("[{label}] {} child(ren):", kids.len());
    for k in &kids {
        println!("    - {:?} (id={})", k.content, k.id);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let root = std::env::var("NS_ROOT").expect("set NS_ROOT");
    let sock_a = std::env::var("NS_SOCK_A").unwrap_or_else(|_| "/tmp/ns-demo-a.sock".into());
    let sock_b = std::env::var("NS_SOCK_B").unwrap_or_else(|_| "/tmp/ns-demo-b.sock".into());
    dump("A", sock_a, &root).await?;
    println!();
    dump("B", sock_b, &root).await?;
    Ok(())
}
