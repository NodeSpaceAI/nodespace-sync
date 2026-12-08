//! Drive creation of MANY node types on the LIVE two-window-demo daemon A (UDS),
//! so each flows A → cloud → daemon B. After running, inspect daemon B's DB to
//! confirm every node_type + its properties round-tripped:
//!
//!   sqlite3 /tmp/ns-demo-b/db \
//!     "SELECT node_type, content, properties FROM node WHERE content LIKE 'TYPETEST%';"
//!
//! Run while the two-window demo is up:
//!   cargo run -p nodespaced-sync --example drive_types_uds

use anyhow::{Context, Result};
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

use nodespace_daemon::nodespace::{CreateNodeRequest, GetNodeRequest};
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
    // Default drives daemon A; `DRIVE_SOCK=b` drives daemon B (reverse-direction test).
    let sock = if std::env::var("DRIVE_SOCK").as_deref() == Ok("b") {
        SOCK_B
    } else {
        SOCK_A
    };
    let mut a = NodeServiceClient::new(uds(sock).await?);
    println!("✓ connected to demo daemon ({sock})");

    // Use TODAY's date page; materialise it first so nodes have a parent to render under.
    let today = chrono::Local::now().format("%Y-%m-%d").to_string();
    let _ = a
        .create_node(mk("date", &today, None, Some(today.clone()), "{}"))
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;

    // Tag content with which daemon created it, so reverse-direction (B) nodes are
    // distinguishable from forward (A) nodes when inspecting the peer DB.
    let tag = if sock == SOCK_B {
        "TYPETEST-B"
    } else {
        "TYPETEST"
    };

    // (node_type, content-suffix, properties-json) — one node per type, child of today's page.
    let cases: &[(&str, &str, &str)] = &[
        (
            "task",
            "task open",
            r#"{"status":"open","priority":"high"}"#,
        ),
        ("task", "task done", r#"{"status":"done","priority":"low"}"#),
        ("checkbox", "checkbox", r#"{"checked":true}"#),
        ("header", "header", r#"{"level":2}"#),
        ("code-block", "code", r#"{"language":"rust"}"#),
        ("quote-block", "quote", "{}"),
        ("query", "query", "{}"),
    ];

    for (node_type, suffix, props) in cases {
        let content = format!("{tag} {suffix}");
        match a
            .create_node(mk(node_type, &content, Some(today.clone()), None, props))
            .await
        {
            Ok(resp) => {
                let id = resp.into_inner().node_id;
                // Read it back to confirm the daemon accepted node_type + properties.
                let got = a
                    .get_node(GetNodeRequest {
                        node_id: id.clone(),
                    })
                    .await?
                    .into_inner()
                    .node_data
                    .unwrap();
                println!(
                    "✓ created {:<12} id={}  type={}  props={}",
                    node_type,
                    &id[..8],
                    got.node_type,
                    got.properties
                );
            }
            Err(e) => println!("✗ FAILED {node_type}: {e}"),
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }

    println!("\nNow inspect daemon B:  sqlite3 /tmp/ns-demo-b/db \"SELECT node_type,content,properties FROM node WHERE content LIKE 'TYPETEST%';\"");
    Ok(())
}

fn mk(
    node_type: &str,
    content: &str,
    parent: Option<String>,
    id: Option<String>,
    properties: &str,
) -> CreateNodeRequest {
    CreateNodeRequest {
        node_type: node_type.into(),
        content: content.into(),
        parent_id: parent,
        properties: properties.into(),
        collections: vec![],
        collection_ids: vec![],
        relationships: vec![],
        compare_skills: false,
        lifecycle_status: None,
        id,
        position: None,
    }
}
