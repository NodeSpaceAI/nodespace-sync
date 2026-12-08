//! Live two-daemon concurrent-edit LWW round-trip (#189).
//!
//! Driven by `scripts/conflict-lww-check.sh`, which mints an owner JWT headlessly,
//! launches the two daemons, and then runs this example against their sockets.
//!
//! The resolver's *decision* is unit-tested (src/conflict.rs); this proves the
//! end-to-end behavior against two real daemons sharing one Supabase node: when
//! both edit the same node, OCC detects the divergence and **true Last-Writer-Wins
//! by `modified_at`** resolves it — the later edit's content wins and BOTH devices
//! converge to it (no duplicate, no orphan, no lost node).
//!
//! Both daemons are online here, and the two edits are *sequenced* (a short gap),
//! so the second writer is deterministically newer and must win on both sides.
//! (The offline pull-before-push variant — B edits while disconnected, A edits to
//! cloud, B reconnects — is the deeper test tracked in #189; it needs daemon
//! restart orchestration around this example.)
//!
//!   NS_SOCK_A=/tmp/ns-demo-a.sock NS_SOCK_B=/tmp/ns-demo-b.sock \
//!     cargo run -p nodespaced-sync --example conflict_lww_check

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

/// The child's current content on this device (empty string if not present yet).
async fn content_of(
    cli: &mut NodeServiceClient<tonic::transport::Channel>,
    date: &str,
    child: &str,
) -> String {
    cli.get_children(GetChildrenRequest {
        node_id: date.into(),
    })
    .await
    .ok()
    .and_then(|r| {
        r.into_inner()
            .nodes
            .into_iter()
            .find(|n| n.id == child)
            .map(|n| n.content)
    })
    .unwrap_or_default()
}

/// Poll until both devices report the same non-empty content (converged), or time
/// out. Returns the converged content (or the last-seen A/B pair on timeout).
async fn await_convergence(
    a: &mut NodeServiceClient<tonic::transport::Channel>,
    b: &mut NodeServiceClient<tonic::transport::Channel>,
    date: &str,
    child: &str,
) -> (String, String) {
    let mut ca = String::new();
    let mut cb = String::new();
    for _ in 0..40 {
        ca = content_of(a, date, child).await;
        cb = content_of(b, date, child).await;
        if !ca.is_empty() && ca == cb {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    (ca, cb)
}

#[tokio::main]
async fn main() -> Result<()> {
    let sock_a = std::env::var("NS_SOCK_A").unwrap_or_else(|_| "/tmp/ns-demo-a.sock".into());
    let sock_b = std::env::var("NS_SOCK_B").unwrap_or_else(|_| "/tmp/ns-demo-b.sock".into());
    let mut a = connect(sock_a).await?;
    let mut b = connect(sock_b).await?;

    // A unique future-dated page so this run never collides with demo data.
    let nonce = 6000 + (chrono::Utc::now().timestamp_millis() % 3000);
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

    // A creates the shared child; wait until B has pulled it (same base version).
    let child = a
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
        .context("A create child")?
        .into_inner()
        .node_id;
    let mut shared = false;
    for _ in 0..40 {
        if content_of(&mut b, &date, &child).await == "base" {
            shared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!("✓ node {child} shared to both at base version: {shared}");
    if !shared {
        anyhow::bail!("setup failed: B never received the base node");
    }

    // Concurrent edit, sequenced so B is deterministically the LATER (newer) writer.
    a.update_node(UpdateNodeRequest {
        node_id: child.clone(),
        version: None,
        content: Some("edited-by-A".into()),
        ..Default::default()
    })
    .await
    .context("A edit")?;
    tokio::time::sleep(Duration::from_millis(400)).await;
    b.update_node(UpdateNodeRequest {
        node_id: child.clone(),
        version: None,
        content: Some("edited-by-B-newer".into()),
        ..Default::default()
    })
    .await
    .context("B edit (newer)")?;
    println!("✓ A edited, then B edited later (B is the newer writer)");

    let (ca, cb) = await_convergence(&mut a, &mut b, &date, &child).await;
    println!("\n════════════ CONCURRENT-EDIT LWW (node {child}) ════════════");
    println!("A sees: {ca:?}");
    println!("B sees: {cb:?}");
    println!("═══════════════════════════════════════════════════════════");

    // Both must converge (no orphan/duplicate) AND to the newer writer's content.
    if ca.is_empty() || ca != cb {
        anyhow::bail!("FAIL — devices did not converge (A={ca:?} B={cb:?})");
    }
    if ca != "edited-by-B-newer" {
        anyhow::bail!(
            "FAIL — converged to {ca:?}, expected the newer writer's edit \
             'edited-by-B-newer' (LWW-by-modified_at)"
        );
    }
    println!("✅ PASS — both converged to the newer writer's edit (true LWW)");
    Ok(())
}
