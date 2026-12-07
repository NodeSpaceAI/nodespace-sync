//! Structural-sync diagnostic harness (epic #162, ticket S1 / #163).
//!
//! The propagation smoke proves node *content* round-trips A→B. This harness
//! proves the **graph structure** round-trips too: parent/child linkage, sibling
//! **ordering**, reparent (indent), reorder, outdent / move-to-root, and mentions.
//! It is the repro for the user's "press Tab to make a node a child doesn't sync"
//! report and the regression gate for the full-graph sync epic (#162).
//!
//! Shape mirrors `propagation_smoke` — two `nodespaced` daemons already
//! running with `--auto-signin` against a shared cloud collection (driven by
//! `scripts/structural-sync-check.sh`). All structure hangs off a fresh per-run
//! **date page** (the proven-RLS-safe parent: its `member_of` edge lets child
//! `has_child` edges pass the relationships INSERT check).
//!
//! Output: a PASS/FAIL matrix. All checks are now baseline (`blocked_by: None`) —
//! the epic's gaps are closed, so any failure is a real regression. A check may be
//! tagged `blocked_by: Some("S#")` while its fix is in flight (fails only under
//! `STRICT=1`); the harness exits non-zero on any baseline failure.

use anyhow::{Context, Result};
use std::time::{Duration, Instant};
use tokio_stream::StreamExt;

pub mod pb {
    tonic::include_proto!("nodespace.sync.v1");
}

use nodespace_daemon::nodespace::{
    create_node_request::Position, move_node_request::Position as MovePos,
    reorder_node_request::Position as ReorderPos, CreateNodeRequest, GetChildrenRequest,
    GetNodeRequest, MentionTargetRequest, MoveNodeRequest, NodeData, ReorderNodeRequest,
    UpdateNodeRequest,
};
use nodespace_daemon::NodeServiceClient;
use pb::cloud_sync_service_client::CloudSyncServiceClient;
use pb::sync_status_event::State as PbState;
use pb::WatchSyncStatusRequest;
use tonic::transport::Channel;

const ADDR_A: &str = "http://[::1]:50071";
const ADDR_B: &str = "http://[::1]:50072";
const PROP_TIMEOUT: Duration = Duration::from_secs(20);

struct Check {
    name: &'static str,
    pass: bool,
    detail: String,
    blocked_by: Option<&'static str>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init(); // RUST_LOG drives verbosity (script sets warn)

    let ch_a = Channel::from_static(ADDR_A)
        .connect_timeout(Duration::from_secs(3))
        .connect()
        .await
        .context("connect A")?;
    let ch_b = Channel::from_static(ADDR_B)
        .connect_timeout(Duration::from_secs(3))
        .connect()
        .await
        .context("connect B")?;

    let mut a = NodeServiceClient::new(ch_a.clone());
    let mut b = NodeServiceClient::new(ch_b.clone());
    let mut sync_a = CloudSyncServiceClient::new(ch_a);
    let mut sync_b = CloudSyncServiceClient::new(ch_b);

    eprintln!("⏳ waiting for both daemons to reach CONNECTED ...");
    wait_connected(&mut sync_a, "A").await?;
    wait_connected(&mut sync_b, "B").await?;

    let mut checks: Vec<Check> = Vec::new();

    // ── Fresh per-run date page = stable, RLS-safe parent (see propagation_smoke). ──
    let nonce_days = chrono::Utc::now().timestamp_millis() % 9000 + 1000;
    let dpage = (chrono::Utc::now() + chrono::Duration::days(nonce_days))
        .format("%Y-%m-%d")
        .to_string();
    a.create_node(mk("date", &dpage, None, Some(dpage.clone()), None))
        .await
        .context("A.create date page")?;
    tokio::time::sleep(Duration::from_millis(600)).await;

    // Create three children s0,s1,s2 under the date page on A.
    let mut sib_ids = Vec::new();
    for i in 0..3 {
        let id = a
            .create_node(mk(
                "text",
                &format!("s{i}"),
                Some(dpage.clone()),
                None,
                None,
            ))
            .await
            .with_context(|| format!("A.create s{i}"))?
            .into_inner()
            .node_id;
        sib_ids.push(id);
    }

    // ── Check 1: parenting/linkage round-trips (baseline — must pass). ──
    let (ok, got) = wait_children(&mut b, &dpage, PROP_TIMEOUT, |c| {
        ["s0", "s1", "s2"].iter().all(|s| c.iter().any(|x| x == s))
    })
    .await;
    checks.push(Check {
        name: "parent/child linkage syncs (3 children land under parent on B)",
        pass: ok,
        detail: format!("B children of date page: {got:?}"),
        blocked_by: None,
    });

    // ── Check 2: sibling ORDER on create+insert-after round-trips (G1/G2 → S2). ──
    // Insert "smid" After(s1): A order = [s0, s1, smid, s2]. B must match.
    a.create_node(mk(
        "text",
        "smid",
        Some(dpage.clone()),
        None,
        Some(Position::After(sib_ids[1].clone())),
    ))
    .await
    .context("A.create smid after s1")?;
    let a_order = children_contents(&mut a, &dpage).await;
    let (ok, got) = wait_children(&mut b, &dpage, PROP_TIMEOUT, |c| {
        only(c, &["s0", "s1", "smid", "s2"]) == ["s0", "s1", "smid", "s2"]
    })
    .await;
    checks.push(Check {
        name: "sibling ORDER syncs after insert-after-middle",
        pass: ok,
        detail: format!(
            "A order={a_order:?}  vs  B order={:?}",
            only(&got, &["s0", "s1", "smid", "s2"])
        ),
        blocked_by: None,
    });

    // ── Check 2b: the originator's OWN order must NOT shift when the cloud echoes
    // its edge back (the "Enter jumps to top" regression). Give the echo a moment to
    // round-trip, then re-read A — smid must still sit between s1 and s2 on A. ──
    tokio::time::sleep(Duration::from_secs(4)).await;
    let a_after_echo = only(
        &children_contents(&mut a, &dpage).await,
        &["s0", "s1", "smid", "s2"],
    );
    checks.push(Check {
        name: "originator order stable after echo (Enter doesn't jump to top)",
        pass: a_after_echo == ["s0", "s1", "smid", "s2"],
        detail: format!("A order after echo round-trip: {a_after_echo:?}"),
        blocked_by: None,
    });

    // ── Check 3: REPARENT / indent (move s2 under s1) round-trips (G5 → S3). ──
    let v = version(&mut a, &sib_ids[2]).await?;
    a.move_node(MoveNodeRequest {
        node_id: sib_ids[2].clone(),
        version: v,
        new_parent_id: Some(sib_ids[1].clone()),
        position: Some(MovePos::End(true)),
    })
    .await
    .context("A.move s2 under s1")?;
    // 3a: new linkage appears on B.
    let (ok_new, _) = wait_children(&mut b, &sib_ids[1], PROP_TIMEOUT, |c| {
        c.iter().any(|x| x == "s2")
    })
    .await;
    checks.push(Check {
        name: "indent/reparent: new parent link syncs (s2 becomes child of s1 on B)",
        pass: ok_new,
        detail: format!(
            "B children of s1: {:?}",
            children_contents(&mut b, &sib_ids[1]).await
        ),
        blocked_by: None,
    });
    // 3b: old linkage removed on B (s2 no longer a direct child of the date page).
    let (ok_old, got_old) = wait_children(&mut b, &dpage, Duration::from_secs(6), |c| {
        !c.iter().any(|x| x == "s2")
    })
    .await;
    checks.push(Check {
        name: "indent/reparent: OLD parent link removed on B (no stale edge)",
        pass: ok_old,
        detail: format!("B children of date page still: {got_old:?}"),
        blocked_by: None,
    });

    // ── Check 4: pure REORDER (move s0 after s1, same parent) round-trips. Fixed in
    // S2 (reorder already emits RelationshipUpdated; it just needed the order carried
    // + applied + an upsert so the existing edge's order updates). ──
    let v = version(&mut a, &sib_ids[0]).await?;
    a.reorder_node(ReorderNodeRequest {
        node_id: sib_ids[0].clone(),
        version: v,
        position: Some(ReorderPos::After(sib_ids[1].clone())),
    })
    .await
    .context("A.reorder s0 after s1")?;
    let a_order = only(
        &children_contents(&mut a, &dpage).await,
        &["s0", "s1", "smid"],
    );
    let (ok, got) = wait_children(&mut b, &dpage, PROP_TIMEOUT, |c| {
        only(c, &["s0", "s1", "smid"]) == a_order.as_slice()
    })
    .await;
    checks.push(Check {
        name: "pure reorder (move up/down) syncs",
        pass: ok,
        detail: format!(
            "A order={a_order:?}  vs  B order={:?}",
            only(&got, &["s0", "s1", "smid"])
        ),
        blocked_by: None,
    });

    // ── Check 5: OUTDENT / move-to-root (s1 → root) propagates removal (G4/G6 → S3/S4). ──
    let v = version(&mut a, &sib_ids[1]).await?;
    a.move_node(MoveNodeRequest {
        node_id: sib_ids[1].clone(),
        version: v,
        new_parent_id: None, // → root
        position: Some(MovePos::End(true)),
    })
    .await
    .context("A.move s1 to root")?;
    let (ok, got) = wait_children(&mut b, &dpage, Duration::from_secs(8), |c| {
        !c.iter().any(|x| x == "s1")
    })
    .await;
    checks.push(Check {
        name: "outdent / move-to-root: parent link removed on B",
        pass: ok,
        detail: format!("B children of date page still: {got:?}"),
        blocked_by: None,
    });

    // ── Check 6: MENTIONS round-trip (S5). Mentions are derived from content
    // (`nodespace://<id>`), so they should propagate via content sync — the
    // receiver re-derives them. Create a target + a node, then EDIT the node's
    // content to mention the target (mentions derive on update, not create), and
    // assert B reports the same outgoing mention. ──
    let target = a
        .create_node(mk(
            "text",
            "mention-target",
            Some(dpage.clone()),
            None,
            None,
        ))
        .await
        .context("A.create mention target")?
        .into_inner()
        .node_id;
    let src = a
        .create_node(mk("text", "mention-src", Some(dpage.clone()), None, None))
        .await
        .context("A.create mention src")?
        .into_inner()
        .node_id;
    let v = version(&mut a, &src).await?;
    a.update_node(UpdateNodeRequest {
        node_id: src.clone(),
        version: Some(v),
        content: Some(format!("see nodespace://{target}")),
        ..Default::default()
    })
    .await
    .context("A.update src with mention")?;
    let deadline = Instant::now() + PROP_TIMEOUT;
    let mut b_mentions = Vec::new();
    let ok = loop {
        if let Ok(r) = b
            .get_outgoing_mentions(MentionTargetRequest {
                node_id: src.clone(),
            })
            .await
        {
            b_mentions = r.into_inner().node_ids;
            if b_mentions.iter().any(|m| m == &target) {
                break true;
            }
        }
        if Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    checks.push(Check {
        name: "mentions round-trip (re-derived from synced content on B)",
        pass: ok,
        detail: format!("B outgoing mentions of src: {b_mentions:?} (want {target})"),
        blocked_by: None,
    });

    // ── Check 7: lifecycle_status (trash/archive) round-trips (S7). Archive a node
    // on A; B must reflect the new lifecycle_status. ──
    let life = a
        .create_node(mk(
            "text",
            "lifecycle-node",
            Some(dpage.clone()),
            None,
            None,
        ))
        .await
        .context("A.create lifecycle node")?
        .into_inner()
        .node_id;
    let (landed, _) = wait_node(&mut b, &life, PROP_TIMEOUT, |d| {
        d.content == "lifecycle-node"
    })
    .await;
    let v = version(&mut a, &life).await?;
    a.update_node(UpdateNodeRequest {
        node_id: life.clone(),
        version: Some(v),
        lifecycle_status: Some("archived".into()),
        ..Default::default()
    })
    .await
    .context("A.archive lifecycle node")?;
    let (ok, last) = wait_node(&mut b, &life, PROP_TIMEOUT, |d| {
        d.lifecycle_status == "archived"
    })
    .await;
    checks.push(Check {
        name: "lifecycle_status (trash/archive) round-trips",
        pass: ok && landed,
        detail: format!(
            "B lifecycle_status: {:?} (want \"archived\")",
            last.map(|d| d.lifecycle_status)
        ),
        blocked_by: None,
    });

    print_matrix(&checks)
}

// ── helpers ───────────────────────────────────────────────────────────────────

fn mk(
    node_type: &str,
    content: &str,
    parent: Option<String>,
    id: Option<String>,
    position: Option<Position>,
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
        position,
    }
}

/// Poll a node on the given daemon until `pred` holds or timeout. Returns the last
/// observed NodeData (if any).
async fn wait_node(
    node: &mut NodeServiceClient<Channel>,
    id: &str,
    timeout: Duration,
    pred: impl Fn(&NodeData) -> bool,
) -> (bool, Option<NodeData>) {
    let deadline = Instant::now() + timeout;
    let mut last = None;
    loop {
        if let Ok(r) = node.get_node(GetNodeRequest { node_id: id.into() }).await {
            if let Some(d) = r.into_inner().node_data {
                let ok = pred(&d);
                last = Some(d);
                if ok {
                    return (true, last);
                }
            }
        }
        if Instant::now() > deadline {
            return (false, last);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn version(node: &mut NodeServiceClient<Channel>, id: &str) -> Result<i64> {
    let resp = node
        .get_node(GetNodeRequest { node_id: id.into() })
        .await
        .with_context(|| format!("GetNode({id})"))?
        .into_inner();
    resp.node_data
        .map(|d| d.version)
        .with_context(|| format!("node {id} has no data"))
}

async fn children_contents(node: &mut NodeServiceClient<Channel>, parent: &str) -> Vec<String> {
    match node
        .get_children(GetChildrenRequest {
            node_id: parent.into(),
        })
        .await
    {
        Ok(r) => r
            .into_inner()
            .nodes
            .iter()
            .map(|n| n.content.clone())
            .collect(),
        Err(_) => vec![],
    }
}

/// Project a child-content list down to a known set, preserving order — so the
/// assertion ignores any unrelated nodes that share the date page.
fn only(contents: &[String], wanted: &[&str]) -> Vec<String> {
    contents
        .iter()
        .filter(|c| wanted.contains(&c.as_str()))
        .cloned()
        .collect()
}

/// Poll B's children of `parent` until `pred` holds or timeout. Returns the last
/// observed child-content list either way.
async fn wait_children(
    node: &mut NodeServiceClient<Channel>,
    parent: &str,
    timeout: Duration,
    pred: impl Fn(&[String]) -> bool,
) -> (bool, Vec<String>) {
    let deadline = Instant::now() + timeout;
    loop {
        let cur = children_contents(node, parent).await;
        if pred(&cur) {
            return (true, cur);
        }
        if Instant::now() > deadline {
            return (false, cur);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn print_matrix(checks: &[Check]) -> Result<()> {
    println!("\n──────────────── structural sync matrix ────────────────");
    let mut hard_fail = false;
    let strict = std::env::var("STRICT").is_ok();
    for c in checks {
        let (mark, note) = match (c.pass, c.blocked_by) {
            (true, _) => ("✅ PASS", String::new()),
            (false, Some(t)) => {
                if strict {
                    hard_fail = true;
                }
                ("❌ FAIL", format!("  (known gap → {t})"))
            }
            (false, None) => {
                hard_fail = true;
                ("❌ FAIL", "  (BASELINE REGRESSION)".to_string())
            }
        };
        println!("{mark}  {}{note}", c.name);
        println!("        {}", c.detail);
    }
    println!("─────────────────────────────────────────────────────────");
    let passed = checks.iter().filter(|c| c.pass).count();
    let gaps = checks
        .iter()
        .filter(|c| !c.pass && c.blocked_by.is_some())
        .count();
    println!(
        "{passed}/{} passed; {gaps} known gap(s) pending S2–S4.{}",
        checks.len(),
        if strict { "  [STRICT]" } else { "" }
    );
    if hard_fail {
        anyhow::bail!("structural sync check failed");
    }
    Ok(())
}

/// Subscribe to `WatchSyncStatus`, return when CONNECTED (or 30s timeout).
async fn wait_connected(client: &mut CloudSyncServiceClient<Channel>, label: &str) -> Result<()> {
    let mut stream = client
        .watch_sync_status(WatchSyncStatusRequest {})
        .await
        .with_context(|| format!("WatchSyncStatus({label})"))?
        .into_inner();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or(Duration::ZERO);
        if remaining.is_zero() {
            anyhow::bail!("{label}: never reached CONNECTED");
        }
        let evt = tokio::time::timeout(remaining, stream.next())
            .await
            .with_context(|| format!("{label}: WatchSyncStatus timeout"))?
            .with_context(|| format!("{label}: stream ended"))?
            .with_context(|| format!("{label}: stream error"))?;
        let state = PbState::try_from(evt.state).unwrap_or(PbState::Unspecified);
        if state == PbState::Connected {
            return Ok(());
        }
        if state == PbState::Error {
            anyhow::bail!("{label}: error state — {}", evt.detail);
        }
    }
}
