//! What the Sync service's own `NodeService` does to the local rules, against a
//! real core (`SqliteStore`, `NodeService`, a running `PlaybookEngine`).
//!
//! A write pulled from the cloud was validated and committed where it was
//! written, so applying it locally must fire no playbook and run no invariant
//! rule (ADR-073, ADR-060 section 7). Core honours that through a typed,
//! in-process write context, not through the client id; the Sync handle sets
//! both. An ordinary local write must still go through every rule.

use std::sync::Arc;
use std::time::Duration;

use nodespace_core::db::SqliteStore;
use nodespace_core::models::Node;
use nodespace_core::services::NodeService;
use nodespace_core::PlaybookEngine;
use nodespace_sync::echo::{
    replicated_apply_service, REPLICATED_APPLY_WRITE_CONTEXT, SYNC_SERVICE_CLIENT_ID,
};
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::watch;

async fn service() -> (Arc<NodeService>, TempDir) {
    let dir = TempDir::new().unwrap();
    let mut store = Arc::new(SqliteStore::new(dir.path().join("t.db")).await.unwrap());
    (Arc::new(NodeService::new(&mut store).await.unwrap()), dir)
}

async fn schema(ns: &NodeService, node_type: &str) {
    // Core refuses a schema's fields through the generic node create, so the schema
    // goes through its own entry point, as the daemon does.
    let ns = Arc::new(ns.clone());
    nodespace_core::schema::handle_create_schema(
        &ns,
        json!({
            "name": node_type,
            "description": "test schema",
            "fields": [
                { "name": "status", "type": "text" },
                { "name": "approved", "type": "boolean" }
            ]
        }),
    )
    .await
    .unwrap();
}

fn field(node: &Node, node_type: &str, name: &str) -> Option<serde_json::Value> {
    node.properties
        .get(node_type)
        .and_then(|p| p.get(name))
        .cloned()
}

/// The handles a pulled write may be applied through: the Sync handle, and one
/// carrying the same typed context under an unrelated label. The second shows the
/// context alone is what skips the rules, so the tests keep their meaning once
/// core drops the superseded client-id switch.
fn applying_handles(ns: &NodeService) -> Vec<NodeService> {
    vec![
        replicated_apply_service(ns),
        ns.with_client("typed-context-only")
            .with_write_context(REPLICATED_APPLY_WRITE_CONTEXT),
    ]
}

fn new_node(node_type: &str, status: &str) -> Node {
    Node::new(
        node_type.to_string(),
        format!("a {node_type}"),
        json!({ "status": status }),
    )
}

/// Activates `rules` as one play directly against the lifecycle manager, which
/// the write path consults for invariant rules without any engine loop.
fn activate(engine: &PlaybookEngine, rules: serde_json::Value) {
    let play = Node::new(
        "play".to_string(),
        "test-play".to_string(),
        json!({ "play": { "rules": rules } }),
    );
    let lifecycle = engine.lifecycle();
    let mut manager = lifecycle.write().unwrap();
    manager.activate_play(&play).expect("the play activates");
}

/// An invariant rule whose action cannot succeed: a `member_of` edge to a node
/// that is not a collection. Creation fails closed when it runs.
fn failing_invariant(node_type: &str) -> serde_json::Value {
    json!([{
        "name": "self-member-of-non-collection",
        "class": "invariant",
        "description": "Test rule",
        "trigger": { "type": "graph_event", "on": "node_created", "select": { "target_type": node_type } },
        "conditions": [],
        "actions": [{
            "description": "Test action",
            "action_type": "add_relationship",
            "params": {
                "source_id": "{trigger.node.id}",
                "relationship_type": "member_of",
                "target_id": "{trigger.node.id}",
                "edge_data": { "order": 1.0 }
            }
        }]
    }])
}

/// An invariant rule that stamps `approved: true` in the creating transaction.
fn stamping_invariant(node_type: &str) -> serde_json::Value {
    json!([{
        "name": "stamp-approved",
        "class": "invariant",
        "description": "Test rule",
        "trigger": { "type": "graph_event", "on": "node_created", "select": { "target_type": node_type } },
        "conditions": [{ "expr": "node.status == 'pending'", "description": "Test condition" }],
        "actions": [{
            "description": "Test action",
            "action_type": "update_node",
            "params": {
                "node_id": "{trigger.node.id}",
                "properties": { "approved": true }
            }
        }]
    }])
}

/// A reactive rule that closes a node when it is created `open`.
fn closing_play(node_type: &str) -> serde_json::Value {
    json!([{
        "name": "auto-close",
        "description": "Test rule",
        "trigger": { "type": "graph_event", "on": "node_created", "select": { "target_type": node_type } },
        "conditions": [{ "expr": "node.status == 'open'", "description": "Test condition" }],
        "actions": [{
            "description": "Test action",
            "action_type": "update_node",
            "params": {
                "node_id": "{trigger.node.id}",
                "properties": { "status": "done" }
            }
        }]
    }])
}

async fn status_of(ns: &NodeService, id: &str, node_type: &str) -> Option<String> {
    ns.get_node(id)
        .await
        .unwrap()
        .and_then(|n| field(&n, node_type, "status"))
        .and_then(|v| v.as_str().map(str::to_string))
}

/// The handle carries the echo label and the typed context together; the
/// context is what core honours, the label is what the push side filters on.
#[tokio::test]
async fn the_replicated_apply_service_carries_the_label_and_the_context() {
    let (ns, _dir) = service().await;
    let apply = replicated_apply_service(&ns);
    assert_eq!(apply.write_context(), REPLICATED_APPLY_WRITE_CONTEXT);
    assert!(apply.write_context().skip_playbook_triggers);
    assert!(apply.write_context().skip_invariant_rules);
    // A pulled node keeps the authors it arrived with: no author link is written for it.
    assert!(apply.write_context().skip_author_links);
    // The base handle is untouched.
    assert!(!ns.write_context().skip_playbook_triggers);
    assert!(!ns.write_context().skip_invariant_rules);
    assert!(!ns.write_context().skip_author_links);

    // Echo prevention: every event of an applied write is tagged with the Sync
    // client id, the origin the push consumer skips.
    let mut events = apply.subscribe_to_events();
    schema(&apply, "ra-echo").await;
    apply
        .create_node(new_node("ra-echo", "open"))
        .await
        .unwrap();
    let mut seen = 0;
    while let Ok(Ok(envelope)) =
        tokio::time::timeout(Duration::from_millis(200), events.recv()).await
    {
        assert_eq!(
            envelope.metadata.source_client_id.as_deref(),
            Some(SYNC_SERVICE_CLIENT_ID)
        );
        seen += 1;
    }
    assert!(seen > 0, "the applied write emitted events");
}

/// A pulled node whose local creation would fail an invariant is applied
/// (nothing runs in the transaction); the same creation done locally is refused.
#[tokio::test]
async fn a_pulled_node_is_not_rejected_by_a_local_invariant() {
    let (ns, _dir) = service().await;
    schema(&ns, "ra-gated").await;
    let engine = PlaybookEngine::new(Arc::clone(&ns));
    ns.set_playbook_lifecycle(engine.lifecycle().clone());
    activate(&engine, failing_invariant("ra-gated"));

    // Control: a local write meets the invariant and fails closed.
    let local = new_node("ra-gated", "pending");
    let local_id = local.id.clone();
    assert!(
        ns.create_node(local).await.is_err(),
        "the invariant must refuse a local creation"
    );
    assert!(ns.get_node(&local_id).await.unwrap().is_none());

    // A pulled write is applied despite it.
    for apply in applying_handles(&ns) {
        let pulled = new_node("ra-gated", "pending");
        let pulled_id = pulled.id.clone();
        apply
            .create_node(pulled)
            .await
            .expect("a pulled node is not rejected by a local invariant");
        assert!(ns.get_node(&pulled_id).await.unwrap().is_some());
    }
}

/// A local write runs the invariant in its transaction (the stamp is there when
/// `create_node` returns); a pulled one does not.
#[tokio::test]
async fn a_pulled_node_does_not_run_a_local_invariant_in_its_transaction() {
    let (ns, _dir) = service().await;
    schema(&ns, "ra-stamp").await;
    let engine = PlaybookEngine::new(Arc::clone(&ns));
    ns.set_playbook_lifecycle(engine.lifecycle().clone());
    activate(&engine, stamping_invariant("ra-stamp"));

    let local = new_node("ra-stamp", "pending");
    let local_id = local.id.clone();
    ns.create_node(local).await.unwrap();
    let stamped = ns.get_node(&local_id).await.unwrap().unwrap();
    assert_eq!(field(&stamped, "ra-stamp", "approved"), Some(json!(true)));

    let pulled = new_node("ra-stamp", "pending");
    let pulled_id = pulled.id.clone();
    replicated_apply_service(&ns)
        .create_node(pulled)
        .await
        .unwrap();
    let applied = ns.get_node(&pulled_id).await.unwrap().unwrap();
    assert_eq!(
        field(&applied, "ra-stamp", "approved"),
        None,
        "the invariant must not have run in the pulled write's transaction"
    );
}

/// A running engine fires a reactive play for a local creation and for no
/// pulled one.
#[tokio::test]
async fn a_pulled_node_fires_no_playbook() {
    let (ns, _dir) = service().await;
    schema(&ns, "ra-play").await;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let engine = Arc::new(PlaybookEngine::new(Arc::clone(&ns)));
    ns.set_playbook_lifecycle(engine.lifecycle().clone());
    let task = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.start(shutdown_rx).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    ns.create_node(Node::new(
        "play".to_string(),
        "close-play".to_string(),
        json!({ "rules": closing_play("ra-play") }),
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut pulled_ids = Vec::new();
    for apply in applying_handles(&ns) {
        let pulled = new_node("ra-play", "open");
        pulled_ids.push(pulled.id.clone());
        apply.create_node(pulled).await.unwrap();
    }
    let control = new_node("ra-play", "open");
    let control_id = control.id.clone();
    ns.create_node(control).await.unwrap();

    // The local control proves the play is live and would have fired.
    let mut fired = false;
    for _ in 0..80 {
        if status_of(&ns, &control_id, "ra-play").await.as_deref() == Some("done") {
            fired = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(fired, "the play must fire for a local write");
    tokio::time::sleep(Duration::from_millis(200)).await;
    for pulled_id in pulled_ids {
        assert_eq!(
            status_of(&ns, &pulled_id, "ra-play").await.as_deref(),
            Some("open"),
            "the play must not fire for a pulled write"
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}
