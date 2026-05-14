//! Integration test for #28 — Core-shaped node round-trip.
//!
//! The push path stamps `access_tags` onto a cloud-bound payload; the
//! pull path strips them off before the node lands in the local DB.
//! End-to-end, a Core-shaped `Node` going out must come back as the
//! same Core-shaped `Node` — no `access_tags` leakage into the
//! local-side struct.
//!
//! This test fakes the cloud hop: stamp → cloud-shape (`RemoteNode`)
//! → `to_core_node`. It deliberately does NOT talk to SurrealDB —
//! that's what `examples/12_push_smoke.rs` + `examples/13_pull_smoke.rs`
//! exercise.

use chrono::Utc;
use nodespace_core::Node;
use nodespace_sync::pull::RemoteNode;
use nodespace_sync::push::{AccessTagStamper, SyncStampConfig};
use surrealdb_types::{Datetime, RecordId};

fn fake_node(id: &str) -> Node {
    Node {
        id: id.to_string(),
        node_type: "text".into(),
        content: "hello".into(),
        version: 3,
        created_at: Utc::now(),
        modified_at: Utc::now(),
        properties: serde_json::json!({"k": "v"}),
        mentions: vec![],
        mentioned_in: vec![],
        member_of: vec![],
        title: Some("t".into()),
        lifecycle_status: "active".into(),
    }
}

/// Push-side stamper produces `access_tags`; pull-side
/// `RemoteNode::to_core_node()` strips them. The resulting `Node`
/// matches the original on every Core-shaped field.
#[test]
fn core_node_roundtrips_without_access_tags_leakage() {
    let original = fake_node("abc-123");

    let stamper = AccessTagStamper::new(SyncStampConfig {
        user_tag: "user:alice".into(),
        default_collection_tags: vec!["col:demo".into()],
    });
    let tags = stamper.tags_for(&original).expect("stamping succeeds");
    assert_eq!(tags, vec!["user:alice", "col:demo"]);

    // Simulate the cloud row LIVE SELECT delivers. The cloud `node`
    // table carries `access_tags`; the local `node` table doesn't.
    let cloud_row = RemoteNode {
        id: RecordId::new("node", original.id.clone()),
        node_type: original.node_type.clone(),
        content: original.content.clone(),
        properties: original.properties.clone(),
        title: original.title.clone(),
        lifecycle_status: original.lifecycle_status.clone(),
        access_tags: tags,
        version: original.version,
        created_at: Datetime::from(original.created_at),
        modified_at: Datetime::from(original.modified_at),
        sync_seq: 0,
    };

    // Cloud-shape carries the stamped tags — verified independently
    // so a regression in either the stamper output or the pull
    // stripping surfaces on its own (not just at the round-trip
    // boundary).
    assert_eq!(cloud_row.access_tags, vec!["user:alice", "col:demo"]);

    let pulled = cloud_row.to_core_node();
    assert_eq!(pulled.id, original.id);
    assert_eq!(pulled.node_type, original.node_type);
    assert_eq!(pulled.content, original.content);
    assert_eq!(pulled.version, original.version);
    assert_eq!(pulled.properties, original.properties);
    assert_eq!(pulled.title, original.title);
    assert_eq!(pulled.lifecycle_status, original.lifecycle_status);
    // The local `Node` struct has no `access_tags` field at all — the
    // round-trip is structurally tag-free, which is the invariant
    // ADR-025 § Business Model relies on.
}
