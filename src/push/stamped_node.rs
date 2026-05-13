//! `Node` + `access_tags` — the contract the push path consumes.
//!
//! `nodespace-core::Node` (the local-side shape) carries no
//! `access_tags`. The Stamped-ACL design (ADR-025) puts the tags on
//! every cloud-bound payload — they're derived from the authed user's
//! `held_tags` and the node's collection membership at push time.
//!
//! Issue #28 owns the stamping logic; this module owns the type the
//! stamping pass produces and the push path consumes. Keeping the
//! type here (rather than in #28's module) means [`CloudWriter`] can
//! be unit-tested without pulling in any stamping logic.
//!
//! [`CloudWriter`]: super::cloud_writer::CloudWriter

use nodespace_core::Node;
use serde::Serialize;

/// A `nodespace-core::Node` ready to be pushed to SurrealDB Cloud.
///
/// `access_tags` must be non-empty — the cloud-side RLS clause on
/// `node` rejects writes whose `access_tags` array is empty (ADR-025
/// § Client requirement). Empty-tag rejection is enforced at the
/// stamping boundary (#28), not in this module — the push path
/// trusts the stamping pass to have produced a valid payload.
#[derive(Debug, Clone)]
pub struct StampedNode {
    pub node: Node,
    pub access_tags: Vec<String>,
}

impl StampedNode {
    pub fn new(node: Node, access_tags: Vec<String>) -> Self {
        Self { node, access_tags }
    }

    /// The cloud `node:<id>` Thing the writer targets.
    pub fn id(&self) -> &str {
        &self.node.id
    }

    /// Local OCC version. The cloud `version` field must match this on
    /// UPDATE; the writer composes the `WHERE version = …` clause.
    pub fn version(&self) -> i64 {
        self.node.version
    }
}

/// Serializable view of a [`StampedNode`] in the shape the cloud
/// `node` table expects. Generated at write time; the writer never
/// sends a raw `Node` because the cloud table has additional fields
/// (`access_tags`) and skips a few core-only computed fields
/// (`mentioned_in`, `member_of`).
///
/// Field names match `assets/cloud-schema.surql` exactly.
#[derive(Debug, Serialize)]
pub(crate) struct CloudNodePayload<'a> {
    pub node_type: &'a str,
    pub content: &'a str,
    pub properties: &'a serde_json::Value,
    pub title: Option<&'a str>,
    pub lifecycle_status: &'a str,
    pub access_tags: &'a [String],
    pub version: i64,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub modified_at: chrono::DateTime<chrono::Utc>,
}

impl<'a> CloudNodePayload<'a> {
    pub(crate) fn from_stamped(stamped: &'a StampedNode) -> Self {
        Self {
            node_type: &stamped.node.node_type,
            content: &stamped.node.content,
            properties: &stamped.node.properties,
            title: stamped.node.title.as_deref(),
            lifecycle_status: &stamped.node.lifecycle_status,
            access_tags: &stamped.access_tags,
            version: stamped.node.version,
            created_at: stamped.node.created_at,
            modified_at: stamped.node.modified_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn fake_node(id: &str, version: i64) -> Node {
        Node {
            id: id.to_string(),
            node_type: "text".into(),
            content: "hello".into(),
            version,
            created_at: Utc::now(),
            modified_at: Utc::now(),
            properties: serde_json::json!({}),
            mentions: vec![],
            mentioned_in: vec![],
            member_of: vec![],
            title: None,
            lifecycle_status: "active".into(),
        }
    }

    #[test]
    fn stamped_node_exposes_id_and_version() {
        let s = StampedNode::new(fake_node("n1", 7), vec!["col:demo".into()]);
        assert_eq!(s.id(), "n1");
        assert_eq!(s.version(), 7);
    }

    #[test]
    fn cloud_payload_serializes_to_canonical_field_names() {
        let s = StampedNode::new(fake_node("n1", 3), vec!["col:demo".into()]);
        let payload = CloudNodePayload::from_stamped(&s);
        let json = serde_json::to_value(&payload).unwrap();
        // Every field the cloud `node` table expects must be present
        // under the canonical name.
        for key in [
            "node_type",
            "content",
            "properties",
            "title",
            "lifecycle_status",
            "access_tags",
            "version",
            "created_at",
            "modified_at",
        ] {
            assert!(json.get(key).is_some(), "missing field {key}");
        }
        assert_eq!(json["access_tags"], serde_json::json!(["col:demo"]));
        assert_eq!(json["version"], 3);
    }
}
