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

// `CloudNodePayload` was removed in favour of per-field `.bind(…)` in
// [`super::cloud_writer::CloudWriter`]. The struct approach didn't
// thread well through `serde_json::Value`: SurrealDB v3.0.5 expects a
// `datetime` for `created_at` / `modified_at`, not the ISO-8601
// strings serde would produce. Binding each field individually lets us
// use [`surrealdb_types::Datetime`] for the timestamps and primitive
// types for everything else — no JSON round-trip, no coercion errors.
//
// Field naming still matches `assets/cloud-schema.surql` (`node_type`,
// `content`, `properties`, `title`, `lifecycle_status`, `access_tags`,
// `version`, `created_at`, `modified_at`).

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
    fn stamped_node_carries_access_tags_distinct_from_node_state() {
        // The Node struct itself has no access_tags field; the
        // wrapper is what makes the cloud-bound payload possible.
        let n = fake_node("n1", 5);
        let stamped = StampedNode::new(n.clone(), vec!["col:demo".into(), "user:alice".into()]);
        assert_eq!(stamped.id(), n.id);
        assert_eq!(stamped.version(), n.version);
        assert_eq!(stamped.access_tags.len(), 2);
    }
}
