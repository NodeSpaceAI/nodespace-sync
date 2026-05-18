//! `RemoteNode` — the cloud `node` row, deserialised over LIVE SELECT.
//!
//! The cloud table carries `access_tags` (Stamped-ACL); the local
//! table does not. [`RemoteNode::to_core_node`] is the conversion the
//! pull path applies before handing data to the orchestrator's apply
//! closure — it produces a [`nodespace_core::Node`] with the same
//! fields the local DB stores.

use nodespace_core::Node;
use serde::Deserialize;
use surrealdb::types::SurrealValue;

/// A row from cloud `node`, exactly as LIVE SELECT delivers it.
///
/// `id` is delivered as a SurrealDB `RecordId` (e.g.
/// `node:<key>`); we only keep the key part because the local DB
/// schema uses bare UUIDs in `Node.id`.
#[derive(Debug, Clone, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
pub struct RemoteNode {
    /// Full SurrealDB record id (e.g. `node:<key>`). Use
    /// [`RemoteNode::key`] to get the key portion.
    pub id: surrealdb_types::RecordId,
    pub node_type: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub properties: serde_json::Value,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default = "default_lifecycle")]
    pub lifecycle_status: String,
    /// Present on cloud rows. Dropped during `to_core_node` so the
    /// local DB stays Core-shaped.
    #[serde(default)]
    pub access_tags: Vec<String>,
    pub version: i64,
    pub created_at: surrealdb_types::Datetime,
    pub modified_at: surrealdb_types::Datetime,
    /// Server-assigned monotonic cursor (see #4 sync state). Used by
    /// the reconnect/reconciliation sweep — pull path forwards it to
    /// the orchestrator but does not interpret it directly.
    #[serde(default)]
    pub sync_seq: i64,
}

fn default_lifecycle() -> String {
    "active".to_string()
}

impl RemoteNode {
    /// The key portion of the SurrealDB Thing (e.g. for `node:abc123`,
    /// returns `"abc123"`). The local `Node.id` uses this form.
    pub fn key(&self) -> String {
        match &self.id.key {
            surrealdb_types::RecordIdKey::String(s) => s.clone(),
            other => format!("{other:?}"),
        }
    }

    /// Convert into a Core-shaped [`Node`] by dropping `access_tags`
    /// and the cloud-only `sync_seq` field. `created_at` /
    /// `modified_at` come back as chrono [`DateTime`]s via the
    /// `surrealdb_types::Datetime` newtype.
    pub fn to_core_node(&self) -> Node {
        Node {
            id: self.key(),
            node_type: self.node_type.clone(),
            content: self.content.clone(),
            version: self.version,
            created_at: self.created_at.into_inner(),
            modified_at: self.modified_at.into_inner(),
            properties: self.properties.clone(),
            // mentions / mentioned_in are computed at fetch time by
            // NodeService from the relationship table (core Issue #821
            // moved both off the on-disk `node` row). The pull-path
            // applies the bare node here; relationship rows arrive
            // via separate cloud `relationship` LIVE events and the
            // orchestrator's apply closure feeds them through
            // NodeService::create_relationship.
            mentions: vec![],
            mentioned_in: vec![],
            title: self.title.clone(),
            lifecycle_status: self.lifecycle_status.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use surrealdb_types::{Datetime, RecordId};

    fn fake_remote(key: &str, version: i64, tags: Vec<&str>) -> RemoteNode {
        RemoteNode {
            id: RecordId::new("node", key),
            node_type: "text".into(),
            content: "hello".into(),
            properties: serde_json::json!({}),
            title: None,
            lifecycle_status: "active".into(),
            access_tags: tags.into_iter().map(String::from).collect(),
            version,
            created_at: Datetime::from(Utc::now()),
            modified_at: Datetime::from(Utc::now()),
            sync_seq: 0,
        }
    }

    /// `key()` strips the `node:` prefix from the SurrealDB Thing so
    /// callers can use it as the bare UUID the local DB stores.
    #[test]
    fn key_extracts_record_id_portion() {
        let r = fake_remote("abc-123", 1, vec!["col:demo"]);
        assert_eq!(r.key(), "abc-123");
    }

    /// `to_core_node()` must drop `access_tags` so the local DB stays
    /// Core-shaped. The local `Node` struct has no `access_tags` field
    /// at all, so this is structurally enforced; we additionally check
    /// the conversion preserves the fields that do exist on both sides.
    #[test]
    fn to_core_node_drops_cloud_only_fields_and_preserves_the_rest() {
        let r = fake_remote("abc-123", 5, vec!["col:demo", "user:alice"]);
        let n = r.to_core_node();
        assert_eq!(n.id, "abc-123");
        assert_eq!(n.version, 5);
        assert_eq!(n.node_type, "text");
        assert_eq!(n.content, "hello");
        assert_eq!(n.lifecycle_status, "active");
    }
}
