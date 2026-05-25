//! `RemoteEmbedding` — the cloud `embedding` row, deserialised over
//! LIVE SELECT. Pull-side counterpart of
//! [`crate::push::embedding_writer::StampedEmbedding`].
//!
//! Same conversion philosophy as [`crate::pull::remote_node`]: the
//! cloud schema carries an `access_tags` column we drop before
//! handing data to the local apply closure, because the local DB
//! doesn't model `access_tags` — sync is the only layer that sees
//! them.

use serde::Deserialize;
use surrealdb::types::SurrealValue;

#[derive(Debug, Clone, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
pub struct RemoteEmbedding {
    /// Full SurrealDB record id (e.g. `embedding:<key>`). Convention
    /// is `<node_id>:<model>` so callers can recover the parent node.
    pub id: surrealdb_types::RecordId,
    /// Foreign key into `node`. Typed as `record<node>` on the cloud
    /// side; surfaces as a `RecordId` here.
    pub node_id: surrealdb_types::RecordId,
    pub vector: Vec<f32>,
    pub model: String,
    /// Present on cloud rows. Sync uses these for RLS verification on
    /// the push side and drops them before handing to local apply.
    #[serde(default)]
    pub access_tags: Vec<String>,
    pub created_at: surrealdb_types::Datetime,
}

impl RemoteEmbedding {
    /// Bare key portion of the embedding id — everything after the
    /// `embedding:` table prefix. By convention `<node_id>:<model>`
    /// (e.g. `nodeA:bge-small-1.5`). Used by the orchestrator's apply
    /// closure to look up the parent node.
    ///
    /// The earlier `format!("{:?}", self.id)` returned the Debug
    /// representation (`RecordId { table: ..., key: ... }`), which is
    /// useless for keyed lookups. Extracting the raw key via
    /// pattern-match keeps this Display-free / ToSql-free.
    pub fn key(&self) -> String {
        record_key_to_string(&self.id.key)
    }

    /// Stable bare key portion of `node_id` — the bare node id the
    /// local embedding store needs to attach the vector to.
    pub fn node_key(&self) -> String {
        record_key_to_string(&self.node_id.key)
    }

    /// Echo-gate key. Matches the form
    /// [`crate::push::embedding_writer::EmbeddingWriter::upsert_embedding`]
    /// records before pushing (`embedding:<key>`), so the pull-side
    /// gate can recognise its own write coming back over LIVE SELECT.
    pub fn echo_key(&self) -> String {
        format!("embedding:{}", self.key())
    }
}

/// Extract a `RecordIdKey` as the bare-string form callers want for
/// keyed lookups. `RecordIdKey` is an enum (Number / String / Uuid /
/// Object / Array / Range); the embedding schema only ever stores
/// String keys (`<node_id>:<model>`), but the helper handles the
/// other variants for robustness — Number / Uuid fall back to their
/// canonical text form, and the structured variants (Object / Array /
/// Range) format via Debug since they don't surface in normal
/// embedding rows.
fn record_key_to_string(key: &surrealdb_types::RecordIdKey) -> String {
    use surrealdb_types::RecordIdKey;
    match key {
        RecordIdKey::String(s) => s.clone(),
        RecordIdKey::Number(n) => n.to_string(),
        RecordIdKey::Uuid(u) => u.to_string(),
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a `RemoteEmbedding` directly (LIVE SELECT decoding goes
    /// through the same `SurrealValue` derive in production; the
    /// constructor path here exercises the same `RecordId` shape).
    fn fixture(id_key: &str, node_id_key: &str) -> RemoteEmbedding {
        RemoteEmbedding {
            id: surrealdb_types::RecordId::new("embedding", id_key),
            node_id: surrealdb_types::RecordId::new("node", node_id_key),
            vector: vec![0.1, 0.2, 0.3],
            model: "bge-small-1.5".into(),
            access_tags: vec!["user:alice".into()],
            created_at: surrealdb_types::Datetime::default(),
        }
    }

    #[test]
    fn key_returns_bare_form_not_debug_format() {
        let e = fixture("nodeA:bge-small-1.5", "nodeA");
        assert_eq!(e.key(), "nodeA:bge-small-1.5");
        // Negative assertion: the broken Debug-format implementation
        // would have returned something starting with `RecordId`.
        assert!(!e.key().contains("RecordId"));
    }

    #[test]
    fn node_key_returns_bare_form() {
        let e = fixture("nodeA:bge-small-1.5", "nodeA");
        assert_eq!(e.node_key(), "nodeA");
    }

    #[test]
    fn echo_key_matches_push_side_format() {
        // The push side records `embedding:<id>` where `<id>` is the
        // bare key. This test pins the contract.
        let e = fixture("nodeA:bge-small-1.5", "nodeA");
        assert_eq!(e.echo_key(), "embedding:nodeA:bge-small-1.5");
    }

    #[test]
    fn handles_numeric_keys() {
        // Embeddings don't use numeric keys today, but the helper is
        // robust against the RecordIdKey enum variants.
        let e = RemoteEmbedding {
            id: surrealdb_types::RecordId::new("embedding", 42_i64),
            node_id: surrealdb_types::RecordId::new("node", "nodeB"),
            vector: vec![],
            model: "test".into(),
            access_tags: vec!["user:alice".into()],
            created_at: surrealdb_types::Datetime::default(),
        };
        assert_eq!(e.key(), "42");
    }
}
