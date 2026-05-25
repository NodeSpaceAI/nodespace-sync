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
    /// Stable key portion of the embedding id (everything after the
    /// `embedding:` table prefix). Used by the echo gate and by the
    /// orchestrator's apply closure.
    pub fn key(&self) -> String {
        format!("{:?}", self.id)
    }

    /// Stable key portion of `node_id` — the bare node id the local
    /// embedding store needs to attach the vector to.
    pub fn node_key(&self) -> String {
        format!("{:?}", self.node_id)
    }
}
