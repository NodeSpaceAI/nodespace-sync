//! Push-side cloud writer for the `embedding` table.
//!
//! Mirrors [`crate::push::cloud_writer::CloudWriter`] for nodes, but
//! against the cloud `embedding` schema (id, node_id, vector, model,
//! access_tags, created_at — see `assets/cloud-schema.surql`).
//!
//! ## Why a separate writer
//!
//! Embeddings sync **independently from nodes** (#18):
//! - Text changes propagate immediately via `cloud_writer::upsert_node`.
//! - Embeddings only push when the local NLP engine fires
//!   `EmbeddingCompleted`, so a stale embedding (text changed, vector
//!   not yet recomputed) stays local until the recompute lands.
//!
//! Splitting writers keeps that "skip if stale" decision out of the
//! node path. The orchestrator owns the staleness check; this writer
//! just executes the cloud UPSERT.
//!
//! ## Idempotency + OCC
//!
//! Embeddings don't carry their own `version` column in the cloud
//! schema — the row is identified by `id = embedding:<id>` and gets
//! UPSERT'd on every push. If two daemons compute embeddings for the
//! same `node_id` in parallel, the latest write wins (deterministic by
//! `created_at` if the orchestrator tie-breaks). No OCC guard here.

use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use std::sync::Arc;
use surrealdb::engine::any::Any;
use surrealdb::types::SurrealValue;
use surrealdb::Surreal;
use tracing::{debug, warn};

use crate::echo::EchoGuard;
use crate::push::WriteOutcome;

/// Embedding payload ready for cloud push. The orchestrator builds
/// one of these from `EmbeddingCompleted` domain-event metadata + the
/// node's `access_tags` (same tags as the root node — RLS rejects
/// otherwise).
/// Derives `Debug + Clone` only — mirrors `StampedNode`. The writer
/// binds field-by-field rather than serializing the whole struct, so
/// neither `Serialize` nor `SurrealValue` is needed at this layer.
#[derive(Debug, Clone)]
pub struct StampedEmbedding {
    /// Stable embedding row id. Convention: `<node_id>:<model>` so a
    /// single node can have one row per model.
    pub id: String,
    /// Root node id — typed in cloud as `record<node>`.
    pub node_id: String,
    /// Dense vector (length matches the index's `DIMENSION` — 768 today).
    pub vector: Vec<f32>,
    /// Model identifier (e.g., `bge-small-1.5`). Surfaces in the row's
    /// `model` column.
    pub model: String,
    /// ACL tags inherited from the root node. Sync rejects pushing an
    /// embedding whose tags don't overlap the node's tags via RLS.
    pub access_tags: Vec<String>,
}

#[derive(Debug, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct UpsertResult {
    /// Read back to confirm the UPSERT actually landed (RLS rejection
    /// returns OK + empty result per #31).
    #[allow(dead_code)]
    id: surrealdb_types::RecordId,
}

/// Cloud-side writer for embeddings.
pub struct EmbeddingWriter {
    db: Surreal<Any>,
    echo: Arc<EchoGuard>,
}

impl EmbeddingWriter {
    pub fn new(db: Surreal<Any>, echo: Arc<EchoGuard>) -> Self {
        Self { db, echo }
    }

    pub fn db(&self) -> &Surreal<Any> {
        &self.db
    }

    /// UPSERT an embedding row. Records the L2 echo before the write
    /// so the orchestrator's pull-side echo gate skips the LIVE SELECT
    /// echo this push produces.
    ///
    /// Returns `WriteOutcome::Applied` with `cloud_version = 1`
    /// (embeddings don't version) if the upsert touched a row, or
    /// `WriteOutcome::NotApplied` if cloud accepted the call but
    /// returned no row (RLS rejection — same pattern as `cloud_writer`).
    pub async fn upsert_embedding(&self, e: &StampedEmbedding) -> Result<WriteOutcome> {
        if e.access_tags.is_empty() {
            return Err(anyhow!(
                "refusing to push embedding {}: empty access_tags (would be RLS-rejected)",
                e.id
            ));
        }

        // L2 echo record — pull side checks this same key when the
        // resulting LIVE SELECT event fires back. We're recording a
        // CLOUD write (we just pushed to cloud, expect to see the
        // LIVE echo): same pattern `cloud_writer::upsert_node` uses
        // for nodes. Embeddings don't carry a `version` column so we
        // pin to 1; the echo key namespace is `embedding:<id>` to
        // avoid collision with the node-side `node:<id>` keyspace.
        self.echo
            .record_cloud_write(&format!("embedding:{}", e.id), 1);

        let q = "UPSERT type::record('embedding', $id) \
                 SET node_id = type::record('node', $node_id), \
                     vector = $vector, \
                     model = $model, \
                     access_tags = $access_tags \
                 RETURN AFTER;";
        let mut res = self
            .db
            .query(q)
            .bind(("id", e.id.clone()))
            .bind(("node_id", e.node_id.clone()))
            .bind(("vector", e.vector.clone()))
            .bind(("model", e.model.clone()))
            .bind(("access_tags", e.access_tags.clone()))
            .await
            .with_context(|| format!("upsert embedding {}", e.id))?;
        let rows: Vec<UpsertResult> = res
            .take(0)
            .with_context(|| format!("decode upsert embedding {}", e.id))?;

        if rows.is_empty() {
            warn!(
                id = %e.id,
                "embedding upsert: cloud returned OK with empty result — likely RLS rejection (see #31)"
            );
            return Ok(WriteOutcome::NotApplied);
        }
        debug!(id = %e.id, "embedding upsert applied");
        Ok(WriteOutcome::Applied { cloud_version: 1 })
    }
}

/// Pure-function staleness check the orchestrator runs before calling
/// [`EmbeddingWriter::upsert_embedding`]. The push side delegates the
/// staleness decision to the caller (orchestrator) because freshness
/// is judged against the node's current content/version, which lives
/// in the local NodeService — not in this crate.
///
/// `stale` is the boolean the NLP engine exposes on its
/// `EmbeddingMetadata` (true when the model output is older than the
/// node's current `modified_at`). Returns `true` to mean "skip the
/// push — defer until EmbeddingCompleted fires fresh."
pub fn should_skip_stale(stale: bool) -> bool {
    stale
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn in_memory_db() -> Surreal<Any> {
        let db = surrealdb::engine::any::connect("mem://")
            .await
            .expect("connect mem");
        db.use_ns("test").use_db("test").await.expect("ns/db");
        db
    }

    fn fake_stamped(id: &str, node_id: &str, tags: Vec<&str>) -> StampedEmbedding {
        StampedEmbedding {
            id: id.into(),
            node_id: node_id.into(),
            vector: vec![0.1, 0.2, 0.3],
            model: "bge-small-1.5".into(),
            access_tags: tags.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    #[tokio::test]
    async fn upsert_applies_and_overwrites_on_rerun() {
        let db = in_memory_db().await;
        // Seed the parent node so the `node_id` foreign key resolves.
        db.query("CREATE node:nodeA SET content = 'a';")
            .await
            .unwrap();
        let echo = Arc::new(EchoGuard::new());
        let writer = EmbeddingWriter::new(db.clone(), echo);

        let stamped = fake_stamped("nodeA:bge-small-1.5", "nodeA", vec!["user:alice"]);
        let r1 = writer
            .upsert_embedding(&stamped)
            .await
            .expect("first upsert");
        assert_eq!(r1, WriteOutcome::Applied { cloud_version: 1 });

        // Overwrite with a different vector — UPSERT semantics, no OCC.
        let mut updated = stamped.clone();
        updated.vector = vec![0.9, 0.8, 0.7];
        let r2 = writer
            .upsert_embedding(&updated)
            .await
            .expect("second upsert");
        assert_eq!(r2, WriteOutcome::Applied { cloud_version: 1 });

        // Confirm the row reflects the latest write.
        #[derive(Debug, Deserialize, SurrealValue)]
        #[surreal(crate = "surrealdb::types")]
        struct Row {
            vector: Vec<f32>,
        }
        let mut res = db.query("SELECT vector FROM embedding;").await.unwrap();
        let rows: Vec<Row> = res.take(0).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].vector, vec![0.9, 0.8, 0.7]);
    }

    #[tokio::test]
    async fn refuses_empty_access_tags() {
        let db = in_memory_db().await;
        let echo = Arc::new(EchoGuard::new());
        let writer = EmbeddingWriter::new(db, echo);

        let stamped = fake_stamped("nodeB:bge-small-1.5", "nodeB", vec![]);
        let err = writer
            .upsert_embedding(&stamped)
            .await
            .expect_err("must refuse RLS-suicide push");
        assert!(format!("{err}").contains("empty access_tags"));
    }

    #[tokio::test]
    async fn records_echo_before_write() {
        let db = in_memory_db().await;
        db.query("CREATE node:nodeC SET content = 'c';")
            .await
            .unwrap();
        let echo = Arc::new(EchoGuard::new());
        let writer = EmbeddingWriter::new(db, echo.clone());

        let stamped = fake_stamped("nodeC:bge", "nodeC", vec!["user:alice"]);
        writer.upsert_embedding(&stamped).await.unwrap();

        // L2 echo key is `embedding:<id>` with version=1. The pull
        // side calls `should_skip_live_select` with the same key.
        assert!(echo.should_skip_live_select("embedding:nodeC:bge", 1));
    }

    #[test]
    fn staleness_predicate_is_identity() {
        assert!(should_skip_stale(true));
        assert!(!should_skip_stale(false));
    }
}
