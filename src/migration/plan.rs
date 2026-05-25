//! Migration orchestrator — runs scan → stamp → verify, emitting
//! [`MigrationEvent`]s over an mpsc channel for the gRPC layer to
//! forward.
//!
//! The plan owns no gRPC types; the nodespaced-pro handler maps from
//! [`MigrationPhase`] to the `MigrationProgressEvent::Phase` enum at
//! the boundary.

use anyhow::{Context, Result};
use surrealdb::engine::any::Any;
use surrealdb::Surreal;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::migration::stamp::{stamp_embeddings, stamp_nodes, StampReport};
use crate::migration::verify::{verify_stamping, VerifyReport};

/// Phases surfaced to the caller. Maps 1:1 onto the
/// `nodespace.pro.v1.MigrationProgressEvent.Phase` proto enum at the
/// gRPC boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPhase {
    /// Counting rows; nothing written yet.
    Scanning,
    /// Stamping in progress.
    Stamping,
    /// Stamping done; verify in progress.
    Verifying,
    /// Migration finished; cloud upload picks up via the post-migration
    /// reconciliation sweep from #14 (outside this module's scope).
    Done,
    /// Verification failed; caller must restore from snapshot.
    Error,
}

#[derive(Debug, Clone)]
pub struct MigrationEvent {
    pub phase: MigrationPhase,
    pub processed: i64,
    pub total: i64,
    pub detail: String,
}

impl MigrationEvent {
    fn scanning(node_count: i64, embedding_count: i64) -> Self {
        Self {
            phase: MigrationPhase::Scanning,
            processed: 0,
            total: node_count + embedding_count,
            detail: format!("scanned {node_count} nodes and {embedding_count} embeddings"),
        }
    }
    fn stamping_progress(report: &StampReport, table: &str) -> Self {
        Self {
            phase: MigrationPhase::Stamping,
            processed: report.touched as i64,
            total: report.total as i64,
            detail: format!(
                "{table}: {} touched, {} already tagged",
                report.touched,
                report.already_tagged()
            ),
        }
    }
    fn verifying(verify: &VerifyReport) -> Self {
        let total = (verify.nodes_total + verify.embeddings_total) as i64;
        let clean = verify.is_clean();
        Self {
            phase: if clean {
                MigrationPhase::Verifying
            } else {
                MigrationPhase::Error
            },
            processed: total,
            total,
            detail: if clean {
                format!(
                    "verified {} nodes + {} embeddings",
                    verify.nodes_total, verify.embeddings_total
                )
            } else {
                format!(
                    "{} nodes + {} embeddings missing tag (sample: {:?})",
                    verify.nodes_missing_tag, verify.embeddings_missing_tag, verify.offender_sample
                )
            },
        }
    }
    fn done(verify: &VerifyReport) -> Self {
        let total = (verify.nodes_total + verify.embeddings_total) as i64;
        Self {
            phase: MigrationPhase::Done,
            processed: total,
            total,
            detail: "migration complete — push side will reconcile via sweep".into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MigrationConfig {
    /// `user:<uuid>` tag that gets appended to every node + embedding.
    pub user_tag: String,
}

/// Orchestrator. Holds no DB handle itself — the `run` method takes
/// the local handle so the same plan can be reused across migrations
/// in tests (each test brings its own `Surreal<Any>`).
pub struct MigrationPlan {
    pub config: MigrationConfig,
    pub progress: mpsc::Sender<MigrationEvent>,
}

impl MigrationPlan {
    pub fn new(config: MigrationConfig, progress: mpsc::Sender<MigrationEvent>) -> Self {
        Self { config, progress }
    }

    pub async fn run(self, db: &Surreal<Any>) -> Result<VerifyReport> {
        info!(user_tag = %self.config.user_tag, "migration: starting");

        // --- Scan ---
        // The stamp helpers internally count via `SELECT count()`
        // before running their UPDATE — so the first stamp call below
        // doubles as the scan pass. We emit a single Scanning event
        // with the real totals once both helpers have returned, so
        // the phase sequence stays strictly monotonic
        // (Scanning → Stamping → Verifying → Done) and consumers can
        // switch on phase transitions without seeing the same phase
        // twice. No placeholder Scanning event before stamping —
        // callers observe Stamping(node) as the first transition out
        // of the implicit pre-start state, which is fine because the
        // mpsc receiver buffers anything emitted before they poll.

        // --- Stamp nodes ---
        let node_report = stamp_nodes(db, &self.config.user_tag)
            .await
            .context("migration: stamp_nodes")?;

        // --- Stamp embeddings ---
        let embed_report = stamp_embeddings(db, &self.config.user_tag)
            .await
            .context("migration: stamp_embeddings")?;

        // Single, authoritative Scanning event (totals known) emitted
        // before the per-table stamping events so the phase sequence
        // is Scanning → Stamping(node) → Stamping(embedding) → Verifying
        // → Done.
        let _ = self
            .progress
            .send(MigrationEvent::scanning(
                node_report.total as i64,
                embed_report.total as i64,
            ))
            .await;
        let _ = self
            .progress
            .send(MigrationEvent::stamping_progress(&node_report, "node"))
            .await;
        let _ = self
            .progress
            .send(MigrationEvent::stamping_progress(
                &embed_report,
                "embedding",
            ))
            .await;

        // --- Verify ---
        let verify = verify_stamping(db, &self.config.user_tag)
            .await
            .context("migration: verify")?;
        let _ = self.progress.send(MigrationEvent::verifying(&verify)).await;

        if !verify.is_clean() {
            warn!(
                nodes_missing = verify.nodes_missing_tag,
                embeddings_missing = verify.embeddings_missing_tag,
                "migration: verification failed — caller must restore snapshot"
            );
            return Ok(verify);
        }

        let _ = self.progress.send(MigrationEvent::done(&verify)).await;
        info!(
            nodes = verify.nodes_total,
            embeddings = verify.embeddings_total,
            "migration: done"
        );
        Ok(verify)
    }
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

    #[tokio::test]
    async fn run_emits_phase_sequence_and_ends_done() {
        let db = in_memory_db().await;
        db.query("CREATE node:a SET content = 'a';").await.unwrap();
        db.query("CREATE embedding:e1 SET vector = [0.1];")
            .await
            .unwrap();

        let (tx, mut rx) = mpsc::channel(32);
        let plan = MigrationPlan::new(
            MigrationConfig {
                user_tag: "user:alice".into(),
            },
            tx,
        );
        let verify = plan.run(&db).await.expect("migration");
        assert!(verify.is_clean());

        let mut phases = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            phases.push(ev.phase);
        }
        // Strict, monotonic phase sequence — no duplicates. A consumer
        // switching on phase transitions must never see Scanning twice
        // (review feedback on the initial commit).
        assert_eq!(
            phases,
            vec![
                MigrationPhase::Scanning,
                MigrationPhase::Stamping, // node
                MigrationPhase::Stamping, // embedding
                MigrationPhase::Verifying,
                MigrationPhase::Done,
            ],
            "expected monotonic phase sequence with no duplicates"
        );
    }

    #[tokio::test]
    async fn idempotent_rerun_emits_zero_touched() {
        let db = in_memory_db().await;
        db.query("CREATE node:a SET content = 'a';").await.unwrap();
        // Pre-stamp so the migration's first pass touches nothing new.
        db.query("UPDATE node:a SET access_tags = ['user:alice'];")
            .await
            .unwrap();

        let (tx, mut rx) = mpsc::channel(32);
        let plan = MigrationPlan::new(
            MigrationConfig {
                user_tag: "user:alice".into(),
            },
            tx,
        );
        let verify = plan.run(&db).await.expect("migration re-run");
        assert!(verify.is_clean());

        // Look for the node-stamping event and assert touched == 0.
        let mut node_stamp_touched = None;
        while let Ok(ev) = rx.try_recv() {
            if ev.phase == MigrationPhase::Stamping && ev.detail.starts_with("node:") {
                node_stamp_touched = Some(ev.processed);
            }
        }
        assert_eq!(node_stamp_touched, Some(0));
    }

    #[tokio::test]
    async fn detects_verification_failure() {
        // Engineer a verification failure by skipping the stamp step
        // — we can't easily inject a stamp failure given the helpers
        // are atomic; instead we run with a tag the stamp pass uses
        // but then mutate a row out-of-band before verify by using a
        // *different* tag for the plan and pre-tagging some rows with
        // a wrong tag.
        let db = in_memory_db().await;
        db.query("CREATE node:correctly_stamped SET content = 'x', access_tags = ['user:bob'];")
            .await
            .unwrap();

        // Plan stamps with "user:alice"; the pre-existing row has
        // "user:bob" plus will get "user:alice" appended → fine.
        // But we delete the row mid-flight to simulate a partial
        // failure: actually simpler — just verify against a tag that
        // was never stamped.
        let report = verify_stamping(&db, "user:never_stamped")
            .await
            .expect("verify");
        assert!(!report.is_clean());
    }
}
