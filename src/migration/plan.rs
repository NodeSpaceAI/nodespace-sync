//! Core→Pro migration orchestrator (T16) — scan local nodes → bulk-push them to
//! Supabase → verify counts, emitting [`MigrationEvent`]s over an mpsc channel for
//! the gRPC layer to forward.
//!
//! Replaces the old SurrealDB `access_tags` stamping: under ADR-036, Postgres RLS
//! and `member_of` edges replace Stamped ACL, so the migration is a straight push
//! of every local node into the owner's collection (the per-item helpers live in
//! [`super::push`]). The plan owns no gRPC types; the nodespaced-pro handler maps
//! [`MigrationPhase`] onto the `MigrationProgressEvent::Phase` proto enum.

use anyhow::{anyhow, Context, Result};
use nodespace_core::{NodeFilter, NodeService};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::migration::push::{is_migratable_id, push_children_edges, push_node};
use crate::migration::verify::{verify_counts, VerifyReport};
use crate::push::postgrest::PostgrestWriter;

/// Phases surfaced to the caller. Maps onto the
/// `nodespace.pro.v1.MigrationProgressEvent.Phase` proto enum at the gRPC
/// boundary (the proto names are kept to avoid a cross-repo break with the
/// frontend; `Stamping` is repurposed as the push phase, `Verifying` maps to the
/// proto's `UPLOADING`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPhase {
    /// Counting local nodes; nothing pushed yet.
    Scanning,
    /// Pushing nodes / `has_child` edges to cloud.
    Stamping,
    /// Push done; verifying cloud vs local counts.
    Verifying,
    /// Migration finished; cloud now carries the user's data.
    Done,
    /// Count mismatch — the push was incomplete.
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
    fn scanning(total: usize) -> Self {
        Self {
            phase: MigrationPhase::Scanning,
            processed: 0,
            total: total as i64,
            detail: format!("scanned {total} local nodes"),
        }
    }
    fn pushed_nodes(pushed: usize, skipped: usize, total: usize) -> Self {
        Self {
            phase: MigrationPhase::Stamping,
            processed: pushed as i64,
            total: total as i64,
            detail: format!("pushed {pushed} nodes ({skipped} already present)"),
        }
    }
    fn pushed_edges(edges: usize) -> Self {
        Self {
            phase: MigrationPhase::Stamping,
            processed: edges as i64,
            total: edges as i64,
            detail: format!("pushed {edges} has_child edges"),
        }
    }
    fn verifying(v: &VerifyReport) -> Self {
        let ok = v.ok();
        Self {
            phase: if ok {
                MigrationPhase::Verifying
            } else {
                MigrationPhase::Error
            },
            processed: v.cloud_total as i64,
            total: v.local_total as i64,
            detail: if ok {
                format!(
                    "verified: {} cloud nodes cover {} local",
                    v.cloud_total, v.local_total
                )
            } else {
                format!(
                    "count mismatch: {} cloud vs {} local (delta {})",
                    v.cloud_total,
                    v.local_total,
                    v.delta()
                )
            },
        }
    }
    fn done(r: &MigrationReport) -> Self {
        Self {
            phase: MigrationPhase::Done,
            processed: r.verify.cloud_total as i64,
            total: r.local_total as i64,
            detail: format!(
                "migration complete — {} nodes, {} edges in cloud",
                r.pushed, r.edges_pushed
            ),
        }
    }
}

/// Static inputs for one migration run.
#[derive(Debug, Clone)]
pub struct MigrationConfig {
    /// Collection every migrated node is bound to (atomic node+`member_of`). Must
    /// already exist in cloud (provisioned/seeded before the migration).
    pub collection: String,
}

/// Outcome of a migration run.
#[derive(Debug, Clone)]
pub struct MigrationReport {
    pub local_total: usize,
    pub pushed: usize,
    pub skipped: usize,
    pub edges_pushed: usize,
    pub verify: VerifyReport,
}

impl MigrationReport {
    /// The push covered every local node (cloud count ≥ local count).
    pub fn ok(&self) -> bool {
        self.verify.ok()
    }
}

/// Orchestrator. Holds no DB handles itself — `run` takes the local
/// [`NodeService`] and the cloud [`PostgrestWriter`] so the same plan is reusable.
pub struct MigrationPlan {
    pub config: MigrationConfig,
    pub progress: mpsc::Sender<MigrationEvent>,
}

impl MigrationPlan {
    pub fn new(config: MigrationConfig, progress: mpsc::Sender<MigrationEvent>) -> Self {
        Self { config, progress }
    }

    /// Scan → push nodes → push `has_child` edges → verify counts. Emits a strict,
    /// monotonic phase sequence (Scanning → Stamping → Verifying → Done/Error).
    /// Returns the [`MigrationReport`]; a count mismatch returns `Ok(report)` with
    /// `report.ok() == false` (and an `Error` phase event) rather than erroring, so
    /// the caller can surface the delta.
    pub async fn run(
        self,
        ns: &NodeService,
        writer: &PostgrestWriter,
        jwt: &str,
    ) -> Result<MigrationReport> {
        let collection = &self.config.collection;
        info!(%collection, "migration: starting bulk push");

        // --- Scan: every migratable local node ---
        // `query_nodes` also returns symbolic-id scaffolding (config nodes, date
        // pages) that the UUID-keyed cloud schema can't hold; skip those — the Pro
        // tenant provides its own scaffolding.
        let all = ns
            .query_nodes(NodeFilter::default())
            .await
            .map_err(|e| anyhow!(e.to_string()))
            .context("migration: scan local nodes")?;
        let scanned = all.len();
        let nodes: Vec<_> = all
            .into_iter()
            .filter(|n| is_migratable_id(&n.id))
            .collect();
        let local_total = nodes.len();
        if scanned != local_total {
            info!(
                scanned,
                migratable = local_total,
                "migration: skipping {} non-UUID (system/date) nodes",
                scanned - local_total
            );
        }
        let _ = self
            .progress
            .send(MigrationEvent::scanning(local_total))
            .await;

        // --- Push every node (atomic node+member_of into the collection) ---
        let mut pushed = 0;
        let mut skipped = 0;
        for node in &nodes {
            if push_node(writer, jwt, node, collection)
                .await
                .context("migration: push node")?
            {
                pushed += 1;
            } else {
                skipped += 1;
            }
        }
        let _ = self
            .progress
            .send(MigrationEvent::pushed_nodes(pushed, skipped, local_total))
            .await;

        // --- Push the has_child tree (after all nodes exist) ---
        let mut edges_pushed = 0;
        for node in &nodes {
            edges_pushed += push_children_edges(ns, writer, jwt, &node.id)
                .await
                .context("migration: push edges")?;
        }
        let _ = self
            .progress
            .send(MigrationEvent::pushed_edges(edges_pushed))
            .await;

        // --- Verify: cloud count must cover local ---
        let cloud_total = writer
            .count_nodes(jwt)
            .await
            .context("migration: count cloud nodes")?;
        let verify = verify_counts(local_total, cloud_total);
        let _ = self.progress.send(MigrationEvent::verifying(&verify)).await;

        let report = MigrationReport {
            local_total,
            pushed,
            skipped,
            edges_pushed,
            verify,
        };
        if !report.ok() {
            warn!(
                local_total,
                cloud_total,
                delta = report.verify.delta(),
                "migration: count mismatch — incomplete"
            );
            return Ok(report);
        }

        let _ = self.progress.send(MigrationEvent::done(&report)).await;
        info!(
            local_total,
            pushed, skipped, edges_pushed, cloud_total, "migration: done"
        );
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_constructors_carry_expected_phases() {
        assert_eq!(MigrationEvent::scanning(5).phase, MigrationPhase::Scanning);
        assert_eq!(
            MigrationEvent::pushed_nodes(3, 2, 5).phase,
            MigrationPhase::Stamping
        );
        assert_eq!(
            MigrationEvent::pushed_edges(4).phase,
            MigrationPhase::Stamping
        );

        // verify event: Verifying when cloud covers local, Error otherwise.
        let ok = verify_counts(5, 5);
        assert_eq!(
            MigrationEvent::verifying(&ok).phase,
            MigrationPhase::Verifying
        );
        let bad = verify_counts(5, 3);
        assert_eq!(MigrationEvent::verifying(&bad).phase, MigrationPhase::Error);

        let report = MigrationReport {
            local_total: 5,
            pushed: 5,
            skipped: 0,
            edges_pushed: 4,
            verify: ok,
        };
        assert!(report.ok());
        assert_eq!(MigrationEvent::done(&report).phase, MigrationPhase::Done);
    }
}
