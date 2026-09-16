//! Core→Pro migration orchestrator (T16) — scan local nodes → bulk-push them to
//! Supabase → verify counts, emitting [`MigrationEvent`]s over an mpsc channel for
//! the gRPC layer to forward.
//!
//! Replaces the old SurrealDB `access_tags` stamping: under ADR-036, Postgres RLS
//! and `member_of` edges replace Stamped ACL, so the migration is a straight push
//! of every local node into the owner's collection (the per-item helpers live in
//! [`super::push`]). The plan owns no gRPC types; the nodespaced-pro handler maps
//! [`MigrationPhase`] onto the `MigrationProgressEvent::Phase` proto enum.

use anyhow::{anyhow, bail, Context, Result};
use nodespace_core::{NodeFilter, NodeService};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::migration::push::{is_migratable_id, push_children_edges, push_node, NodePushOutcome};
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
    fn scanning(migratable: usize, non_migratable: usize) -> Self {
        Self {
            phase: MigrationPhase::Scanning,
            processed: 0,
            total: migratable as i64,
            detail: format!(
                "{migratable} migratable nodes ({non_migratable} non-UUID system/date nodes skipped)"
            ),
        }
    }
    fn pushed_nodes(pushed: usize, already: usize, rls_rejected: usize, total: usize) -> Self {
        Self {
            phase: MigrationPhase::Stamping,
            processed: (pushed + already) as i64,
            total: total as i64,
            detail: format!(
                "pushed {pushed} nodes ({already} already present, {rls_rejected} RLS-rejected)"
            ),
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
            processed: v.cloud_present as i64,
            total: v.local_total as i64,
            detail: if ok {
                format!(
                    "verified: all {} migrated nodes present in cloud",
                    v.local_total
                )
            } else {
                format!(
                    "incomplete: {} of {} migrated nodes present in cloud (delta {})",
                    v.cloud_present,
                    v.local_total,
                    v.delta()
                )
            },
        }
    }
    fn done(r: &MigrationReport) -> Self {
        let skipped = r.non_migratable_skipped;
        let tail = if skipped > 0 {
            format!("; {skipped} non-UUID nodes (incl. date pages) could not be migrated")
        } else {
            String::new()
        };
        Self {
            phase: MigrationPhase::Done,
            processed: r.verify.cloud_present as i64,
            total: r.local_total as i64,
            detail: format!(
                "migration complete — {} nodes, {} edges in cloud{tail}",
                r.verify.cloud_present, r.edges_pushed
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

/// Outcome of a migration run. Surfaces every class of dropped/skipped node so
/// the caller can tell the user "N nodes couldn't be migrated" rather than
/// reporting an unqualified success.
#[derive(Debug, Clone)]
pub struct MigrationReport {
    /// Migratable (UUID-keyed) local nodes — what we attempted to push.
    pub local_total: usize,
    /// Local nodes excluded at scan because their id isn't a UUID (system/config
    /// scaffolding, date pages). NOT migrated — surfaced so they aren't silent.
    pub non_migratable_skipped: usize,
    /// Newly inserted into cloud.
    pub pushed: usize,
    /// Already in cloud (benign idempotent re-run skip).
    pub already_present: usize,
    /// Rejected by RLS — did NOT land. A real drop.
    pub rls_rejected: usize,
    pub edges_pushed: usize,
    pub verify: VerifyReport,
}

impl MigrationReport {
    /// A clean migration: every migratable node is present in cloud AND nothing
    /// was RLS-dropped. (`non_migratable_skipped` is reported but not a failure —
    /// those nodes are intentionally out of scope; see [`is_migratable_id`].)
    pub fn ok(&self) -> bool {
        self.verify.ok() && self.rls_rejected == 0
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
        cancel: &CancellationToken,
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
        let non_migratable_skipped = scanned - local_total;
        if non_migratable_skipped > 0 {
            warn!(
                scanned,
                migratable = local_total,
                "migration: {non_migratable_skipped} non-UUID (system/date) nodes are NOT migratable — skipping"
            );
        }
        let migratable_ids: Vec<String> = nodes.iter().map(|n| n.id.clone()).collect();
        let _ = self
            .progress
            .send(MigrationEvent::scanning(
                local_total,
                non_migratable_skipped,
            ))
            .await;

        // --- Push every node (atomic node+member_of into the collection) ---
        let mut pushed = 0;
        let mut already_present = 0;
        let mut rls_rejected = 0;
        for node in &nodes {
            if cancel.is_cancelled() {
                bail!("migration: cancelled mid-push");
            }
            match push_node(writer, jwt, node, collection)
                .await
                .context("migration: push node")?
            {
                NodePushOutcome::Pushed => pushed += 1,
                NodePushOutcome::AlreadyPresent => already_present += 1,
                NodePushOutcome::RlsRejected => rls_rejected += 1,
            }
        }
        let _ = self
            .progress
            .send(MigrationEvent::pushed_nodes(
                pushed,
                already_present,
                rls_rejected,
                local_total,
            ))
            .await;

        // --- Push the has_child tree (after all nodes exist) ---
        let mut edges_pushed = 0;
        for node in &nodes {
            if cancel.is_cancelled() {
                bail!("migration: cancelled mid-edge-push");
            }
            // `false`: a first-ever sync into a fresh tenant can never have a
            // pre-existing has_child edge to retire, so skip the connect-heal
            // sweep's stale-parent backstop and its extra per-child probe.
            edges_pushed += push_children_edges(ns, writer, jwt, &node.id, false)
                .await
                .context("migration: push edges")?;
        }
        let _ = self
            .progress
            .send(MigrationEvent::pushed_edges(edges_pushed))
            .await;

        // --- Verify: the MIGRATED ids must be present in cloud (scoped to the
        //     pushed set so unrelated pre-existing rows can't mask a drop) ---
        let cloud_present = writer
            .count_present(jwt, &migratable_ids)
            .await
            .context("migration: verify migrated nodes present")?;
        let verify = verify_counts(local_total, cloud_present);
        let _ = self.progress.send(MigrationEvent::verifying(&verify)).await;

        let report = MigrationReport {
            local_total,
            non_migratable_skipped,
            pushed,
            already_present,
            rls_rejected,
            edges_pushed,
            verify,
        };
        if !report.ok() {
            warn!(
                local_total,
                cloud_present,
                rls_rejected,
                non_migratable_skipped,
                delta = report.verify.delta(),
                "migration: incomplete — some nodes did not land"
            );
            return Ok(report);
        }

        let _ = self.progress.send(MigrationEvent::done(&report)).await;
        info!(
            local_total,
            pushed, already_present, edges_pushed, non_migratable_skipped, "migration: done"
        );
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(local_total: usize, rls_rejected: usize, cloud_present: usize) -> MigrationReport {
        MigrationReport {
            local_total,
            non_migratable_skipped: 0,
            pushed: local_total - rls_rejected,
            already_present: 0,
            rls_rejected,
            edges_pushed: 0,
            verify: verify_counts(local_total, cloud_present),
        }
    }

    #[test]
    fn event_constructors_carry_expected_phases() {
        assert_eq!(
            MigrationEvent::scanning(5, 2).phase,
            MigrationPhase::Scanning
        );
        assert_eq!(
            MigrationEvent::pushed_nodes(3, 1, 1, 5).phase,
            MigrationPhase::Stamping
        );
        assert_eq!(
            MigrationEvent::pushed_edges(4).phase,
            MigrationPhase::Stamping
        );

        // verify event: Verifying when all migrated nodes present, Error otherwise.
        let ok = verify_counts(5, 5);
        assert_eq!(
            MigrationEvent::verifying(&ok).phase,
            MigrationPhase::Verifying
        );
        assert_eq!(
            MigrationEvent::verifying(&verify_counts(5, 3)).phase,
            MigrationPhase::Error
        );
    }

    /// A cancelled token must short-circuit the write loop **before** any cloud
    /// write. The push loop checks the token at the top of every iteration, so a
    /// migration whose gRPC client has disconnected (its per-RPC child token
    /// fired) stops promptly instead of pushing the whole graph to cloud. The
    /// writer here points at an unroutable address: had the loop reached a
    /// `push_node`, the error would be a connection failure — asserting the
    /// `cancelled mid-push` bail proves it never got that far.
    #[tokio::test]
    async fn run_short_circuits_on_cancelled_token_without_writing() {
        use crate::echo::EchoGuard;
        use crate::push::postgrest::PostgrestConfig;
        use nodespace_core::{Node, SqliteStore};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = NodeService::new(&mut store)
            .await
            .map_err(|e| e.to_string())
            .unwrap();
        // At least one migratable node so the push loop actually runs (and thus
        // reaches the cancellation check).
        ns.create_node(Node::new_with_id(
            "11111111-1111-1111-1111-111111111111".into(),
            "text".into(),
            "hello".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let writer = PostgrestWriter::new(
            PostgrestConfig::new("http://127.0.0.1:1", "anon", "tenant_test"),
            Arc::new(EchoGuard::new()),
        );

        // Keep the receiver alive so the best-effort progress sends buffer rather
        // than erroring — the run must still abort on the token, not on a send.
        let (tx, _rx) = mpsc::channel(32);
        let plan = MigrationPlan::new(
            MigrationConfig {
                collection: "c-test".into(),
            },
            tx,
        );

        let cancel = CancellationToken::new();
        cancel.cancel();

        let err = plan
            .run(&ns, &writer, "jwt", &cancel)
            .await
            .expect_err("a pre-cancelled token must abort the migration");
        assert!(
            err.to_string().contains("cancelled mid-push"),
            "expected a prompt cancellation bail before any cloud write, got: {err}"
        );
    }

    #[test]
    fn report_ok_requires_all_present_and_no_rls_drop() {
        // All present, nothing dropped → ok, Done.
        let clean = report(5, 0, 5);
        assert!(clean.ok());
        assert_eq!(MigrationEvent::done(&clean).phase, MigrationPhase::Done);

        // An RLS drop leaves a node absent in cloud → not ok.
        let dropped = report(5, 1, 4);
        assert!(!dropped.ok());

        // non_migratable_skipped alone is reported but NOT a failure.
        let mut skipped_only = report(5, 0, 5);
        skipped_only.non_migratable_skipped = 3;
        assert!(skipped_only.ok());
    }
}
