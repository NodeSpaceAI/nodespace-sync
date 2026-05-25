//! Phase 4 — reconciliation sweep.
//!
//! Walks the persisted [`SyncStateManager`] and pushes every node
//! whose local version exceeds the last synced cloud version. Done
//! in topological order (parent-before-child) so cloud-side referential
//! checks pass on the first try.
//!
//! ## Outcome handling
//!
//! - [`WriteOutcome::Applied { cloud_version }`] — mark synced,
//!   clear any pending-confirmation entry, count.
//! - [`WriteOutcome::NotApplied`] — bucket as a *conflict* until the
//!   orchestrator probes (existing semantics from
//!   [`crate::push::cloud_writer`]). Records a `SyncError::conflict`
//!   against the node so the post-sweep audit can surface it.
//! - Network / transient error → **abort the sweep**, leaving the
//!   remaining nodes for the next reconnect cycle. State of
//!   already-applied nodes is already persisted (per-row `mark_synced`
//!   immediately after a successful push), so resuming is safe — the
//!   next sweep just re-enumerates and finds the survivors.
//!
//! ## Why closures, not a trait
//!
//! Matches the existing surface in [`crate::CloudSyncConfig`]: the
//! orchestrator supplies the local-DB read paths as closures so the
//! sync crate stays free of nodespace-core's `NodeService` type.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::error::SyncError;
use crate::push::WriteOutcome;
use crate::state::SyncStateManager;

/// Counters for a single sweep pass. Returned even on abort so the
/// orchestrator can log/expose progress.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    /// Number of nodes that came back from `find_unsynced_nodes`.
    pub considered: usize,
    /// Successful pushes (`WriteOutcome::Applied`).
    pub applied: usize,
    /// `WriteOutcome::NotApplied` — disambiguation deferred to orchestrator.
    pub conflicts: usize,
    /// Closure-level errors that stopped the sweep. Always `<= 1` —
    /// the first error aborts; remaining nodes wait for the next pass.
    pub aborted_on: Option<String>,
}

impl SweepReport {
    pub fn was_aborted(&self) -> bool {
        self.aborted_on.is_some()
    }

    pub fn is_clean(&self) -> bool {
        self.conflicts == 0 && !self.was_aborted() && self.applied == self.considered
    }
}

/// Reconciliation sweep machinery. All I/O happens through the three
/// caller-supplied closures so this struct can be unit-tested without
/// a SurrealDB handle or a NodeService.
///
/// - `list_local_versions` — snapshot every local node's current
///   `version`, keyed by id. The sweep only walks the keys whose
///   `local > last_synced_cloud_version`.
/// - `topological_sort` — given the unsynced ids, return them with
///   parents before children. The orchestrator has the edge graph
///   (via NodeService); the sweep doesn't.
/// - `push_one` — push the named node to cloud, returning the same
///   [`WriteOutcome`] shape `CloudWriter::upsert_node` returns.
pub struct ReconciliationSweep<L, LFut, T, TFut, P, PFut>
where
    L: Fn() -> LFut,
    LFut: Future<Output = Result<HashMap<String, u64>>>,
    T: Fn(Vec<String>) -> TFut,
    TFut: Future<Output = Result<Vec<String>>>,
    P: Fn(String) -> PFut,
    PFut: Future<Output = Result<WriteOutcome>>,
{
    pub state: Arc<Mutex<SyncStateManager>>,
    pub list_local_versions: L,
    pub topological_sort: T,
    pub push_one: P,
}

impl<L, LFut, T, TFut, P, PFut> ReconciliationSweep<L, LFut, T, TFut, P, PFut>
where
    L: Fn() -> LFut,
    LFut: Future<Output = Result<HashMap<String, u64>>>,
    T: Fn(Vec<String>) -> TFut,
    TFut: Future<Output = Result<Vec<String>>>,
    P: Fn(String) -> PFut,
    PFut: Future<Output = Result<WriteOutcome>>,
{
    pub async fn run(self) -> Result<SweepReport> {
        let local = (self.list_local_versions)()
            .await
            .context("sweep: list_local_versions")?;
        let unsynced = {
            let s = self.state.lock().await;
            s.find_unsynced_nodes(&local)
        };

        let mut report = SweepReport {
            considered: unsynced.len(),
            ..Default::default()
        };

        if unsynced.is_empty() {
            debug!("sweep: nothing to push — local fully aligned with sync state");
            return Ok(report);
        }

        info!(
            count = unsynced.len(),
            "sweep: starting reconciliation pass"
        );

        let ordered = (self.topological_sort)(unsynced)
            .await
            .context("sweep: topological_sort")?;

        for node_id in ordered {
            match (self.push_one)(node_id.clone()).await {
                Ok(WriteOutcome::Applied { cloud_version }) => {
                    let mut s = self.state.lock().await;
                    // `cloud_version` is i64 on the writer side (signed
                    // surreal column); state manager stores u64 because
                    // versions are monotone non-negative. Clamp the rare
                    // negative-from-corrupt-row case to 0 rather than
                    // panic on cast.
                    let cv = cloud_version.max(0) as u64;
                    s.mark_synced(&node_id, cv);
                    s.clear_pending_confirmation(&node_id);
                    report.applied += 1;
                }
                Ok(WriteOutcome::NotApplied) => {
                    // OCC collision or RLS rejection or row-absent.
                    // Existing convention (see `CloudWriter` doc): the
                    // orchestrator follows up with a probe to
                    // disambiguate. Sweep records the conflict so the
                    // post-pass audit surfaces it.
                    warn!(
                        node_id,
                        "sweep: NotApplied — pending orchestrator disambiguation"
                    );
                    let mut s = self.state.lock().await;
                    s.record_node_error(
                        &node_id,
                        SyncError::conflict(
                            "SWEEP_NOT_APPLIED",
                            &node_id,
                            "cloud write returned NotApplied during sweep",
                        ),
                    );
                    report.conflicts += 1;
                }
                Err(e) => {
                    warn!(
                        node_id,
                        error = %e,
                        "sweep: push errored — aborting; remaining nodes retry on next reconnect"
                    );
                    report.aborted_on = Some(node_id);
                    return Ok(report);
                }
            }
        }

        info!(
            considered = report.considered,
            applied = report.applied,
            conflicts = report.conflicts,
            "sweep: pass complete"
        );
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;

    /// Fresh state manager on a temp file, returned wrapped so tests
    /// can share the `Arc<Mutex<…>>` with the sweep machinery.
    fn fresh_state() -> Arc<Mutex<SyncStateManager>> {
        let dir = tempdir().expect("tempdir");
        // Leak the dir to keep the file alive for the test duration —
        // it's wiped by the OS on temp cleanup; explicit handle would
        // need carrying through. Tests only — production loads from
        // the daemon's data dir.
        let path: PathBuf = dir.path().join("sync_state.json");
        std::mem::forget(dir);
        let mgr = SyncStateManager::load(path).expect("load empty state");
        Arc::new(Mutex::new(mgr))
    }

    #[tokio::test]
    async fn nothing_to_push_when_local_equals_synced() {
        let state = fresh_state();
        {
            let mut s = state.lock().await;
            s.mark_synced("n1", 3);
            s.mark_synced("n2", 1);
        }

        let local: HashMap<String, u64> = [("n1".to_string(), 3), ("n2".to_string(), 1)]
            .into_iter()
            .collect();

        let sweep = ReconciliationSweep {
            state: state.clone(),
            list_local_versions: || async { Ok(local.clone()) },
            topological_sort: |_| async { panic!("sort should not be called") },
            push_one: |_| async { panic!("push should not be called") },
        };

        let report = sweep.run().await.expect("clean sweep");
        assert_eq!(report.considered, 0);
        assert_eq!(report.applied, 0);
        assert!(report.is_clean());
    }

    #[tokio::test]
    async fn pushes_unsynced_in_topological_order() {
        let state = fresh_state();
        // child is locally at v1; parent is locally at v2; neither
        // synced yet. After the sweep both must be in synced state.
        let local: HashMap<String, u64> = [("parent".to_string(), 2), ("child".to_string(), 1)]
            .into_iter()
            .collect();

        // Record the call order so we can assert parent goes first.
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_for_push = seen.clone();

        let sweep = ReconciliationSweep {
            state: state.clone(),
            list_local_versions: || async { Ok(local.clone()) },
            topological_sort: |ids: Vec<String>| async move {
                // Trivial deterministic ordering for the test: sort
                // descending so "parent" lands before "child".
                let mut v = ids;
                v.sort_by(|a, b| b.cmp(a));
                Ok(v)
            },
            push_one: move |id: String| {
                let seen = seen_for_push.clone();
                async move {
                    seen.lock().await.push(id.clone());
                    Ok(WriteOutcome::Applied {
                        cloud_version: if id == "parent" { 2 } else { 1 },
                    })
                }
            },
        };

        let report = sweep.run().await.expect("sweep ok");
        assert_eq!(report.considered, 2);
        assert_eq!(report.applied, 2);
        assert_eq!(report.conflicts, 0);
        assert!(report.is_clean());

        let calls = seen.lock().await;
        assert_eq!(calls.as_slice(), &["parent", "child"]);

        let s = state.lock().await;
        assert_eq!(
            s.get_node_state("parent")
                .map(|n| n.last_synced_cloud_version),
            Some(2)
        );
        assert_eq!(
            s.get_node_state("child")
                .map(|n| n.last_synced_cloud_version),
            Some(1)
        );
    }

    #[tokio::test]
    async fn not_applied_recorded_as_conflict_continues_pass() {
        let state = fresh_state();
        let local: HashMap<String, u64> = [
            ("ok".to_string(), 1),
            ("collide".to_string(), 1),
            ("also_ok".to_string(), 1),
        ]
        .into_iter()
        .collect();

        let sweep = ReconciliationSweep {
            state: state.clone(),
            list_local_versions: || async { Ok(local.clone()) },
            topological_sort: |ids: Vec<String>| async move {
                let mut v = ids;
                v.sort();
                Ok(v)
            },
            push_one: |id: String| async move {
                if id == "collide" {
                    Ok(WriteOutcome::NotApplied)
                } else {
                    Ok(WriteOutcome::Applied { cloud_version: 1 })
                }
            },
        };

        let report = sweep.run().await.expect("sweep ok");
        assert_eq!(report.considered, 3);
        assert_eq!(report.applied, 2);
        assert_eq!(report.conflicts, 1);
        assert!(!report.was_aborted());
        assert!(!report.is_clean()); // a conflict is not "clean"

        // The conflict-recorded node carries a SyncError.
        let s = state.lock().await;
        let collide_state = s.get_node_state("collide").expect("state exists");
        assert!(collide_state.last_error.is_some());
    }

    #[tokio::test]
    async fn push_error_aborts_and_leaves_rest_for_next_pass() {
        let state = fresh_state();
        let local: HashMap<String, u64> = [
            ("first".to_string(), 1),
            ("boom".to_string(), 1),
            ("never_tried".to_string(), 1),
        ]
        .into_iter()
        .collect();

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();

        let sweep = ReconciliationSweep {
            state: state.clone(),
            list_local_versions: || async { Ok(local.clone()) },
            topological_sort: |ids: Vec<String>| async move {
                let mut v = ids;
                v.sort(); // alphabetical: boom, first, never_tried
                Ok(v)
            },
            push_one: move |id: String| {
                let a = attempts_clone.clone();
                async move {
                    a.fetch_add(1, Ordering::SeqCst);
                    if id == "boom" {
                        Err(anyhow::anyhow!("simulated network error"))
                    } else {
                        Ok(WriteOutcome::Applied { cloud_version: 1 })
                    }
                }
            },
        };

        let report = sweep
            .run()
            .await
            .expect("sweep returns Ok even when aborted");
        assert_eq!(report.considered, 3);
        // alphabetical sort: "boom" comes first → aborts on first push
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(report.applied, 0);
        assert_eq!(report.conflicts, 0);
        assert_eq!(report.aborted_on.as_deref(), Some("boom"));
        assert!(report.was_aborted());

        // The "never_tried" node was, as the name suggests, never tried;
        // a subsequent sweep will pick it up.
        let s = state.lock().await;
        assert!(s.get_node_state("never_tried").is_none());
    }
}
