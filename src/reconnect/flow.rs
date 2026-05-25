//! Phase-by-phase orchestration of the 5-phase reconnect flow.
//!
//! The flow is a one-shot async function the orchestrator awaits after
//! a `Degraded` transition. It does NOT own the connection state
//! machine or the `tokio::sync::watch` status channel — both are
//! orchestrator responsibilities; the flow just drives the phases and
//! reports back a [`ReconnectReport`].
//!
//! ```text
//! status: Degraded
//!         ↓                       ┌─ Phase 1 (reauth, may noop)
//!         ↓                       ├─ Phase 2 (membership delta)
//!  ReconnectFlow::run             ├─ Phase 3 (pull replay since cursor)
//!         ↓                       ├─ Phase 4 (reconciliation sweep)
//!  status: Reconnecting           └─ Phase 5 (signal resume)
//!         ↓
//! status: Connected (orchestrator re-spawns push + pull tasks)
//! ```
//!
//! ## Phase 3 — pull replay
//!
//! Two parts:
//! 1. Re-issue the pending-confirmation set from sync-state so any
//!    write that was in-flight when the connection dropped gets a
//!    fresh shot. Orchestrator-supplied closure handles the actual
//!    re-push because OCC-aware retry logic lives near the writer.
//! 2. Ask the orchestrator to pull every cloud row whose
//!    `modified_at > last_sync_cursor`. Replays into the standard
//!    apply path so the sync-service origin tag + echo gate apply
//!    transparently.
//!
//! ## Phase 4 — sweep
//!
//! See [`crate::reconnect::sweep`].
//!
//! ## Phase 5 — resume
//!
//! Returns [`ResumeSignal::Resume`] when everything cleared. If the
//! sweep aborted on a network error mid-pass, returns
//! [`ResumeSignal::Hold`] so the orchestrator stays Degraded and
//! re-attempts on the next outage-recovery tick.

use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::reconnect::membership::MembershipDelta;
use crate::reconnect::sweep::SweepReport;
use crate::state::SyncStateManager;

/// Tells the orchestrator whether to resume real-time sync now or
/// hold in Degraded until the next reconnect window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeSignal {
    /// All five phases ran cleanly enough that resuming LIVE SELECT
    /// is safe. Conflicts recorded against individual nodes are
    /// orchestrator's to surface; they don't block resume.
    Resume,
    /// Sweep aborted on a transient error. Resuming now would replay
    /// the same failure. Caller should hold Degraded and retry the
    /// full flow on the next recovery tick.
    Hold { reason: String },
}

/// Cross-phase outcome summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectReport {
    pub reauth_ran: bool,
    pub membership: MembershipDelta,
    pub pull_replayed: usize,
    pub sweep: SweepReport,
    pub resume: ResumeSignal,
}

/// One-shot orchestrator-driven flow. Generic over the three closure
/// surfaces it needs from the orchestrator:
///
/// - `Reauth` — calls into the auth module (#11) to refresh the
///   session. Returns `Ok(())` if reauth wasn't needed.
/// - `PullReplay` — replays cloud events since the last sync cursor
///   plus pending-confirmation set. Returns the number of changes
///   applied so the report can surface it.
/// - The sweep is supplied pre-built so the orchestrator can compose
///   its NodeService-bound closures once and reuse them.
pub struct ReconnectFlow<R, RFut, PR, PRFut, S, SFut>
where
    R: FnOnce() -> RFut,
    RFut: Future<Output = Result<bool>>,
    PR: FnOnce() -> PRFut,
    PRFut: Future<Output = Result<usize>>,
    S: FnOnce() -> SFut,
    SFut: Future<Output = Result<SweepReport>>,
{
    pub state: Arc<Mutex<SyncStateManager>>,
    pub reauth: R,
    pub pull_replay: PR,
    pub sweep: S,
    /// Caller-supplied membership delta. Today's stub passes an empty
    /// delta; once the cloud-worker exposes `/memberships` the
    /// orchestrator computes one via [`crate::reconnect::membership`]
    /// and feeds it in.
    pub membership: MembershipDelta,
}

impl<R, RFut, PR, PRFut, S, SFut> ReconnectFlow<R, RFut, PR, PRFut, S, SFut>
where
    R: FnOnce() -> RFut,
    RFut: Future<Output = Result<bool>>,
    PR: FnOnce() -> PRFut,
    PRFut: Future<Output = Result<usize>>,
    S: FnOnce() -> SFut,
    SFut: Future<Output = Result<SweepReport>>,
{
    pub async fn run(self) -> Result<ReconnectReport> {
        info!("reconnect: starting 5-phase flow");

        // Phase 1 — reauth (delegated; #11 owns the actual surface)
        let reauth_ran = (self.reauth)().await.context("reconnect phase 1: reauth")?;
        debug!(reauth_ran, "reconnect: phase 1 complete");

        // Phase 2 — membership delta (today: caller-supplied stub)
        if !self.membership.is_empty() {
            info!(
                lost = self.membership.lost.len(),
                gained = self.membership.gained.len(),
                "reconnect: phase 2 — membership delta non-empty (orchestrator drives the purge/pull)"
            );
        } else {
            debug!("reconnect: phase 2 — empty delta (stubbed until /memberships endpoint)");
        }

        // Phase 3 — pull replay
        let pull_replayed = (self.pull_replay)()
            .await
            .context("reconnect phase 3: pull replay")?;
        info!(pull_replayed, "reconnect: phase 3 — replayed changes");

        // Phase 4 — sweep
        let sweep = (self.sweep)().await.context("reconnect phase 4: sweep")?;
        info!(
            applied = sweep.applied,
            conflicts = sweep.conflicts,
            aborted = sweep.was_aborted(),
            "reconnect: phase 4 complete"
        );

        // Phase 5 — resume / hold decision
        let resume = if let Some(node_id) = sweep.aborted_on.as_ref() {
            warn!(
                node_id,
                "reconnect: phase 5 — holding Degraded; sweep aborted mid-pass"
            );
            ResumeSignal::Hold {
                reason: format!("sweep aborted on node {node_id}"),
            }
        } else {
            info!("reconnect: phase 5 — Resume signal");
            ResumeSignal::Resume
        };

        // Persist sync-state changes accumulated by the sweep before
        // the orchestrator races into a re-subscribe.
        {
            let s = self.state.lock().await;
            s.save().context("reconnect: persist sync-state")?;
        }

        Ok(ReconnectReport {
            reauth_ran,
            membership: self.membership,
            pull_replayed,
            sweep,
            resume,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reconnect::sweep::SweepReport;
    use std::path::PathBuf;
    use tempfile::tempdir;

    fn fresh_state() -> Arc<Mutex<SyncStateManager>> {
        let dir = tempdir().expect("tempdir");
        let path: PathBuf = dir.path().join("sync_state.json");
        std::mem::forget(dir);
        Arc::new(Mutex::new(
            SyncStateManager::load(path).expect("load empty state"),
        ))
    }

    #[tokio::test]
    async fn clean_run_emits_resume_signal() {
        let state = fresh_state();
        let flow = ReconnectFlow {
            state: state.clone(),
            reauth: || async { Ok(false) },
            pull_replay: || async { Ok(7) },
            sweep: || async {
                Ok(SweepReport {
                    considered: 3,
                    applied: 3,
                    conflicts: 0,
                    aborted_on: None,
                })
            },
            membership: MembershipDelta::default(),
        };
        let report = flow.run().await.expect("clean flow");
        assert!(!report.reauth_ran);
        assert_eq!(report.pull_replayed, 7);
        assert_eq!(report.sweep.applied, 3);
        assert_eq!(report.resume, ResumeSignal::Resume);
    }

    #[tokio::test]
    async fn aborted_sweep_emits_hold_signal() {
        let state = fresh_state();
        let flow = ReconnectFlow {
            state: state.clone(),
            reauth: || async { Ok(false) },
            pull_replay: || async { Ok(0) },
            sweep: || async {
                Ok(SweepReport {
                    considered: 5,
                    applied: 2,
                    conflicts: 0,
                    aborted_on: Some("third_node".to_string()),
                })
            },
            membership: MembershipDelta::default(),
        };
        let report = flow.run().await.expect("aborted flow returns Ok-with-Hold");
        match report.resume {
            ResumeSignal::Hold { reason } => assert!(reason.contains("third_node")),
            other => panic!("expected Hold, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn phase_failure_bubbles_up_with_context() {
        let state = fresh_state();
        let flow = ReconnectFlow {
            state: state.clone(),
            reauth: || async { Err(anyhow::anyhow!("token endpoint 500")) },
            pull_replay: || async { Ok(0) },
            sweep: || async {
                Ok(SweepReport {
                    considered: 0,
                    applied: 0,
                    conflicts: 0,
                    aborted_on: None,
                })
            },
            membership: MembershipDelta::default(),
        };
        let err = flow.run().await.expect_err("phase 1 failed");
        let chain = format!("{err:?}");
        assert!(chain.contains("phase 1"));
        assert!(chain.contains("token endpoint 500"));
    }
}
