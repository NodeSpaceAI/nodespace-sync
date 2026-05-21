//! Domain-event subscription loop with echo filtering.
//!
//! Runs as a Tokio task. On each event:
//!
//! 1. **L1 echo gate** — if `source_client_id == Some("sync-service")`
//!    the event is our own write being broadcast back; skip.
//! 2. **L2 echo gate** — for node events, ask [`EchoGuard`] whether
//!    the version we're about to push matches the last local-write
//!    we recorded. If yes, also skip (covers the case where the
//!    origin tag is stripped or wrong).
//! 3. Fetch the fully-stamped node payload via the injected
//!    `fetch_stamped` closure. The orchestrator (#15) supplies this;
//!    it does `NodeService::get_node` + access-tag stamping (#28).
//!    Returning `Ok(None)` from the fetcher means "this event refers
//!    to a node that no longer exists locally" — we skip it.
//! 4. Hand the stamped payload + the expected cloud version to
//!    [`CloudWriter`] and let it classify the outcome.
//!
//! This module deliberately knows **nothing** about `NodeService`,
//! `AccessTagStamper`, or any nodespace-core service. The injection
//! point keeps the surface minimal and the unit tests trivial.

use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use nodespace_core::{DomainEvent, EventEnvelope, RelationshipEvent};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::echo::{cloud_version_for_echo, EchoGuard};
use crate::push::cloud_writer::{CloudWriter, WriteOutcome};
use crate::push::stamped_node::StampedNode;

/// Constant we use as `source_client_id` on every cloud write we
/// produce, so the same write coming back to us via the local
/// broadcast (or via LIVE SELECT on the pull path) gets identified
/// and dropped at the L1 gate.
pub const SYNC_SERVICE_CLIENT_ID: &str = "sync-service";

/// What the orchestrator supplies so the consumer can resolve a
/// `node_id` into a stamped payload + the OCC `expected` version.
///
/// - `stamped`: the current local Node, enriched with `access_tags`.
/// - `expected_cloud_version`: what `sync_state` thinks cloud
///   currently holds. The CloudWriter's `UPDATE … WHERE version = …`
///   uses this. For a brand-new node (no prior cloud version),
///   return `None` so the consumer calls `upsert_node` instead —
///   note that `upsert_node` does **not** enforce OCC; see its
///   doc comment for the LWW trade-off and `access_tags` caveat.
pub struct FetchedStamped {
    pub stamped: StampedNode,
    pub expected_cloud_version: Option<i64>,
}

/// Domain-event consumer. One per running sync service.
///
/// Subscribes to `EventEnvelope` (per Issue #995 in core): the envelope
/// wraps a [`DomainEvent`] + [`nodespace_core::EventMetadata`] so the
/// L1 origin-tag check reads `metadata.source_client_id` instead of
/// the variant body.
pub struct EventConsumer<F, Fut> {
    rx: broadcast::Receiver<EventEnvelope>,
    echo: Arc<EchoGuard>,
    writer: CloudWriter,
    fetch_stamped: F,
    cancel: CancellationToken,
    // `fn() -> Fut` rather than `Fut` directly so the consumer is
    // Send + Sync regardless of whether `Fut` is — `Fut` is only ever
    // a return-type witness here, never stored. Lets the orchestrator
    // (#15) spawn `EventConsumer::run` via `tokio::spawn` without
    // forcing every closure return type to be Sync.
    _phantom: std::marker::PhantomData<fn() -> Fut>,
}

impl<F, Fut> EventConsumer<F, Fut>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<FetchedStamped>>> + Send,
{
    pub fn new(
        rx: broadcast::Receiver<EventEnvelope>,
        echo: Arc<EchoGuard>,
        writer: CloudWriter,
        fetch_stamped: F,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            rx,
            echo,
            writer,
            fetch_stamped,
            cancel,
            _phantom: std::marker::PhantomData,
        }
    }

    /// Run the consumer loop until `cancel` is triggered or the
    /// broadcast sender is dropped. Recoverable errors are logged and
    /// the loop continues — the reconnect / reconciliation path (#14)
    /// is responsible for ensuring nothing is permanently dropped.
    pub async fn run(mut self) {
        info!("push event consumer started");
        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    info!("push event consumer: cancellation received, stopping");
                    return;
                }
                event = self.rx.recv() => {
                    match event {
                        Ok(ev) => {
                            if let Err(e) = self.handle_event(ev).await {
                                error!(error = %e, "push event handler returned an error");
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            // Subscriber fell behind. Per ADR-027 the
                            // reconnect/reconciliation path (#14) is
                            // the canonical recovery; log and carry on.
                            warn!(
                                missed = n,
                                "push event consumer lagged behind broadcast — relying on reconciliation sweep"
                            );
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            info!("push event consumer: broadcast channel closed, stopping");
                            return;
                        }
                    }
                }
            }
        }
    }

    /// Single-event dispatch. Pulled out of `run()` so the echo +
    /// fetch + write decision tree can be unit-tested in isolation by
    /// driving it from a test (no broadcast required).
    ///
    /// `source_client_id` is read from the envelope's metadata (per
    /// core Issue #995 — variants no longer carry it).
    pub async fn handle_event(&self, envelope: EventEnvelope) -> Result<()> {
        let source_client_id = envelope.metadata.source_client_id.clone();
        match envelope.event {
            DomainEvent::NodeCreated { node_id, .. } | DomainEvent::NodeUpdated { node_id, .. } => {
                self.handle_node_upsert(node_id, source_client_id).await
            }
            DomainEvent::NodeDeleted { id, .. } => {
                self.handle_node_delete(id, source_client_id).await
            }
            DomainEvent::RelationshipCreated { relationship }
            | DomainEvent::RelationshipUpdated { relationship } => {
                self.handle_relationship_upsert(relationship, source_client_id)
                    .await
            }
            DomainEvent::RelationshipDeleted { id, .. } => {
                self.handle_relationship_delete(id, source_client_id).await
            }
        }
    }

    async fn handle_node_upsert(
        &self,
        node_id: String,
        source_client_id: Option<String>,
    ) -> Result<()> {
        // L1: origin-tag check before any DB / network work.
        if EchoGuard::is_own_event(source_client_id.as_deref()) {
            debug!(node_id, "skip: L1 origin-tag matches sync-service");
            return Ok(());
        }

        let Some(FetchedStamped {
            stamped,
            expected_cloud_version,
        }) = (self.fetch_stamped)(node_id.clone()).await?
        else {
            debug!(node_id, "skip: node no longer exists locally");
            return Ok(());
        };

        // L2: version cache check. The local-written cache is keyed on
        // (node_id, version). If the version we're about to push
        // matches a recent local-write echo, we're about to push our
        // own pull-applied write — skip.
        let new_version_u64 = cloud_version_for_echo(stamped.version(), &node_id);
        if self.echo.is_local_echo(&node_id, new_version_u64) {
            debug!(
                node_id,
                version = new_version_u64,
                "skip: L2 local-echo cache hit"
            );
            return Ok(());
        }

        // `expected_cloud_version.is_none()` does **not** mean
        // create-semantics — it means "we don't have a cached cloud
        // version yet". `upsert_node` is LWW-without-OCC (see its
        // doc comment for the trade-off); `update_node` enforces
        // `WHERE version = $expected` for genuine cross-writer races.
        let outcome = match expected_cloud_version {
            None => self.writer.upsert_node(&stamped).await?,
            Some(expected) => self.writer.update_node(&stamped, expected).await?,
        };

        match outcome {
            WriteOutcome::Applied { cloud_version } => {
                debug!(node_id, cloud_version, "push: applied");
            }
            WriteOutcome::NotApplied => {
                // Could be OCC conflict, silent RLS rejection (#31),
                // or row absent. The orchestrator (#15) owns the
                // probe-and-resolve flow because it has the
                // ConflictResolver (#5) + the local NodeService +
                // the sync_state cursor wired together. For this
                // module we surface the signal and stop.
                warn!(
                    node_id,
                    expected_cloud_version,
                    "push: write returned 0 rows; orchestrator will probe-and-resolve"
                );
            }
        }
        Ok(())
    }

    async fn handle_relationship_upsert(
        &self,
        rel: RelationshipEvent,
        source_client_id: Option<String>,
    ) -> Result<()> {
        if EchoGuard::is_own_event(source_client_id.as_deref()) {
            debug!(rel_id = %rel.id, "skip rel upsert: L1 origin-tag matches sync-service");
            return Ok(());
        }
        // L2 echo gate doesn't apply here — relationships have no
        // `version` column on cloud, so the (id, version) cache is
        // not the right disambiguator. Idempotency on the cloud side
        // (probe-before-RELATE in the writer) is the dedupe primitive.
        let outcome = self
            .writer
            .relate_nodes(&rel.from_id, &rel.to_id, &rel.relationship_type)
            .await?;
        match outcome {
            WriteOutcome::Applied { .. } => {
                debug!(rel_id = %rel.id, "push: relationship applied");
            }
            WriteOutcome::NotApplied => {
                warn!(
                    rel_id = %rel.id,
                    from = %rel.from_id,
                    to = %rel.to_id,
                    "push: relationship not applied (RLS rejection on `out`)"
                );
            }
        }
        Ok(())
    }

    async fn handle_relationship_delete(
        &self,
        relationship_thing: String,
        source_client_id: Option<String>,
    ) -> Result<()> {
        if EchoGuard::is_own_event(source_client_id.as_deref()) {
            debug!(rel_id = %relationship_thing, "skip rel delete: L1 origin-tag matches sync-service");
            return Ok(());
        }
        match self.writer.delete_relationship(&relationship_thing).await? {
            WriteOutcome::Applied { .. } => {
                debug!(rel_id = %relationship_thing, "push: relationship deleted");
            }
            WriteOutcome::NotApplied => {
                debug!(
                    rel_id = %relationship_thing,
                    "push delete relationship: absent or RLS-rejected"
                );
            }
        }
        Ok(())
    }

    async fn handle_node_delete(
        &self,
        node_id: String,
        source_client_id: Option<String>,
    ) -> Result<()> {
        if EchoGuard::is_own_event(source_client_id.as_deref()) {
            debug!(node_id, "skip delete: L1 origin-tag matches sync-service");
            return Ok(());
        }
        // L2 is intentionally skipped for delete: there is no
        // post-delete local version to compare against, and a deleted
        // node won't appear in the local-write cache. Re-applying the
        // same delete twice on cloud returns NotApplied, which is
        // benign.
        let outcome = self.writer.delete_node(&node_id).await?;
        match outcome {
            WriteOutcome::Applied { cloud_version } => {
                debug!(
                    node_id,
                    prior_cloud_version = cloud_version,
                    "push: deleted"
                );
            }
            WriteOutcome::NotApplied => {
                debug!(node_id, "push delete: cloud row was absent or RLS-rejected");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// L1 echo gate behaviour at the public-API surface:
    /// `EchoGuard::is_own_event` is the function the consumer calls
    /// for both NodeCreated/NodeUpdated and NodeDeleted variants.
    /// Verifying it here keeps the consumer's invariant (skip
    /// anything tagged `sync-service`) documented and regression-tested
    /// without needing to spin up the full event loop.
    #[test]
    fn l1_echo_gate_filters_sync_service_origin() {
        assert!(EchoGuard::is_own_event(Some(SYNC_SERVICE_CLIENT_ID)));
        assert!(!EchoGuard::is_own_event(Some("desktop-ui")));
        assert!(!EchoGuard::is_own_event(None));
    }

    /// L2 echo gate behaviour: a node_id + version pair that we
    /// previously recorded as a local-write should be reported as an
    /// echo by `is_local_echo`. The consumer uses this signal to skip
    /// pushing changes we already pushed (or applied locally from
    /// our own pull).
    #[test]
    fn l2_echo_gate_filters_known_local_write() {
        let guard = EchoGuard::new();
        guard.record_local_write("node-1", 4);
        assert!(guard.is_local_echo("node-1", 4));
        assert!(!guard.is_local_echo("node-1", 5));
        assert!(!guard.is_local_echo("node-2", 4));
    }

    /// Sanity for the SYNC_SERVICE_CLIENT_ID constant: it must be a
    /// non-empty stable string, since the pull path (#13) and the
    /// echo guard's `is_own_event` rely on it being identical
    /// across the two halves of the sync bridge.
    #[test]
    fn sync_service_client_id_is_stable() {
        assert!(!SYNC_SERVICE_CLIENT_ID.is_empty());
        assert_eq!(SYNC_SERVICE_CLIENT_ID, "sync-service");
    }
}
