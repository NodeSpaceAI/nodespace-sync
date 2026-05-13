//! Event processing loop for the pull path.
//!
//! Receives [`Notification<RemoteNode>`] values from the LIVE SELECT
//! stream, applies the L2 cloud-echo gate (so our own pushes don't
//! round-trip), and dispatches the survivors to an orchestrator-
//! supplied `apply` closure. The closure is what calls
//! `NodeService::create_node` / `update_node` / `delete_node` on the
//! local DB with `source_client_id =
//! crate::push::event_consumer::SYNC_SERVICE_CLIENT_ID`, plus the
//! `EchoGuard::record_local_write` L2 cache update.
//!
//! This module owns:
//! - The `RemoteChange` enum the closure consumes (a clean abstraction
//!   over the SurrealDB `Action` + record id + row data triple).
//! - The `ApplyRemote` trait alias for closure shape.
//! - The `EventProcessor::run` loop.

use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use futures::StreamExt;
use surrealdb::method::Stream;
use surrealdb::types::Action;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::echo::EchoGuard;
use crate::pull::remote_node::RemoteNode;

/// Distilled view of a LIVE SELECT notification.
///
/// `cloud_version` is the row's `version` column at the moment cloud
/// sent the notification — the orchestrator uses it both to record
/// the L2 local-write echo (so the push path skips the broadcast
/// event the local apply triggers) and to detect any pull-side
/// conflict if local has moved on in the meantime.
///
/// The `Upsert` variant is boxed because `RemoteNode` is significantly
/// larger than the `Delete` payload — boxing keeps `RemoteChange`'s
/// stack footprint small without losing the type-safety distinction.
#[derive(Debug, Clone)]
pub enum RemoteChange {
    /// Cloud `CREATE` or `UPDATE` action — apply the inner [`RemoteNode`]
    /// to the local DB. The orchestrator's apply closure decides
    /// whether to call `NodeService::create_node` or `update_node`
    /// based on whether the local DB has a row with this id.
    Upsert {
        node: Box<RemoteNode>,
        cloud_version: i64,
    },
    /// Cloud `DELETE` — remove `id` from the local DB.
    Delete { id: String, cloud_version: i64 },
}

impl RemoteChange {
    pub fn id(&self) -> &str {
        match self {
            RemoteChange::Upsert { node, .. } => match &node.id.key {
                surrealdb_types::RecordIdKey::String(s) => s.as_str(),
                // RemoteNode::key() handles non-string keys defensively
                // in unit tests; in practice cloud-bootstrap DDL puts
                // string keys in `node`.
                _ => "",
            },
            RemoteChange::Delete { id, .. } => id,
        }
    }

    pub fn cloud_version(&self) -> i64 {
        match self {
            RemoteChange::Upsert { cloud_version, .. } => *cloud_version,
            RemoteChange::Delete { cloud_version, .. } => *cloud_version,
        }
    }
}

/// Shape of the orchestrator-supplied apply callback.
///
/// Boxed Future return so the trait object stays object-safe and the
/// orchestrator can wire it in with any concrete closure type that
/// satisfies the bound.
pub trait ApplyRemote: Send + Sync + 'static {
    fn apply(
        &self,
        change: RemoteChange,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;
}

impl<F, Fut> ApplyRemote for F
where
    F: Fn(RemoteChange) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    fn apply(
        &self,
        change: RemoteChange,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin((self)(change))
    }
}

/// Long-running task that turns LIVE SELECT notifications into
/// `RemoteChange` calls to the apply closure.
pub struct EventProcessor<A: ApplyRemote> {
    stream: Stream<Vec<RemoteNode>>,
    echo: Arc<EchoGuard>,
    apply: A,
    cancel: CancellationToken,
}

impl<A: ApplyRemote> EventProcessor<A> {
    pub fn new(
        stream: Stream<Vec<RemoteNode>>,
        echo: Arc<EchoGuard>,
        apply: A,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            stream,
            echo,
            apply,
            cancel,
        }
    }

    /// Run until `cancel` fires or the LIVE stream terminates.
    pub async fn run(mut self) {
        info!("pull event processor started");
        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    info!("pull event processor: cancellation received, stopping");
                    return;
                }
                ev = self.stream.next() => {
                    match ev {
                        Some(Ok(notification)) => {
                            if let Err(e) = self.handle_notification(notification).await {
                                error!(error = %e, "pull event handler returned an error");
                            }
                        }
                        Some(Err(e)) => {
                            // SDK-level stream errors (deserialization,
                            // wire protocol). Per ADR-027 the reconnect
                            // path (#14) owns recovery; we log and
                            // keep looping — the LIVE query may still
                            // be healthy.
                            warn!(error = %e, "pull live select error");
                        }
                        None => {
                            // Stream terminated (server closed the
                            // LIVE query). The orchestrator owns the
                            // resubscribe-after-reconnect flow.
                            info!("pull live select stream ended");
                            return;
                        }
                    }
                }
            }
        }
    }

    /// Process a single LIVE notification. Pulled out of `run()` so
    /// the dispatch + filter decision tree is unit-testable.
    pub async fn handle_notification(
        &self,
        notification: surrealdb::Notification<RemoteNode>,
    ) -> Result<()> {
        let change = match notification.action {
            Action::Create | Action::Update => {
                let cloud_version = notification.data.version;
                RemoteChange::Upsert {
                    node: Box::new(notification.data),
                    cloud_version,
                }
            }
            Action::Delete => {
                let id = notification.data.key();
                let cloud_version = notification.data.version;
                RemoteChange::Delete { id, cloud_version }
            }
            Action::Killed => {
                // Live query was killed server-side (e.g. session
                // ended). The stream will close shortly after this.
                debug!("pull: LIVE query KILLED notification");
                return Ok(());
            }
        };

        let id = change.id().to_string();
        let cloud_version = change.cloud_version();
        let version_u64 = cloud_version.max(0) as u64;

        // L2 echo gate. The cloud_written cache (populated by
        // `CloudWriter::create_node` / `update_node`) remembers
        // (node_id, version) for every push we sent. If this LIVE
        // notification matches one of them, it's the echo of our own
        // write — skip.
        if self.echo.should_skip_live_select(&id, version_u64) {
            debug!(
                node_id = %id,
                cloud_version,
                "skip: L2 cloud-echo cache hit"
            );
            return Ok(());
        }

        debug!(
            node_id = %id,
            cloud_version,
            action = ?notification.action,
            "pull: applying remote change"
        );
        self.apply.apply(change).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pull::remote_node::RemoteNode;

    /// L2 echo gate filters out a (node_id, version) pair that the
    /// echo guard already saw as a cloud-write. This is the pull-side
    /// invariant — without it, our own pushes round-trip and the
    /// orchestrator double-applies them.
    #[test]
    fn cloud_echo_gate_skips_known_push() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("n1", 3);
        assert!(guard.should_skip_live_select("n1", 3));
        assert!(!guard.should_skip_live_select("n1", 4));
        assert!(!guard.should_skip_live_select("n2", 3));
    }

    /// `RemoteChange::cloud_version()` extracts the cloud `version`
    /// field regardless of variant — the orchestrator depends on this
    /// to populate the local-write echo cache after applying.
    #[test]
    fn remote_change_exposes_cloud_version() {
        use chrono::Utc;
        let node = RemoteNode {
            id: surrealdb_types::RecordId::new("node", "abc"),
            node_type: "text".into(),
            content: "x".into(),
            properties: serde_json::json!({}),
            title: None,
            lifecycle_status: "active".into(),
            access_tags: vec![],
            version: 7,
            created_at: surrealdb_types::Datetime::from(Utc::now()),
            modified_at: surrealdb_types::Datetime::from(Utc::now()),
            sync_seq: 0,
        };
        let upsert = RemoteChange::Upsert {
            node: Box::new(node),
            cloud_version: 7,
        };
        assert_eq!(upsert.cloud_version(), 7);
        assert_eq!(upsert.id(), "abc");

        let del = RemoteChange::Delete {
            id: "xyz".into(),
            cloud_version: 9,
        };
        assert_eq!(del.cloud_version(), 9);
        assert_eq!(del.id(), "xyz");
    }
}
