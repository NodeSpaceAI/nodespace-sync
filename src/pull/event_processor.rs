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

use crate::echo::{cloud_version_for_echo, EchoGuard};
use crate::pull::remote_node::RemoteNode;
use crate::pull::remote_relationship::RemoteRelationship;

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
    /// Cloud `CREATE` or `UPDATE` on the `relationship` table — apply
    /// the inner edge to the local DB so the frontend's outliner
    /// receives the parent-child / member_of / mentions wiring that
    /// the cloud-pull side previously dropped (issue #46). The
    /// orchestrator's apply closure dispatches on `rel.rel_type` to
    /// the appropriate `NodeService` method.
    RelationshipUpsert { rel: Box<RemoteRelationship> },
    /// Cloud `DELETE` on the `relationship` table — drop the edge
    /// locally. Carries the same triple the relationship-deleted
    /// domain event needs (from / to / rel_type) so the closure can
    /// route to `delete_parent_edge` / `delete_mention` / etc.
    /// without re-fetching cloud.
    RelationshipDelete { rel: Box<RemoteRelationship> },
}

impl RemoteChange {
    /// Bare key portion of the record id (e.g. `"abc123"` for
    /// `node:abc123`). For `Upsert`, delegates to
    /// [`RemoteNode::key`] so both call sites use the same single
    /// source of truth for non-String key variants.
    pub fn id(&self) -> String {
        match self {
            RemoteChange::Upsert { node, .. } => node.key(),
            RemoteChange::Delete { id, .. } => id.clone(),
            RemoteChange::RelationshipUpsert { rel } => rel.id_key(),
            RemoteChange::RelationshipDelete { rel } => rel.id_key(),
        }
    }

    /// Returns the cloud-side version stamp when one exists.
    ///
    /// `None` for relationship variants: the `relationship` table has
    /// no `version` column on cloud, so version-based dedupe doesn't
    /// apply. The previous shape returned `0` as a placeholder, which
    /// silently flows through any consumer that filters with
    /// `change.cloud_version() > 0` and excludes valid relationship
    /// events. Making absence explicit with `Option` forces callers
    /// to handle the no-version case at the type level. Where echo
    /// suppression is needed for relationships, the writer's
    /// probe-before-RELATE idempotency is the dedupe primitive.
    pub fn cloud_version(&self) -> Option<i64> {
        match self {
            RemoteChange::Upsert { cloud_version, .. } => Some(*cloud_version),
            RemoteChange::Delete { cloud_version, .. } => Some(*cloud_version),
            RemoteChange::RelationshipUpsert { .. } | RemoteChange::RelationshipDelete { .. } => {
                None
            }
        }
    }

    /// Server-assigned monotonic sync sequence — the cursor pull
    /// replay advances against. Only `Upsert` carries one today (the
    /// `node` table has `sync_seq`; the `relationship` table doesn't
    /// yet). `Delete` returns `None` because the replay query
    /// currently selects from `node` only — when DELETE replay lands
    /// it'll surface its own sync_seq. Negative on-wire values are
    /// dropped (None) so a corrupt row can't move the cursor
    /// backwards.
    pub fn sync_seq(&self) -> Option<u64> {
        match self {
            RemoteChange::Upsert { node, .. } => {
                if node.sync_seq < 0 {
                    None
                } else {
                    Some(node.sync_seq as u64)
                }
            }
            RemoteChange::Delete { .. }
            | RemoteChange::RelationshipUpsert { .. }
            | RemoteChange::RelationshipDelete { .. } => None,
        }
    }
}

/// Shape of the orchestrator-supplied apply callback.
///
/// Boxed Future return so the trait object stays object-safe and the
/// orchestrator can wire it in with any concrete closure type that
/// satisfies the bound.
///
/// **Lifetime note.** The boxed future borrows from `&self` (the `'_`
/// elided lifetime). [`EventProcessor`] owns the closure and `await`s
/// each future to completion inside [`EventProcessor::run`] before
/// fetching the next event, so this is safe in normal use. Callers
/// that try to spawn the future detached (e.g. `tokio::spawn(apply.
/// apply(change))`) will hit a lifetime error — by design.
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
/// `RemoteChange` calls to the apply closure. Multiplexes the
/// `node` and `relationship` streams via `tokio::select!` so a
/// single processor drains both.
pub struct EventProcessor<A: ApplyRemote> {
    stream: Stream<Vec<RemoteNode>>,
    rel_stream: Option<Stream<Vec<RemoteRelationship>>>,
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
            rel_stream: None,
            echo,
            apply,
            cancel,
        }
    }

    /// Attach a second stream for cloud `relationship` LIVE
    /// notifications. Without this, edges (parent/child, member_of,
    /// mentions) created in cloud never reach the local DB, and the
    /// frontend's hierarchy tree can't render cross-window changes
    /// (issue #46).
    pub fn with_relationship_stream(mut self, rel_stream: Stream<Vec<RemoteRelationship>>) -> Self {
        self.rel_stream = Some(rel_stream);
        self
    }

    /// Run until `cancel` fires, a `KILLED` notification arrives, or
    /// the LIVE stream terminates.
    ///
    /// **Drain semantics.** `biased` orders the `select!` so the
    /// cancel branch wins when both arms are ready; the in-flight
    /// `handle_notification` future (the one currently `await`ing)
    /// runs to completion, but notifications already buffered inside
    /// the SDK stream are not drained on cancel. If "stop now"
    /// behaviour ever needs to change to "drain then stop", the loop
    /// shape would need to change too.
    pub async fn run(mut self) {
        info!("pull event processor started");
        // Take the optional relationship stream out so the `select!`
        // can borrow it mutably without conflicting with `self.stream`.
        // If it's absent we feed an empty future that never resolves so
        // the same `select!` shape works.
        let mut rel_stream = self.rel_stream.take();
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
                            // Treat KILLED as terminal: stream may emit
                            // a stale event after, but the LIVE query
                            // is gone — let the orchestrator's
                            // resubscribe path (#14/#15) take over
                            // deterministically rather than spin on
                            // race-stragglers.
                            if matches!(notification.action, Action::Killed) {
                                info!("pull live select KILLED — stopping processor");
                                return;
                            }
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
                rel = next_optional(&mut rel_stream) => {
                    match rel {
                        Some(Ok(notification)) => {
                            if matches!(notification.action, Action::Killed) {
                                info!("pull relationship live select KILLED — relationship stream done");
                                rel_stream = None;
                                continue;
                            }
                            if let Err(e) = self.handle_rel_notification(notification).await {
                                error!(error = %e, "pull relationship handler returned an error");
                            }
                        }
                        Some(Err(e)) => {
                            warn!(error = %e, "pull relationship live select error");
                        }
                        None => {
                            info!("pull relationship live select stream ended");
                            rel_stream = None;
                        }
                    }
                }
            }
        }
    }

    /// Dispatch a relationship LIVE notification through the apply
    /// closure. Mirrors `handle_notification` but for the
    /// relationship stream. No echo gate: relationships have no
    /// `version` column on cloud, so the writer's
    /// probe-before-RELATE idempotency is the dedupe primitive
    /// (re-applying our own RELATE is a server-side no-op).
    async fn handle_rel_notification(
        &self,
        notification: surrealdb::Notification<RemoteRelationship>,
    ) -> Result<()> {
        let action = notification.action;
        let rel = notification.data;
        let change = match action {
            Action::Create | Action::Update => {
                RemoteChange::RelationshipUpsert { rel: Box::new(rel) }
            }
            Action::Delete => RemoteChange::RelationshipDelete { rel: Box::new(rel) },
            Action::Killed => {
                debug!("pull: relationship dispatch received KILLED — no-op");
                return Ok(());
            }
            Action::Error => {
                debug!("pull: relationship dispatch received Error action — no-op");
                return Ok(());
            }
        };
        debug!(
            rel_id = %change.id(),
            action = ?action,
            "pull: applying remote relationship change"
        );
        self.apply.apply(change).await
    }

    /// Process a single LIVE notification. Pulled out of `run()` so
    /// the dispatch + filter decision tree is unit-testable.
    pub async fn handle_notification(
        &self,
        notification: surrealdb::Notification<RemoteNode>,
    ) -> Result<()> {
        dispatch_notification(notification, &self.echo, &self.apply).await
    }
}

/// `Stream::next` on an `Option<Stream>` — yields the next item if a
/// stream is attached, else pends forever (so the `tokio::select!`
/// arm is harmless when the relationship stream isn't wired). The
/// pend-forever future is dropped each loop iteration; this is the
/// idiomatic way to make `select!` work with an optional branch
/// without complicating the surrounding control flow.
async fn next_optional(
    s: &mut Option<Stream<Vec<RemoteRelationship>>>,
) -> Option<surrealdb::Result<surrealdb::Notification<RemoteRelationship>>> {
    match s {
        Some(s) => s.next().await,
        None => std::future::pending().await,
    }
}

/// Dispatch a single notification: classify into a [`RemoteChange`],
/// run the L2 cloud-echo gate, and (if surviving) hand it to the apply
/// closure.
///
/// Extracted from [`EventProcessor::handle_notification`] as a free fn
/// so the dispatch decision tree (action classification, echo-gate
/// skip, apply call) can be unit-tested without a real
/// `Stream<Vec<RemoteNode>>` — the test driver only needs an
/// [`EchoGuard`] and an [`ApplyRemote`].
async fn dispatch_notification<A: ApplyRemote>(
    notification: surrealdb::Notification<RemoteNode>,
    echo: &EchoGuard,
    apply: &A,
) -> Result<()> {
    dispatch_action(notification.action, notification.data, echo, apply).await
}

/// Inner half of [`dispatch_notification`] — takes the unpacked
/// `(action, data)` pair so unit tests can drive it without
/// constructing a non-exhaustive `surrealdb::Notification`.
async fn dispatch_action<A: ApplyRemote>(
    action: Action,
    data: RemoteNode,
    echo: &EchoGuard,
    apply: &A,
) -> Result<()> {
    let change = match action {
        Action::Create | Action::Update => {
            let cloud_version = data.version;
            RemoteChange::Upsert {
                node: Box::new(data),
                cloud_version,
            }
        }
        Action::Delete => {
            let id = data.key();
            let cloud_version = data.version;
            RemoteChange::Delete { id, cloud_version }
        }
        Action::Killed => {
            // KILLED is handled at the `run()` level (treated as
            // terminal). If dispatch is called directly with a
            // KILLED action (e.g. from a unit test), no-op rather
            // than dispatching.
            debug!("pull: dispatch received KILLED — no-op");
            return Ok(());
        }
        Action::Error => {
            debug!("pull: dispatch received Error action — no-op");
            return Ok(());
        }
    };

    let id = change.id();
    // `dispatch_action` only builds node variants (`Upsert` /
    // `Delete`), both of which always carry a `cloud_version`.
    // Relationship variants flow through `handle_rel_notification`
    // and never reach this function. The unwrap_or is purely
    // defensive against a future variant addition that misses this
    // assumption.
    let cloud_version = change.cloud_version().unwrap_or(0);
    let version_u64 = cloud_version_for_echo(cloud_version, &id);

    // L2 echo gate. The cloud_written cache (populated by
    // `CloudWriter::upsert_node` / `update_node`) remembers
    // (node_id, version) for every push we sent. If this LIVE
    // notification matches one of them, it's the echo of our own
    // write — skip.
    if echo.should_skip_live_select(&id, version_u64) {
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
        action = ?action,
        "pull: applying remote change"
    );
    apply.apply(change).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pull::remote_node::RemoteNode;
    use std::sync::Mutex as StdMutex;

    fn fake_remote(key: &str, version: i64) -> RemoteNode {
        use chrono::Utc;
        RemoteNode {
            id: surrealdb_types::RecordId::new("node", key),
            node_type: "text".into(),
            content: "hello".into(),
            properties: serde_json::json!({}),
            title: None,
            lifecycle_status: "active".into(),
            access_tags: vec!["col:demo".into()],
            version,
            created_at: surrealdb_types::Datetime::from(Utc::now()),
            modified_at: surrealdb_types::Datetime::from(Utc::now()),
            sync_seq: 0,
        }
    }

    type ApplyLog = Arc<StdMutex<Vec<RemoteChange>>>;
    type ApplyFuture = std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send>>;
    type CountingApply = Box<dyn Fn(RemoteChange) -> ApplyFuture + Send + Sync + 'static>;

    /// Counting apply closure: records every dispatched change into
    /// a shared `Vec` so tests can assert on what `dispatch_action`
    /// actually forwarded (or didn't).
    fn counting_apply() -> (ApplyLog, CountingApply) {
        let log: ApplyLog = Arc::new(StdMutex::new(Vec::new()));
        let log_for_closure = log.clone();
        let apply: CountingApply = Box::new(move |change: RemoteChange| {
            let log = log_for_closure.clone();
            Box::pin(async move {
                log.lock().unwrap().push(change);
                Ok(())
            }) as ApplyFuture
        });
        (log, apply)
    }

    /// L2 echo gate filters out a (node_id, version) pair the echo
    /// guard already saw as a cloud-write. This asserts the
    /// *integration*: `dispatch_action` consults the echo guard and
    /// does NOT call the apply closure when the gate fires. Without
    /// this, our own pushes round-trip and the orchestrator
    /// double-applies — the single most load-bearing invariant in
    /// this module.
    #[tokio::test]
    async fn dispatch_skips_known_push_echo() {
        let echo = EchoGuard::new();
        echo.record_cloud_write("n1", 3);
        let (log, apply) = counting_apply();

        dispatch_action(Action::Update, fake_remote("n1", 3), &echo, &apply)
            .await
            .unwrap();

        assert!(
            log.lock().unwrap().is_empty(),
            "echo gate must skip — apply was called for an echoed push"
        );
    }

    /// Inverse: a notification for a node the echo guard has NOT seen
    /// must reach the apply closure. Together with `dispatch_skips_…`
    /// this is the regression net for the gate.
    #[tokio::test]
    async fn dispatch_forwards_genuine_remote_change() {
        let echo = EchoGuard::new();
        let (log, apply) = counting_apply();

        dispatch_action(Action::Create, fake_remote("n2", 1), &echo, &apply)
            .await
            .unwrap();

        let log = log.lock().unwrap();
        assert_eq!(log.len(), 1, "genuine event should reach apply");
        match &log[0] {
            RemoteChange::Upsert {
                node,
                cloud_version,
            } => {
                assert_eq!(node.key(), "n2");
                assert_eq!(*cloud_version, 1_i64);
            }
            other => panic!("expected Upsert, got {other:?}"),
        }
    }

    /// `Action::Delete` produces a `RemoteChange::Delete` carrying the
    /// bare key, not the prefixed thing.
    #[tokio::test]
    async fn dispatch_classifies_delete_action() {
        let echo = EchoGuard::new();
        let (log, apply) = counting_apply();

        dispatch_action(Action::Delete, fake_remote("n3", 2), &echo, &apply)
            .await
            .unwrap();

        let log = log.lock().unwrap();
        assert_eq!(log.len(), 1);
        match &log[0] {
            RemoteChange::Delete { id, cloud_version } => {
                assert_eq!(id, "n3");
                assert_eq!(*cloud_version, 2_i64);
            }
            other => panic!("expected Delete, got {other:?}"),
        }
    }

    /// `Action::Killed` is treated as a no-op at the dispatch level
    /// (the `run()` loop is what stops on KILLED).
    #[tokio::test]
    async fn dispatch_killed_is_noop() {
        let echo = EchoGuard::new();
        let (log, apply) = counting_apply();

        dispatch_action(Action::Killed, fake_remote("n4", 1), &echo, &apply)
            .await
            .unwrap();

        assert!(log.lock().unwrap().is_empty());
    }

    /// Echo guard's `should_skip_live_select` is the building block
    /// the gate test above exercises — kept as a direct unit test so
    /// a guard-side regression is localized.
    #[test]
    fn cloud_echo_gate_skips_known_push() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("n1", 3);
        assert!(guard.should_skip_live_select("n1", 3));
        assert!(!guard.should_skip_live_select("n1", 4));
        assert!(!guard.should_skip_live_select("n2", 3));
    }

    /// `RemoteChange::cloud_version()` extracts the cloud `version`
    /// for node variants (`Upsert` / `Delete`) and returns `None`
    /// for relationship variants — the `relationship` table has
    /// no `version` column, so absence is meaningful, not a default.
    #[test]
    fn remote_change_exposes_cloud_version() {
        use crate::pull::remote_relationship::RemoteRelationship;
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
        assert_eq!(upsert.cloud_version(), Some(7));
        assert_eq!(upsert.id(), "abc");

        let del = RemoteChange::Delete {
            id: "xyz".into(),
            cloud_version: 9,
        };
        assert_eq!(del.cloud_version(), Some(9));
        assert_eq!(del.id(), "xyz");

        // Relationship variants — no version column → `None`.
        let rel = RemoteRelationship {
            id: surrealdb_types::RecordId::new("relationship", "r1"),
            from: surrealdb_types::RecordId::new("node", "p"),
            out: surrealdb_types::RecordId::new("node", "c"),
            rel_type: "has_child".into(),
        };
        let rel_upsert = RemoteChange::RelationshipUpsert { rel: Box::new(rel) };
        assert_eq!(rel_upsert.cloud_version(), None);
        assert_eq!(rel_upsert.id(), "r1");
    }
}
