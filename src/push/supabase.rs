//! Supabase push-path consumer — local domain events → PostgREST writes.
//!
//! The push analogue of [`crate::pull::supabase`] (epic
//! NodeSpaceAI/nodespace-sync#88, ADR-036). Replaces the SurrealDB
//! [`super::event_consumer::EventConsumer`] for the Supabase backend: it
//! subscribes to `nodespace-core`'s [`EventEnvelope`] broadcast, filters echoes
//! (L1 origin tag + L2 version cache), resolves each node event to a
//! backend-shaped payload via an orchestrator-supplied `fetch` closure, and
//! dispatches the write through a [`PostgrestWriter`].
//!
//! ## What it deliberately does NOT do
//! - **Stamp `access_tags`.** Postgres RLS gates writes per-user server-side
//!   (the JWT carries the identity), so there is no client-side ACL stamping —
//!   the Stamped-ACL pass (`StampedNode`/`AccessTagStamper`) is dropped.
//! - **Build the row JSON.** The `fetch` closure (orchestrator-supplied) owns the
//!   Core-`Node` → cloud-row mapping so this module stays backend-shape-agnostic
//!   and trivially testable.
//! - **Resolve conflicts.** A `NotApplied` (OCC miss / silent RLS reject / absent
//!   row) is logged; the probe-and-resolve flow is the orchestrator's job (T8).
//!
//! ## Membership is owned by the atomic insert
//! A brand-new node is written through `insert_node_with_member_of`, which
//! creates the node **and** its `member_of` edge in one transaction. So a
//! separate `member_of` relationship event must NOT be pushed (it would be a
//! duplicate). Only `has_child` edges are pushed; `mentions`/custom types violate
//! the tenant schema's `relationship_type` CHECK and are skipped.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use anyhow::Result;
use nodespace_core::{DomainEvent, EventEnvelope, RelationshipEvent};
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::echo::EchoGuard;
use crate::push::cloud_writer::WriteOutcome;
use crate::push::postgrest::PostgrestWriter;

/// `source_client_id` the sync service stamps on its own local writes. A domain
/// event carrying it is an echo of our own pull-apply — skip at the L1 gate.
pub const SYNC_SERVICE_CLIENT_ID: &str = "sync-service";

/// What the orchestrator resolves a `node_id` into so the consumer can push it.
///
/// The `fetch` closure produces this from the local `NodeService`; the consumer
/// stays ignorant of how a Core `Node` becomes a cloud row.
pub struct PushNode {
    /// The cloud `nodes` row as JSON. Must carry a non-empty `id` and the
    /// `version` being written (PostgREST writes `return=minimal`, so the client
    /// `id` is the only echo key — see [`PostgrestWriter::insert_node`]).
    pub row: Value,
    /// OCC expected cloud version. `None` ⇒ first push for this node ⇒ atomic
    /// `insert_node_with_member_of`; `Some(v)` ⇒ OCC `UPDATE … WHERE version = v`.
    pub expected_cloud_version: Option<i64>,
    /// Collection the new node joins. Required when `expected_cloud_version` is
    /// `None` (a node with no `member_of` edge is RLS-invisible — an orphan).
    pub collection_id: Option<String>,
    /// Version being written — the L2 echo key and the OCC `new_version`.
    pub version: i64,
}

/// Relationship types the tenant schema's `relationship_type` CHECK accepts AND
/// that the push path is responsible for. `member_of` is excluded on purpose:
/// it is created atomically with the node (see module docs).
fn pushable_edge_row(rel: &RelationshipEvent) -> Option<Value> {
    match rel.relationship_type.as_str() {
        // has_child: in_node = parent (from_id), out_node = child (to_id) — the
        // direction the recursive RLS access walk expects.
        "has_child" => Some(json!({
            "in_node": strip_thing(&rel.from_id),
            "out_node": strip_thing(&rel.to_id),
            "relationship_type": "has_child",
        })),
        // member_of is written by the atomic node insert; mentions/custom violate
        // the schema CHECK. Both are intentionally not pushed here.
        _ => None,
    }
}

/// Core normalises node ids to the SurrealDB Thing form `node:<uuid>`; the cloud
/// `relationships` columns are bare `UUID`. Strip the table prefix.
fn strip_thing(thing: &str) -> &str {
    thing.split_once(':').map(|(_, key)| key).unwrap_or(thing)
}

/// Domain-event → PostgREST push consumer. One per running sync session.
pub struct SupabasePushConsumer<F, Fut> {
    rx: broadcast::Receiver<EventEnvelope>,
    echo: Arc<EchoGuard>,
    writer: PostgrestWriter,
    /// Acting user's access-token JWT. Every write is evaluated by Postgres RLS
    /// as this user. Held for the session; JWT refresh is the reconnect layer's
    /// job (T9), not this consumer's.
    jwt: String,
    fetch: F,
    cancel: CancellationToken,
    // `fn() -> Fut` so the consumer is Send + Sync regardless of `Fut` — `Fut` is
    // only ever a return-type witness, never stored (mirrors `EventConsumer`).
    _phantom: PhantomData<fn() -> Fut>,
}

impl<F, Fut> SupabasePushConsumer<F, Fut>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<PushNode>>> + Send,
{
    pub fn new(
        rx: broadcast::Receiver<EventEnvelope>,
        echo: Arc<EchoGuard>,
        writer: PostgrestWriter,
        jwt: impl Into<String>,
        fetch: F,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            rx,
            echo,
            writer,
            jwt: jwt.into(),
            fetch,
            cancel,
            _phantom: PhantomData,
        }
    }

    /// Run until cancelled or the broadcast sender drops. Recoverable errors are
    /// logged and the loop continues — the reconnect/reconciliation path is
    /// responsible for ensuring nothing is permanently dropped.
    pub async fn run(mut self) {
        info!("supabase push consumer started");
        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    info!("supabase push consumer: cancelled");
                    return;
                }
                event = self.rx.recv() => match event {
                    Ok(ev) => {
                        if let Err(e) = self.handle_event(ev).await {
                            error!(error = %e, "supabase push: event handler errored");
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(missed = n, "supabase push: lagged behind broadcast — relying on reconciliation sweep");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        info!("supabase push consumer: broadcast closed, stopping");
                        return;
                    }
                },
            }
        }
    }

    async fn handle_event(&self, envelope: EventEnvelope) -> Result<()> {
        let source = envelope.metadata.source_client_id.clone();
        match envelope.event {
            DomainEvent::NodeCreated { node_id, .. } | DomainEvent::NodeUpdated { node_id, .. } => {
                self.handle_node_upsert(node_id, source).await
            }
            DomainEvent::NodeDeleted { id, .. } => self.handle_node_delete(id, source).await,
            DomainEvent::RelationshipCreated { relationship }
            | DomainEvent::RelationshipUpdated { relationship } => {
                self.handle_rel_upsert(relationship, source).await
            }
            DomainEvent::RelationshipDeleted { .. } => {
                // has_child delete isn't wired on the pull apply side yet, and a
                // server-generated edge id can't be correlated back from a core
                // `relationship:<id>`. Deferred to the relationship-sync follow-up.
                debug!("supabase push: relationship delete not yet wired (follow-up)");
                Ok(())
            }
        }
    }

    async fn handle_node_upsert(&self, node_id: String, source: Option<String>) -> Result<()> {
        // L1: origin-tag check before any DB / network work.
        if EchoGuard::is_own_event(source.as_deref()) {
            debug!(node_id, "supabase push skip: L1 origin tag = sync-service");
            return Ok(());
        }

        let Some(push) = (self.fetch)(node_id.clone()).await? else {
            debug!(node_id, "supabase push skip: node gone locally");
            return Ok(());
        };

        // L2: version cache. If the version we're about to push matches a recent
        // local-write echo, we're pushing our own pull-applied write — skip.
        let v = push.version;
        if v >= 0 && self.echo.is_local_echo(&node_id, v as u64) {
            debug!(node_id, version = v, "supabase push skip: L2 local-echo");
            return Ok(());
        }

        let outcome = match push.expected_cloud_version {
            None => {
                // First push: atomic node + member_of. Without a collection the
                // node would be an RLS-invisible orphan — refuse rather than
                // write a row nobody (not even the author) can read back.
                let Some(collection) = push.collection_id.as_deref() else {
                    warn!(
                        node_id,
                        "supabase push skip: new node has no collection for atomic insert"
                    );
                    return Ok(());
                };
                self.writer
                    .insert_node_with_member_of(&self.jwt, &push.row, collection, push.version)
                    .await?
            }
            Some(expected) => {
                self.writer
                    .update_node(&self.jwt, &node_id, &push.row, expected, push.version)
                    .await?
            }
        };

        match outcome {
            WriteOutcome::Applied { cloud_version } => {
                debug!(node_id, cloud_version, "supabase push: applied")
            }
            WriteOutcome::NotApplied => warn!(
                node_id,
                expected = ?push.expected_cloud_version,
                "supabase push: 0 rows (OCC miss / RLS reject / absent) — orchestrator probe is T8"
            ),
        }
        Ok(())
    }

    async fn handle_node_delete(&self, node_id: String, source: Option<String>) -> Result<()> {
        if EchoGuard::is_own_event(source.as_deref()) {
            debug!(
                node_id,
                "supabase push skip delete: L1 origin tag = sync-service"
            );
            return Ok(());
        }
        // Delete-wins (ADR-026) — no OCC guard. Re-deleting an absent row is a
        // benign NotApplied.
        match self.writer.delete_node(&self.jwt, &node_id).await? {
            WriteOutcome::Applied { .. } => debug!(node_id, "supabase push: deleted"),
            WriteOutcome::NotApplied => {
                debug!(node_id, "supabase push delete: absent / RLS-rejected")
            }
        }
        Ok(())
    }

    async fn handle_rel_upsert(
        &self,
        rel: RelationshipEvent,
        source: Option<String>,
    ) -> Result<()> {
        if EchoGuard::is_own_event(source.as_deref()) {
            debug!(rel_id = %rel.id, "supabase push skip rel: L1 origin tag = sync-service");
            return Ok(());
        }
        let Some(edge) = pushable_edge_row(&rel) else {
            debug!(rel_id = %rel.id, rel_type = %rel.relationship_type, "supabase push: edge type not pushed (member_of is atomic; mentions/custom unsupported)");
            return Ok(());
        };
        // No client `id`: the schema default `gen_random_uuid()` assigns it. No
        // L2 echo key for edges (no version column); the pull side re-applies via
        // a sync-tagged NodeService so the L1 origin gate breaks the loop.
        match self.writer.insert_relationship(&self.jwt, &edge).await? {
            WriteOutcome::Applied { .. } => {
                debug!(rel_id = %rel.id, "supabase push: has_child edge applied")
            }
            WriteOutcome::NotApplied => {
                warn!(rel_id = %rel.id, "supabase push: has_child edge RLS-rejected")
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rel(id: &str, from: &str, to: &str, ty: &str) -> RelationshipEvent {
        RelationshipEvent {
            id: id.into(),
            from_id: from.into(),
            to_id: to.into(),
            relationship_type: ty.into(),
            properties: json!({}),
        }
    }

    #[test]
    fn strips_node_thing_prefix() {
        assert_eq!(strip_thing("node:abc-123"), "abc-123");
        assert_eq!(strip_thing("abc-123"), "abc-123"); // already bare
        assert_eq!(strip_thing("relationship:r1"), "r1");
    }

    #[test]
    fn has_child_maps_parent_in_child_out() {
        let edge = pushable_edge_row(&rel(
            "relationship:r1",
            "node:parent",
            "node:child",
            "has_child",
        ))
        .expect("has_child is pushable");
        assert_eq!(edge["in_node"], "parent");
        assert_eq!(edge["out_node"], "child");
        assert_eq!(edge["relationship_type"], "has_child");
        // Server assigns the id — we must not send one.
        assert!(edge.get("id").is_none());
    }

    #[test]
    fn member_of_and_mentions_are_not_pushed() {
        // member_of is written atomically with the node; mentions/custom violate
        // the tenant schema CHECK. Both yield None.
        assert!(pushable_edge_row(&rel("r", "node:a", "node:b", "member_of")).is_none());
        assert!(pushable_edge_row(&rel("r", "node:a", "node:b", "mentions")).is_none());
        assert!(pushable_edge_row(&rel("r", "node:a", "node:b", "custom_type")).is_none());
    }

    /// The L1/L2 gate semantics the consumer relies on — kept here so a
    /// regression in the shared [`EchoGuard`] surfaces against the push path's
    /// expectations (mirrors `event_consumer`'s gate tests).
    #[test]
    fn echo_gates_behave() {
        assert!(EchoGuard::is_own_event(Some(SYNC_SERVICE_CLIENT_ID)));
        assert!(!EchoGuard::is_own_event(Some("desktop-ui")));
        assert!(!EchoGuard::is_own_event(None));

        let guard = EchoGuard::new();
        guard.record_local_write("n1", 4);
        assert!(guard.is_local_echo("n1", 4));
        assert!(!guard.is_local_echo("n1", 5));
    }
}
