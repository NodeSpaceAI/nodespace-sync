//! Supabase push-path consumer — local domain events → PostgREST writes.
//!
//! The push analogue of [`crate::pull::supabase`] (ADR-036).
//! Replaces the SurrealDB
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

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use nodespace_core::{DomainEvent, EventEnvelope, RelationshipEvent};
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, watch, Mutex, Notify};

use crate::error::NodeSyncState;
use crate::state::{SyncStateManager, TypedEdge, TypedEdgeState};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::built_in_policy::{BuiltInGate, Verdict as BuiltInVerdict};
use crate::chat_policy::Subject;
use crate::conflict::{CloudTimeCache, ConflictResolver, NodeVersionInfo, ResolutionOutcome};
use crate::conflict_handling::{ConflictHandling, LocalAction};
use crate::conflict_journal::{ConflictCause, SupersededEdit};
use crate::echo::{cloud_version_for_echo, EchoGuard};
use crate::merge::{ContentMerge, StructuralVerdict};
use crate::push::postgrest::{
    BuiltInNotClassified, BuiltInWithheld, ChatAwaitingTypedWorkspace, ChatNotClassified,
    ChatWithheld, CloudNodeProbe, EdgeAnswer, FkViolation, InsertNodeOutcome, MemberPermission,
    PostgrestWriter, WriteOutcome, COL_IN_NODE, COL_OUT_NODE,
};

/// Build the [`NodeVersionInfo`] the [`ConflictResolver`] needs for one side.
///
/// `modified_at` is the true-LWW tie-break key and `parent_id` drives
/// structural-conflict detection — both are real values threaded from the
/// local node (push side) and the cloud probe (`probe_node`). For the cloud side,
/// callers should prefer a [`CloudTimeCache`] hit (the Postgres commit timestamp,
/// immune to the writer's own clock skew) and only fall back to the
/// replicated `modified_at` column when no Realtime event has been observed for
/// the node yet. `is_deleted` is the caller's flag; a cloud hard-delete surfaces
/// as a `probe_node` `None`, handled before this is called.
fn conflict_info(
    id: &str,
    version: i64,
    modified_at: DateTime<Utc>,
    is_deleted: bool,
    parent_id: Option<String>,
) -> NodeVersionInfo {
    NodeVersionInfo {
        node_id: id.to_string(),
        version: cloud_version_for_echo(version, id),
        modified_at,
        is_deleted,
        parent_id,
    }
}

/// The authoritative cloud time for the LWW tie-break: a [`CloudTimeCache`]
/// hit (the Postgres commit timestamp, server-assigned and therefore immune to
/// either writer's own clock skew) wins over `fallback_modified_at` — the
/// replicated `modified_at` probed from the row, i.e. the writer's own local
/// clock at push time. The fallback is used only when no Realtime event has
/// been observed for this node yet (e.g. immediately after a fresh reconnect,
/// before its first commit-timestamped event arrives). See ADR-026 amendment
/// for the residual-skew rationale.
fn authoritative_cloud_time(
    cache: &CloudTimeCache,
    node_id: &str,
    cloud_version: i64,
    fallback_modified_at: DateTime<Utc>,
) -> DateTime<Utc> {
    cache
        .get_for_version(node_id, cloud_version)
        .unwrap_or(fallback_modified_at)
}

/// The losing local edit as the conflict journal records it, read from the row the
/// push was about to write. `base` is the OCC version the write was based on.
fn losing_edit(
    id: &str,
    cause: ConflictCause,
    push: &PushNode,
    base: Option<i64>,
) -> SupersededEdit {
    SupersededEdit::new(id, cause)
        .losing(
            push.row
                .get("content")
                .and_then(Value::as_str)
                .map(str::to_owned),
            push.row.get("properties").cloned(),
            Some(push.local_modified_at),
        )
        .base(base)
}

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
    /// Local `modified_at` — the true-LWW tie-break key when a push hits an OCC
    /// conflict. Compared against the cloud row's `modified_at`.
    pub local_modified_at: DateTime<Utc>,
    /// Local parent (its `has_child` parent), for structural-conflict detection
    /// AND, on a resolved structural win, the move repair below. See
    /// [`LocalParent`] for why this is not a bare `Option<String>`.
    pub local_parent_id: LocalParent,
    /// The sibling `order` stored on this device for the link to the local parent
    /// (`None` for a root, or when the store does not say). A first push of a node under
    /// a parent sends it with the link, which goes in with the node.
    pub local_parent_order: Option<f64>,
    /// The local parent `has_child` edge's own `modified_at` (`None` for a root or an
    /// unreadable edge). Together with the cloud edge's `created_at` it decides which
    /// side's move is newer; the node's own time cannot, it also moves with every text
    /// edit. See [`crate::merge::structural_verdict`].
    pub local_parent_edge_modified_at: Option<DateTime<Utc>>,
}

/// The outcome of resolving a node's local parent, as seen by the push path.
///
/// A bare `Option<String>` cannot tell "this node genuinely has no parent" (a
/// root) apart from "the local lookup itself failed" (store contention, a
/// transient SQLite error — anything non-fatal) — `Option::flatten()`ing a
/// `Result<Option<Node>, _>` collapses both to `None`.
///
/// That ambiguity is tolerable for the LWW *conflict comparison*
/// ([`conflict_info`]): a spurious `None` only shifts the classification from
/// `ContentOnly` to `StructuralAndContent`, which `resolve` treats identically,
/// so the outcome is unchanged. It is NOT tolerable for
/// [`repush_parent_move`]: reading a failed lookup as "this node is now a
/// root" deletes the node's real cloud parent edge on nothing more than a
/// transient local read failure, orphaning it for every peer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalParent {
    /// The node genuinely has no local parent (a root).
    Root,
    /// The node's local `has_child` parent id.
    Under(String),
    /// The local lookup failed. Neither "root" nor a parent id is known — the
    /// push logic must not guess either way.
    Unknown,
}

impl LocalParent {
    /// Build from a `NodeService::get_parent` result: `Ok(Some(parent))` →
    /// [`LocalParent::Under`], `Ok(None)` → [`LocalParent::Root`], `Err(_)` →
    /// [`LocalParent::Unknown`] (the failure is not folded into "root").
    pub fn from_lookup<E>(result: Result<Option<String>, E>) -> Self {
        match result {
            Ok(Some(id)) => LocalParent::Under(id),
            Ok(None) => LocalParent::Root,
            Err(_) => LocalParent::Unknown,
        }
    }

    /// Degrade to a comparison-only `Option`, where `Unknown` folds into
    /// `None`. Safe only for the conflict *comparison* — see the type docs —
    /// never for deciding whether to delete a cloud edge.
    fn for_comparison(&self) -> Option<String> {
        match self {
            LocalParent::Under(id) => Some(id.clone()),
            LocalParent::Root | LocalParent::Unknown => None,
        }
    }
}

/// Fixed namespace for deriving deterministic relationship-edge ids (UUIDv5).
/// Random/arbitrary — only its stability matters.
const EDGE_ID_NAMESPACE: uuid::Uuid =
    uuid::Uuid::from_u128(0x6e6f_6465_7370_6163_655f_7265_6c5f_7635);

/// Deterministic edge id = UUIDv5(namespace, "in:out:type"). Idempotency without
/// a schema UNIQUE constraint: the same logical edge always maps to the same PK,
/// so a re-push / retry / lag-replay collides on the primary key (handled as a
/// no-op by [`PostgrestWriter::insert_relationship`]) instead of inserting a
/// duplicate row.
///
/// This id is the **canonical key for the edge in both directions**: when
/// relationship deletes are wired (the follow-up), the `DELETE ?id=eq.<id>`
/// MUST recompute `edge_id(in, out, type)` with the identical inputs, or it won't
/// find the row to remove.
pub fn edge_id(in_node: &str, out_node: &str, relationship_type: &str) -> String {
    let name = format!("{in_node}:{out_node}:{relationship_type}");
    uuid::Uuid::new_v5(&EDGE_ID_NAMESPACE, name.as_bytes()).to_string()
}

/// Relationship types the tenant schema's `relationship_type` CHECK accepts AND
/// that the push path is responsible for (`has_child` and `mentions`). `member_of` is excluded on purpose:
/// it is created atomically with the node (see module docs).
fn pushable_edge_row(rel: &RelationshipEvent) -> Option<Value> {
    match rel.relationship_type.as_str() {
        // has_child: in_node = parent (from_id), out_node = child (to_id) — the
        // direction the recursive RLS access walk expects. The id is derived
        // deterministically so re-pushes are idempotent.
        "has_child" => {
            // TEXT id columns round-trip natively — symbolic endpoints (date-page
            // parent `2026-06-08`, core-schema slugs) sit in `in_node`/`out_node`
            // verbatim, no mapping layer (ADR-037). The edge `id` is still a
            // deterministic UUIDv5 of the endpoints (relationships.id stays UUID),
            // so both daemons derive the same edge id and converge.
            let in_node = strip_thing(&rel.from_id).to_string();
            let out_node = strip_thing(&rel.to_id).to_string();
            // Carry the sibling `order` (fractional index) so the receiver can place
            // the child in the same position instead of appending at the end (S2).
            // The core event's properties hold `{"order": <f64>}` for
            // has_child; project just that key so unrelated fields don't leak into
            // the cloud row. Absent order (legacy/edge cases) → empty object, and the
            // pull side falls back to append-at-end.
            let props = match rel.properties.get("order") {
                Some(order) => json!({ "order": order }),
                None => json!({}),
            };
            Some(json!({
                "id": edge_id(&in_node, &out_node, "has_child"),
                "in_node": in_node,
                "out_node": out_node,
                "relationship_type": "has_child",
                "properties": props,
            }))
        }
        // mentions: in_node = the note whose text holds the marker (core's `from_id`),
        // out_node = the node it names (`to_id`), no properties. The deterministic id
        // makes a repeated push an idempotent upsert and lets a delete name the row.
        "mentions" => {
            let in_node = strip_thing(&rel.from_id).to_string();
            let out_node = strip_thing(&rel.to_id).to_string();
            Some(json!({
                "id": edge_id(&in_node, &out_node, "mentions"),
                "in_node": in_node,
                "out_node": out_node,
                "relationship_type": "mentions",
                "properties": json!({}),
            }))
        }
        // member_of never reaches here — it is intercepted in `handle_rel_upsert`
        // and routed through `ensure_member_of` (secondary memberships need their
        // own edge; the primary rides the atomic node insert). A custom type
        // violates the schema CHECK, so it does not become a generic edge row.
        _ => None,
    }
}

/// Put the writing device's name on a `has_child` edge row's `properties`
/// (`properties.origin`). No name: the row is left as it is.
pub fn stamp_edge_origin(edge: &mut Value, origin: Option<&str>) {
    let Some(origin) = origin else {
        return;
    };
    if let Some(props) = edge.get_mut("properties").and_then(Value::as_object_mut) {
        props.insert(
            crate::push::postgrest::EDGE_ORIGIN_KEY.to_string(),
            Value::String(origin.to_string()),
        );
    }
}

/// Does this domain event concern the settings node or its `has_role` edge?
/// Those never leave the device (ADR-083 §2), so no push handler sees them.
pub fn touches_device_local_state(event: &DomainEvent) -> bool {
    use crate::device_local::{is_device_local_edge, is_settings_node};
    match event {
        DomainEvent::NodeCreated { node_id, .. } | DomainEvent::NodeUpdated { node_id, .. } => {
            is_settings_node(strip_thing(node_id))
        }
        DomainEvent::NodeDeleted { id, .. } => is_settings_node(strip_thing(id)),
        DomainEvent::RelationshipCreated { relationship }
        | DomainEvent::RelationshipUpdated { relationship } => is_device_local_edge(
            strip_thing(&relationship.from_id),
            strip_thing(&relationship.to_id),
            &relationship.relationship_type,
        ),
        DomainEvent::RelationshipDeleted {
            from_id,
            to_id,
            relationship_type,
            ..
        } => is_device_local_edge(strip_thing(from_id), strip_thing(to_id), relationship_type),
        DomainEvent::BackgroundImportFailed { .. } => false,
    }
}

/// Does this domain event concern the node `id`, as the node itself or as an
/// endpoint of an edge? Used to keep a member's local seeded person off the wire.
fn event_mentions_node(event: &DomainEvent, id: &str) -> bool {
    match event {
        DomainEvent::NodeCreated { node_id, .. } | DomainEvent::NodeUpdated { node_id, .. } => {
            strip_thing(node_id) == id
        }
        DomainEvent::NodeDeleted { id: deleted, .. } => strip_thing(deleted) == id,
        DomainEvent::RelationshipCreated { relationship }
        | DomainEvent::RelationshipUpdated { relationship } => {
            strip_thing(&relationship.from_id) == id || strip_thing(&relationship.to_id) == id
        }
        DomainEvent::RelationshipDeleted { from_id, to_id, .. } => {
            strip_thing(from_id) == id || strip_thing(to_id) == id
        }
        DomainEvent::BackgroundImportFailed { .. } => false,
    }
}

/// Core normalises node ids to the SurrealDB Thing form `node:<uuid>`; the cloud
/// `relationships` columns are bare `UUID`. Strip the table prefix.
fn strip_thing(thing: &str) -> &str {
    thing.split_once(':').map(|(_, key)| key).unwrap_or(thing)
}

/// Which endpoint of a relationship insert a `23503` FK body implicates.
/// Postgres names the violated column in both the constraint name
/// (`relationships_in_node_fkey`) and the detail (`Key (in_node)=(…)`). `None`
/// when the body names neither column — the caller gives up rather than guess.
/// Matches on the shared [`COL_IN_NODE`]/[`COL_OUT_NODE`] consts so a schema
/// column rename can't silently disable the endpoint detection.
fn missing_edge_endpoint<'a>(body: &str, in_node: &'a str, out_node: &'a str) -> Option<&'a str> {
    if body.contains(COL_IN_NODE) {
        Some(in_node)
    } else if body.contains(COL_OUT_NODE) {
        Some(out_node)
    } else {
        None
    }
}

/// The version an OCC update keyed on `expected` writes: the local version, as long as
/// it moves the cloud row on. The two counters run apart once this device's edit won a
/// conflict (the rebase wrote one past the cloud's version, the local row kept its
/// own), and an update that left the cloud version where it was would read as no
/// change to every other device.
fn next_cloud_version(local_version: i64, expected: i64) -> i64 {
    local_version.max(expected.saturating_add(1))
}

/// Record a successful live push in sync state so the connect-heal sweep's
/// `find_unsynced_nodes` skips this node. In-memory only — no per-push file write
/// (that would defeat the optimization); the existing save points (cursor advance,
/// etc.) persist it opportunistically. A negative `cloud_version` (never expected
/// on `Applied`) and a `None` state handle are both no-ops.
///
/// Accepted crash-path trade-off: because the mark lives in memory until the next
/// save point, a crash in that window loses it and the following reconnect re-probes
/// those nodes. Each re-probe is idempotent (an already-present node's INSERT hits a
/// benign unique-violation and its UPDATE OCC-matches), so this is a bounded
/// performance regression on the crash path, NOT a correctness bug — the absence of a
/// per-push fsync is deliberate.
async fn record_pushed(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    node_id: &str,
    cloud_version: i64,
    local_version: i64,
    row: &Value,
) {
    if cloud_version < 0 {
        return;
    }
    if let Some(state) = state {
        let mut st = state.lock().await;
        // A push of a note the cloud already held is an EDIT; the first push of a note
        // created here is not (see `SyncStateManager::record_pushed_edit`).
        let was_synced = st
            .get_node_state(node_id)
            .is_some_and(|n| n.last_synced_cloud_version > 0);
        // ... and only when the TEXT changed: a push of a checkbox or an archive leaves
        // nothing a delete elsewhere could take that the cloud did not already hold.
        let text_changed = crate::merge::fingerprint_of_row(row)
            .is_none_or(|fp| st.text_differs_from_synced(node_id, &fp));
        // The sweep mark is the lower of the two counters, as for a pull or a sweep push:
        // after a won conflict the cloud sits above the local counter, and a mark at the
        // cloud's number would hide this device's next edits from the sweep until the
        // local counter caught up. The cloud's own number is kept beside the content
        // below (`synced_cloud_version`), which is what the next live write is keyed on.
        st.mark_synced(
            node_id,
            crate::pull::supabase::synced_mark_version(
                local_version.max(0) as u64,
                cloud_version as u64,
            ),
        );
        // The cloud now holds this row's content: the base the field-wise merge
        // compares both sides against from here on.
        if let Some(fingerprint) = crate::merge::fingerprint_of_row(row) {
            st.record_synced_content(node_id, fingerprint.clone(), cloud_version as u64);
            // Keep the pushed text on this device (#793): a delete by a device that never
            // saw it must not take it silently.
            if was_synced && text_changed {
                if let Some(content) = row.get("content").and_then(Value::as_str) {
                    st.record_pushed_edit(node_id, content, &fingerprint, cloud_version as u64);
                }
            }
        }
        // The local snapshot that was pushed, in local version space (the cloud
        // number above runs on its own counter).
        st.confirm_local(node_id, local_version.max(0) as u64);
        // The acknowledgement reaches the disk now (a small WAL commit, no fsync, no
        // state-file rewrite): a crash right after must not leave a pushed note
        // looking never-synced to the removal journal.
        if let Err(e) = st.flush_node_marks() {
            tracing::warn!(node_id, error = %e, "push: could not persist the sync mark");
        }
    }
}

/// Remember that the `member_of(collection -> member)` edge is in the cloud, as the
/// base the connect-time reconcile judges a removal against. Held in memory and
/// written with the next state save.
async fn record_member_of(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    collection: &str,
    member: &str,
) {
    if let Some(state) = state {
        state.lock().await.record_edge_endpoints(
            &crate::push::postgrest::member_of_edge_id(collection, member),
            collection,
            member,
        );
    }
}

/// What delivering one typed edge came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedDelivery {
    /// The workspace holds it now.
    Delivered,
    /// Not delivered and not final, with a reason a retry soon can change (an endpoint is
    /// not in the workspace yet): recorded as owed, and the retry timer should hear of it.
    OwedSoon,
    /// Not delivered and not final, with no reason a retry soon changes (the workspace is
    /// not upgraded): recorded as owed, offered again by the sweep.
    Owed,
    /// The workspace's final refusal: recorded and shown, never retried.
    Refused,
    /// Never sent, on purpose (an AI chat's or a built-in item's edge).
    Withheld,
}

/// Are both nodes recorded as held by the cloud (pushed by this device or pulled)?
async fn both_nodes_in_cloud(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    a: &str,
    b: &str,
) -> bool {
    let Some(state) = state else {
        return false;
    };
    let st = state.lock().await;
    [a, b].into_iter().all(|id| {
        st.get_node_state(id)
            .is_some_and(|n| n.last_synced_cloud_version > 0)
    })
}

/// Deliver one typed edge: an upsert of the deterministic row with its properties, sent
/// only to a workspace at [`crate::typed_wire::EDGE_LEVEL`]. The outcome is recorded
/// durably: delivered (the base a later removal is judged against), owed (an endpoint not
/// in the cloud yet, a workspace not upgraded, offline: the sweep offers it again), or
/// refused (the workspace's final answer: shown to the person, never retried). A fault
/// (offline, a 5xx) is returned after the edge is recorded as owed.
pub async fn deliver_typed_edge(
    writer: &PostgrestWriter,
    jwt: &str,
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    in_node: &str,
    out_node: &str,
    kind: &str,
    properties: &Value,
) -> Result<TypedDelivery> {
    // A schema node never reaches the workspace, so an edge to one is not owed for ever.
    if writer.touches_schema_node(in_node, out_node).await {
        return Ok(TypedDelivery::Withheld);
    }
    let edge = crate::typed_edges::edge_row(in_node, out_node, kind, properties);
    let record = |s: TypedEdgeState| TypedEdge::new(in_node, out_node, kind, s);
    match writer.upsert_typed_edge(jwt, &edge).await {
        Ok(WriteOutcome::Applied { cloud_version }) => {
            debug!(kind, "supabase push: typed edge applied");
            set_typed_edge(
                state,
                record(TypedEdgeState::Synced).with_seq(cloud_version),
            )
            .await;
            Ok(TypedDelivery::Delivered)
        }
        // The cloud checks access before the foreign key, so a refusal says nothing until
        // both nodes are known to be there.
        Ok(WriteOutcome::NotApplied) => {
            if both_nodes_in_cloud(state, in_node, out_node).await {
                warn!(kind, "supabase push: typed edge refused by the workspace");
                set_typed_edge(
                    state,
                    TypedEdge::refused(in_node, out_node, kind, REFUSED_BY_ACCESS),
                )
                .await;
                Ok(TypedDelivery::Refused)
            } else {
                set_typed_edge(state, record(TypedEdgeState::Owed)).await;
                Ok(TypedDelivery::OwedSoon)
            }
        }
        Err(e) => match crate::push::postgrest::typed_edge_answer(&e) {
            Some(EdgeAnswer::Withheld) => Ok(TypedDelivery::Withheld),
            Some(EdgeAnswer::Refused(reason)) => {
                warn!(kind, %reason, "supabase push: typed edge refused by the workspace");
                set_typed_edge(state, TypedEdge::refused(in_node, out_node, kind, &reason)).await;
                Ok(TypedDelivery::Refused)
            }
            Some(EdgeAnswer::Held) => {
                debug!(
                    kind,
                    "supabase push: typed edge held — an endpoint is not in the cloud yet"
                );
                set_typed_edge(state, record(TypedEdgeState::Owed)).await;
                Ok(TypedDelivery::OwedSoon)
            }
            Some(EdgeAnswer::NotUpgraded) => {
                debug!(kind, "supabase push: typed edge owed — the workspace is not at the level that takes it");
                set_typed_edge(state, record(TypedEdgeState::Owed)).await;
                Ok(TypedDelivery::Owed)
            }
            None => {
                set_typed_edge(state, record(TypedEdgeState::Owed)).await;
                Err(e)
            }
        },
    }
}

/// What delivering the removal of one typed edge came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedRemoval {
    /// The workspace deleted the row.
    Removed,
    /// The workspace has no such row (or this person cannot read it): nothing is owed.
    Gone,
    /// The workspace still holds the row and refused the delete (its access check):
    /// recorded and shown, never retried. The workspace's decision stands: the row is still
    /// there, so a pull that carries it again brings the edge back here (a row whose
    /// `sync_seq` has not changed is not pulled again, so it may stay gone here until it does).
    Refused,
    /// Not delivered and not final (the workspace is not upgraded, an endpoint question):
    /// recorded as owed, sent again by the sweep.
    Owed,
    /// The edge exists here again: the person put it back while the delete was being
    /// delivered. Nothing is recorded (the live create pushes it), least of all a refusal.
    ReAdded,
    /// Never sent, on purpose (an AI chat's, a built-in item's or a schema node's edge).
    Withheld,
}

/// Take a typed edge out of the workspace. Zero rows deleted is read twice over: the row is
/// asked for by id, because "already gone" and "the delete was refused" look the same to the
/// delete and are not the same to the person. A fault (offline, a 5xx, the read failing) is
/// returned after the removal is recorded as owed.
pub async fn deliver_typed_removal(
    writer: &PostgrestWriter,
    jwt: &str,
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    in_node: &str,
    out_node: &str,
    kind: &str,
) -> Result<TypedRemoval> {
    let id = edge_id(in_node, out_node, kind);
    let owed = || TypedEdge::new(in_node, out_node, kind, TypedEdgeState::RemovalOwed);
    if writer.touches_schema_node(in_node, out_node).await {
        forget_typed_edge(state, &id).await;
        return Ok(TypedRemoval::Withheld);
    }
    match writer.delete_typed_edge(jwt, in_node, out_node, kind).await {
        Ok(WriteOutcome::Applied { .. }) => {
            debug!(kind, "supabase push: typed edge deleted");
            forget_typed_edge(state, &id).await;
            Ok(TypedRemoval::Removed)
        }
        Ok(WriteOutcome::NotApplied) => match writer
            .typed_edge_present(jwt, in_node, out_node, kind)
            .await
        {
            // The edge was put back between the delete and the read: the row the read found is
            // the new one, not a refusal.
            Ok(true) if writer.local_edge_exists(in_node, out_node, kind).await == Some(true) => {
                Ok(TypedRemoval::ReAdded)
            }
            Ok(true) => {
                warn!(
                    kind,
                    "supabase push: the workspace refused the removal of a typed edge"
                );
                set_typed_edge(
                    state,
                    TypedEdge::refused(in_node, out_node, kind, crate::state::REMOVAL_REFUSAL),
                )
                .await;
                Ok(TypedRemoval::Refused)
            }
            Ok(false) => {
                forget_typed_edge(state, &id).await;
                Ok(TypedRemoval::Gone)
            }
            Err(e) => {
                set_typed_edge(state, owed()).await;
                Err(e)
            }
        },
        Err(e) => match crate::push::postgrest::typed_edge_answer(&e) {
            Some(EdgeAnswer::Withheld) => {
                forget_typed_edge(state, &id).await;
                Ok(TypedRemoval::Withheld)
            }
            Some(EdgeAnswer::Refused(_)) => {
                forget_typed_edge(state, &id).await;
                Ok(TypedRemoval::Gone)
            }
            Some(EdgeAnswer::Held | EdgeAnswer::NotUpgraded) => {
                set_typed_edge(state, owed()).await;
                Ok(TypedRemoval::Owed)
            }
            None => {
                set_typed_edge(state, owed()).await;
                Err(e)
            }
        },
    }
}

/// Remember that the `mentions` edge `source -> target` is in the cloud: the base the
/// mention sweep judges a local removal against, and what resolves a delete that
/// carries only the edge id. Held in memory and written with the next state save.
pub async fn record_mention_edge(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    source: &str,
    target: &str,
) {
    if let Some(state) = state {
        state.lock().await.record_edge_endpoints(
            &edge_id(source, target, "mentions"),
            source,
            target,
        );
    }
}

/// The text recorded for an edge the workspace's access check refused.
pub const REFUSED_BY_ACCESS: &str = crate::state::ACCESS_REFUSAL;

/// Record the state of a typed edge durably (written with the state's next save).
pub async fn set_typed_edge(state: &Option<Arc<Mutex<SyncStateManager>>>, edge: TypedEdge) {
    if let Some(state) = state {
        state.lock().await.set_typed_edge(&edge);
    }
}

/// Forget the record of the typed edge `id`.
pub async fn forget_typed_edge(state: &Option<Arc<Mutex<SyncStateManager>>>, id: &str) {
    if let Some(state) = state {
        state.lock().await.forget_typed_edge(id);
    }
}

/// The mention edge `id` is no longer in the cloud: stop recording it.
pub async fn forget_mention_edge(state: &Option<Arc<Mutex<SyncStateManager>>>, id: &str) {
    if let Some(state) = state {
        state.lock().await.forget_edge_endpoints(id);
    }
}

/// A removal made here is owed to the cloud: remember it durably until it is sent.
async fn owe_member_removal(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    collection: &str,
    member: &str,
) {
    if let Some(state) = state {
        let mut st = state.lock().await;
        st.mark_pending_member_removal(collection, member);
        if let Err(e) = st.save() {
            tracing::warn!(collection, member, error = %e, "push: could not persist the owed membership removal");
        }
    }
}

/// A change of `child`'s parent edge (a move, an un-nesting, a new child) could not be
/// sent: owe it durably. The push sweep compares node versions, and the node row of a
/// move may already be acknowledged, so without this record nothing would offer the note
/// to the cloud again (see [`crate::error::NodeSyncState::pending_move`]).
async fn owe_parent_edge(state: &Option<Arc<Mutex<SyncStateManager>>>, child: &str) {
    if let Some(state) = state {
        let mut st = state.lock().await;
        st.mark_pending_move(child);
        if let Err(e) = st.flush_owed_edge() {
            tracing::warn!(child, error = %e, "push: could not persist the owed parent edge change");
        }
    }
}

/// A refusal by the chat policy is final, not a failure to send: nothing is owed, and a
/// record left from before the policy refused it is cleared, so the sweep does not keep
/// offering a chat's edge to a shared parent.
async fn owe_parent_edge_unless_refused(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    child: &str,
    error: &anyhow::Error,
) {
    if error.downcast_ref::<ChatWithheld>().is_some() {
        if let Some(state) = state {
            let mut st = state.lock().await;
            if st.has_pending_move(child) {
                st.clear_pending_moves([&child.to_string()]);
                if let Err(e) = st.flush_owed_edge() {
                    tracing::warn!(child, error = %e, "push: could not persist the cleared parent edge change");
                }
            }
        }
        return;
    }
    owe_parent_edge(state, child).await;
}

/// The owed removal is settled (sent, already gone, or refused) or no longer true (the
/// note went back into the collection): drop it and the edge's base entry.
async fn settle_member_removal(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    collection: &str,
    member: &str,
) {
    if let Some(state) = state {
        let mut st = state.lock().await;
        st.clear_pending_member_removal(collection, member);
        st.forget_edge_endpoints(&crate::push::postgrest::member_of_edge_id(
            collection, member,
        ));
        if let Err(e) = st.save() {
            tracing::warn!(collection, member, error = %e, "push: could not persist the settled membership removal");
        }
    }
}

/// The database refused a removal from a collection (a restricted collection the person
/// may not change): the cloud edge stands, and the next pull puts the membership back.
/// Tell the person, as a refused edit is told: a notice, and a record in the local
/// journal (the Saved copies list), whose text is the note.
///
/// A delete that removed nothing is also what an edge that is already gone looks like, so
/// the cloud is asked whether the edge is still there; only a standing edge is a refusal.
/// A failed read says nothing and tells nothing. `conflicts` is `None` for a session
/// without a journal.
pub async fn report_refused_removal(
    conflicts: Option<&ConflictHandling>,
    writer: &PostgrestWriter,
    jwt: &str,
    member: &str,
    collection: &str,
    note_text: Option<String>,
) {
    let Some(conflicts) = conflicts else {
        return;
    };
    let pair = (member.to_string(), collection.to_string());
    match writer
        .member_of_edges_present(jwt, std::slice::from_ref(&pair))
        .await
    {
        Ok(present) if present.contains(&pair) => {
            warn!(
                member,
                collection,
                "member_of removal refused by the database: the note stays in the collection"
            );
            let edit = SupersededEdit::new(member, ConflictCause::Rls).losing(
                note_text,
                Some(json!({ "removed_from_collection": collection })),
                None,
            );
            let _ = conflicts.journal().record(&edit);
        }
        Ok(_) => {}
        Err(e) => {
            debug!(member, collection, error = %e, "refused removal: could not read whether the edge stands, nothing reported")
        }
    }
}

/// The cloud holds the snapshot at `local_version` although the sweep mark is
/// withheld on purpose (a parent-edge move did not finish): remember that, durably.
async fn record_confirmed_only(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    node_id: &str,
    local_version: i64,
) {
    if let Some(state) = state {
        let mut st = state.lock().await;
        st.confirm_local(node_id, local_version.max(0) as u64);
        if let Err(e) = st.flush_node_marks() {
            tracing::warn!(node_id, error = %e, "push: could not persist the confirmed version");
        }
    }
}

/// Re-issue every cloud delete parked by a failed push, and clear the ones that
/// land. Returns how many entries the outbox shed.
///
/// This is the ONLY backstop a local delete has. The reconciliation sweep enumerates
/// the LOCAL node snapshot, so a node deleted locally is structurally invisible to
/// it — a delete dropped on a transient fault would otherwise never be re-sent, the
/// cloud row would stay live for every peer, and the next foreign edit to it would
/// re-create the node on the device that deleted it.
///
/// The outbox is sent parent first ([`SyncStateManager::parent_first`]). Both `Applied`
/// (tombstoned) and `NotApplied` (already absent, or RLS-rejected and therefore never ours
/// to remove) clear the entry — neither can be improved on by retrying — except a comment
/// or reply refused before its parent's delete landed ([`judge_refused_delete`]): it is
/// sent again after the rest of the drain, and when its parent's delete is still owed
/// after that it stays in the outbox, behind it. A transport fault stops the drain rather than working through the rest:
/// these faults are overwhelmingly connectivity, and marching a long queue into the
/// same timeout would stall the caller for one dead round-trip per entry. The
/// remaining ids stay queued for the next drain.
pub async fn retry_pending_deletes(
    writer: &PostgrestWriter,
    jwt: &str,
    state: &Arc<Mutex<SyncStateManager>>,
) -> usize {
    drain_pending_deletes_collecting(writer, jwt, state).await.0
}

/// [`retry_pending_deletes`] for a caller that can bring a refused delete's note back.
///
/// A delete the database answers with zero rows may be a refusal (RLS): the cloud row
/// stays live while this device no longer holds the note. While the delete was owed,
/// every pull of that row was skipped (it would have undone the delete), so nothing
/// would ever fetch it again until a peer edited it. Once the entry leaves the outbox,
/// each such id gets the same restore the live delete push gives a refusal: the cloud
/// row is read and, when it is live, replaces the (absent) local note, with a journal
/// record of cause `rls`. A row the cloud no longer has, or has tombstoned, restores
/// nothing.
pub async fn retry_pending_deletes_restoring(
    writer: &PostgrestWriter,
    jwt: &str,
    state: &Arc<Mutex<SyncStateManager>>,
    conflicts: Option<&ConflictHandling>,
    cloud_time: &CloudTimeCache,
) -> usize {
    retry_pending_deletes_settling_edges(writer, jwt, state, conflicts, cloud_time)
        .await
        .0
}

/// [`retry_pending_deletes_restoring`], which also deletes in the cloud the recorded
/// mention edges of each note whose delete the cloud has now taken (a note whose delete
/// was only queued keeps them until here). The second value is `true` when such an edge
/// delete failed: the edges stay recorded and a sweep pass should retire them.
pub async fn retry_pending_deletes_settling_edges(
    writer: &PostgrestWriter,
    jwt: &str,
    state: &Arc<Mutex<SyncStateManager>>,
    conflicts: Option<&ConflictHandling>,
    cloud_time: &CloudTimeCache,
) -> (usize, bool) {
    let (cleared, not_applied, tombstoned) =
        drain_pending_deletes_collecting(writer, jwt, state).await;
    for (id, row) in &tombstoned {
        journal_unseen_cloud_text(conflicts, state, id, row).await;
    }
    for id in &not_applied {
        // A restore that could not be decided (the cloud row could not be read, the
        // journal could not be written) is not final: the delete goes back in the
        // outbox so the next drain asks again. Nothing else would, since pulls of the
        // row were skipped while the delete was owed.
        // A note that exists again under the id is not missing, so nothing is owed for it.
        if !restore_after_refused_delete(writer, jwt, conflicts, cloud_time, id).await
            && writer.exists_locally(id).await != Some(true)
        {
            let mut st = state.lock().await;
            st.mark_pending_delete(id);
            if let Err(e) = st.save() {
                warn!(node_id = %id, error = %e, "pending delete retry: could not persist the delete kept for another restore attempt");
            }
        }
    }
    // The notes the cloud holds as deleted now: those this drain tombstoned, and the
    // refused ones that are tombstones (not the ones restored).
    let mut gone: Vec<String> = tombstoned.iter().map(|(id, _)| id.clone()).collect();
    let mut edges_failed = false;
    if !not_applied.is_empty() {
        match writer.deleted_node_ids(jwt, &not_applied).await {
            Ok(deleted) => gone.extend(
                not_applied
                    .iter()
                    .filter(|id| deleted.contains(*id))
                    .cloned(),
            ),
            Err(_) => edges_failed = true,
        }
    }
    for id in gone {
        if writer.exists_locally(&id).await == Some(true) {
            continue;
        }
        if delete_recorded_mention_edges(writer, jwt, state, &id)
            .await
            .is_err()
        {
            edges_failed = true;
            break;
        }
    }
    (cleared, edges_failed)
}

/// How many times one drain walks a refused comment or reply delete again while it waits
/// for its parent's: a thread is two deep (a note, its comments, their replies), so a
/// reply queued before both its comment and its note needs two.
const MAX_PUT_BACKS: usize = 2;

/// The most lost deletes parked in one pass; the rest follow on the next.
const LOST_DELETES_PER_PASS: usize = 5000;

/// What [`park_lost_deletes`] did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LostDeletesParked {
    /// Deletes parked in the outbox this pass.
    pub parked: usize,
    /// Another pass is wanted: ids are waiting to be confirmed, the consumer had events
    /// it had not finished handling, or more were left than one pass parks.
    pub again: bool,
}

/// Park in the outbox the deletes this device lost: notes the cloud was seen to hold
/// that the local store no longer has, that have been
/// missing for a while with nothing left for the consumer to handle, and that owe nothing
/// already. The push consumer reads the domain-event broadcast, and an event the
/// broadcast skipped never reaches it, so a delete made here can leave the cloud row live
/// for everyone (and the note comes back on the next foreign edit). The outbox drain then
/// sends each one like any other delete: a note that exists again locally is dropped
/// unsent, a chat's delete is withheld while chat sync is off, a delete the database
/// refuses brings the cloud's note back, and one for a row already gone is a no-op. They
/// are parked parent first, as far as this device recorded the hierarchy; a comment or
/// reply the workspace refuses before its parent's delete lands waits for it in the drain.
///
/// `listed` is the scan's listing of the local graph. A listing is not the store: core's
/// leaves out what its default queries exclude (comments, chat messages) and every
/// virtual date, which the drain's per-note check finds. So each recorded id the listing
/// lacks is looked up in the store by the writer's gate, the same lookup the drain makes,
/// and only one the store does not hold is read as missing. Without that, a note the
/// listing never shows would be parked, dropped unsent by the drain as existing, and
/// parked again on every pass, keeping the sweep retrying for ever.
///
/// It parks nothing when the record cannot be trusted (see
/// [`SyncStateManager::lost_deletes`]) or the store cannot be read; a refusal is logged
/// with what it skipped, never guessed past. `now` is the time of this pass.
pub async fn park_lost_deletes(
    writer: &PostgrestWriter,
    state: &Arc<Mutex<SyncStateManager>>,
    listed: &HashSet<String>,
    now: std::time::Instant,
) -> LostDeletesParked {
    // Looked up without the state lock: the consumer and the pull take it meanwhile. A note
    // deleted after the lookup is only suspected on a later pass, which looks it up again.
    let unlisted = state.lock().await.unlisted_synced_ids(listed);
    let present: std::borrow::Cow<'_, HashSet<String>> = if unlisted.is_empty() {
        std::borrow::Cow::Borrowed(listed)
    } else {
        match writer.built_in_gate().present_among(&unlisted).await {
            Ok(found) if found.is_empty() => std::borrow::Cow::Borrowed(listed),
            Ok(found) => {
                let mut all = listed.clone();
                all.extend(found);
                std::borrow::Cow::Owned(all)
            }
            Err(()) => {
                warn!("lost deletes: not read, the local store could not say which recorded notes it holds");
                return LostDeletesParked {
                    parked: 0,
                    again: true,
                };
            }
        }
    };
    let mut st = state.lock().await;
    let found = match st.lost_deletes(&present, now) {
        Ok(found) => found,
        Err(crate::state::LostDeletesRefused::DatabaseNotTied) => {
            debug!("lost deletes: not read, this session has not tied the state to the database");
            return LostDeletesParked::default();
        }
        Err(crate::state::LostDeletesRefused::EventsPending) => {
            debug!("lost deletes: not read, the push consumer still has events to handle");
            return LostDeletesParked {
                parked: 0,
                again: true,
            };
        }
        Err(crate::state::LostDeletesRefused::MostOfTheRecord { lost, recorded }) => {
            error!(
                lost,
                recorded,
                "lost deletes: {lost} of the {recorded} notes the cloud was seen to hold are missing from the local store — read as a restored or replaced database, so NO delete was parked and none will be until the daemon restarts (a restart reads the record again against the database's stamp)"
            );
            return LostDeletesParked::default();
        }
    };
    let waiting = found.waiting > 0;
    if found.confirmed.is_empty() {
        return LostDeletesParked {
            parked: 0,
            again: waiting,
        };
    }
    // Parent first: a note's delete goes out before its comments', a comment's before its
    // replies', whatever order the record lists them in.
    let confirmed = st.parent_first(&found.confirmed);
    let parked = confirmed.len().min(LOST_DELETES_PER_PASS);
    for id in &confirmed[..parked] {
        st.mark_pending_delete(id);
    }
    if let Err(e) = st.save() {
        warn!(error = %e, "lost deletes: could not persist the parked deletes");
    }
    warn!(
        parked,
        left = found.confirmed.len() - parked,
        "lost deletes: notes the cloud holds that this device no longer has — their deletes are parked for the outbox drain"
    );
    LostDeletesParked {
        parked,
        again: true,
    }
}

/// Delete in the cloud the recorded mention edges of the deleted note `node_id` (see
/// `SupabasePushConsumer::delete_mention_edges_of_deleted_note`), in batches, and forget
/// the ones the cloud answered for. The first failed request is returned and stops the
/// rest; edges not answered for stay recorded.
async fn delete_recorded_mention_edges(
    writer: &PostgrestWriter,
    jwt: &str,
    state: &Arc<Mutex<SyncStateManager>>,
    node_id: &str,
) -> Result<()> {
    let edges: Vec<(String, String, String)> = state
        .lock()
        .await
        .recorded_mention_edges_of(node_id)
        .into_iter()
        .map(|(source, target)| (edge_id(&source, &target, "mentions"), source, target))
        .collect();
    let outcome = writer.delete_relationships_batch(jwt, &edges).await?;
    let mut st = state.lock().await;
    for id in outcome.answered {
        st.forget_edge_endpoints(&id);
    }
    // An edge the gate could not answer for yet (an endpoint not classified, the workspace
    // not typed yet) was not sent and stays recorded. Nothing else would ask again, so it is
    // reported as a failure: the callers arm the retry that comes back to it.
    if outcome.held > 0 {
        anyhow::bail!(
            "{} recorded mention edge(s) of {node_id} were held back and stay recorded",
            outcome.held
        );
    }
    Ok(())
}

/// The drain itself: `(entries shed, ids whose delete matched no row, the tombstoned
/// rows the deletes returned)`. The refused ids are already out of the outbox when this
/// returns.
async fn drain_pending_deletes_collecting(
    writer: &PostgrestWriter,
    jwt: &str,
    state: &Arc<Mutex<SyncStateManager>>,
) -> (usize, Vec<String>, Vec<(String, Value)>) {
    // Parent first, so a comment's delete reaches the workspace after its note's and a
    // reply's after its comment's.
    let pending: Vec<String> = {
        let st = state.lock().await;
        st.parent_first(st.pending_deletes())
    };
    if pending.is_empty() {
        return (0, Vec::new(), Vec::new());
    }
    let mut cleared: Vec<String> = Vec::new();
    // Entries skipped because the note exists locally again; settled again at the clear.
    let mut skipped_present: Vec<String> = Vec::new();
    let mut not_applied: Vec<String> = Vec::new();
    let mut tombstoned: Vec<(String, Value)> = Vec::new();
    // Ids the workspace answered for in this drain: a parent among them is no longer owed.
    let mut answered: HashSet<String> = HashSet::new();
    // Refused comment and reply deletes that wait for their parent's: they stay owed,
    // moved behind it in the outbox.
    let mut waiting: Vec<String> = Vec::new();
    // Deletes the workspace took in this drain (a refusal is not one).
    let mut landed: usize = 0;
    // A refused delete put back to be walked again after the rest: how many times, and
    // `landed` when it last was. It goes round again only when a delete has landed since,
    // at most [`MAX_PUT_BACKS`] times, and only once when its parents were already deleted
    // (sending it again can change the answer once at most), so a drain sends each delete a
    // bounded number of times however many are refused.
    let mut put_back: HashMap<String, (usize, usize)> = HashMap::new();
    let mut queue: std::collections::VecDeque<String> = pending.iter().cloned().collect();
    while let Some(node_id) = queue.pop_front() {
        let node_id = &node_id;
        // A note that exists again under this id (re-created or restored since the delete
        // was parked) is not the note the delete was for: sending it would remove the new
        // note from the cloud. The entry leaves the outbox unsent.
        // This assumes every pull path consults the outbox (`local_delete_owed`) before it
        // creates a note: a pull that created the note regardless would be mistaken for a
        // re-creation here and its owed delete dropped.
        if writer.exists_locally(node_id).await == Some(true) {
            debug!(
                node_id,
                "pending delete retry: the note exists again locally — the owed delete is dropped unsent"
            );
            skipped_present.push(node_id.clone());
            continue;
        }
        match writer.delete_node_returning(jwt, node_id).await {
            Ok((WriteOutcome::NotApplied, _)) => {
                // Only a comment or reply still live in the workspace can have been refused
                // for its parent's sake; anything else is settled as before.
                let verdict = match writer.probe_node_with_content(jwt, node_id).await {
                    Ok(Some(row))
                        if !row.is_deleted
                            && row
                                .body
                                .as_ref()
                                .is_some_and(|b| b.node_type == COMMENT_NODE_TYPE) =>
                    {
                        judge_refused_delete(writer, jwt, Some(state), node_id, &answered).await
                    }
                    Ok(_) => RefusedDelete::Final,
                    Err(e) => {
                        debug!(node_id, error = %e, "pending delete retry: could not read the refused row");
                        RefusedDelete::Undecided
                    }
                };
                let again = match (verdict, put_back.get(node_id)) {
                    (RefusedDelete::AfterParent | RefusedDelete::SendAgain, None) => true,
                    (RefusedDelete::AfterParent, Some((times, at))) => {
                        *times < MAX_PUT_BACKS && landed > *at
                    }
                    _ => false,
                };
                match verdict {
                    // Its parent's delete is later in this drain, or has just landed: it is
                    // sent again once the rest are.
                    _ if again => {
                        debug!(
                            node_id,
                            ?verdict,
                            "pending delete retry: refused before its parent's delete landed — sent again after the rest"
                        );
                        let times = put_back.get(node_id).map_or(0, |(times, _)| *times);
                        put_back.insert(node_id.clone(), (times + 1, landed));
                        queue.push_back(node_id.clone());
                    }
                    RefusedDelete::AfterParent | RefusedDelete::Undecided => {
                        debug!(
                            node_id,
                            ?verdict,
                            "pending delete retry: refused while its parent's delete is owed — kept behind it"
                        );
                        waiting.push(node_id.clone());
                    }
                    RefusedDelete::Final | RefusedDelete::SendAgain => {
                        debug!(node_id, "pending delete retry: cloud row settled (no row)");
                        not_applied.push(node_id.clone());
                        answered.insert(node_id.clone());
                        cleared.push(node_id.clone());
                    }
                }
            }
            Ok((outcome, row)) => {
                debug!(node_id, ?outcome, "pending delete retry: cloud row settled");
                answered.insert(node_id.clone());
                landed += 1;
                if let Some(row) = row {
                    tombstoned.push((node_id.clone(), row));
                }
                cleared.push(node_id.clone());
            }
            // A delete queued for a chat (an outbox from before chat sync was held
            // back) is never sent while chat sync is off; leaving it would stall the
            // drain behind it forever, so it leaves the outbox unsent.
            Err(e) if e.downcast_ref::<ChatWithheld>().is_some() => {
                debug!(
                    node_id,
                    "pending delete retry: an AI chat's delete is never sent"
                );
                cleared.push(node_id.clone());
            }
            // An admitted chat's delete waits for the workspace to report the type
            // family: kept for the next drain, and the ones behind it go on.
            Err(e) if e.downcast_ref::<ChatAwaitingTypedWorkspace>().is_some() => {
                debug!(
                    node_id,
                    "pending delete retry: the workspace is not typed yet — the outbox keeps the chat's delete"
                );
            }
            // A withheld delete (device-only item, seeded body, seeded root) is never sent.
            Err(e) if e.downcast_ref::<BuiltInWithheld>().is_some() => {
                debug!(
                    node_id,
                    "pending delete retry: a built-in item's delete is never sent"
                );
                cleared.push(node_id.clone());
            }
            // The local store could not say whether this is a built-in item: kept for
            // the next drain, like the chat case below.
            Err(e) if e.downcast_ref::<BuiltInNotClassified>().is_some() => {
                warn!(
                    node_id,
                    "pending delete retry: could not classify against the local store — the outbox keeps it for the next drain"
                );
            }
            // The local store could not say whether this is a chat. Not final, so the
            // delete stays queued and is asked again on the next drain; the ones
            // behind it are not held up by it.
            Err(e) if e.downcast_ref::<ChatNotClassified>().is_some() => {
                warn!(
                    node_id,
                    "pending delete retry: could not classify against the local store — the outbox keeps it for the next drain"
                );
            }
            Err(e) => {
                if !crate::auth::is_repeat_of_open_expiry(&format!("{e:#}")) {
                    warn!(node_id, error = %e, "pending delete retry failed — the outbox keeps it for the next drain");
                }
                break;
            }
        }
    }
    if !waiting.is_empty() {
        let mut st = state.lock().await;
        for node_id in &waiting {
            // A note that exists here again under the id owes nothing.
            if writer.exists_locally(node_id).await == Some(true) {
                st.clear_pending_delete(node_id);
            } else {
                st.queue_pending_delete_last(node_id);
            }
        }
        if let Err(e) = st.save() {
            warn!(error = %e, "pending delete retry: could not persist the deletes kept behind their parents");
        }
    }
    if cleared.is_empty() && skipped_present.is_empty() {
        return (0, Vec::new(), tombstoned);
    }
    // The ids the cloud settled (or that are never sent): not the skipped ones, whose note
    // exists again and stays a note the cloud holds.
    let settled = cleared.clone();
    let mut st = state.lock().await;
    for node_id in &settled {
        st.forget_synced_id(node_id);
    }
    // The skip decision is old by now (it preceded the network calls above). Decided again
    // under the lock that a new park takes: if the person deleted the re-created note in
    // the meantime and that delete failed, its park was a no-op against this very entry,
    // so the entry is the only record of that owed delete and stays.
    for node_id in skipped_present {
        if writer.exists_locally(&node_id).await == Some(true) {
            cleared.push(node_id);
        } else {
            debug!(
                node_id,
                "pending delete retry: the note is gone again — the owed delete is kept"
            );
        }
    }
    if cleared.is_empty() {
        return (0, Vec::new(), tombstoned);
    }
    for node_id in &cleared {
        st.clear_pending_delete(node_id);
    }
    if let Err(e) = st.save() {
        warn!(error = %e, "pending delete retry: could not persist the drained outbox");
    }
    info!(
        drained = cleared.len(),
        remaining = pending.len() - cleared.len(),
        "pending delete retry: replicated deletes the live push could not send"
    );
    (cleared.len(), not_applied, tombstoned)
}

/// Core's node type of a comment, and of a reply (a comment linked by `reply_to`).
const COMMENT_NODE_TYPE: &str = "comment";

/// What a node delete the workspace answered with zero rows comes to, before it is
/// treated as a refusal (see [`judge_refused_delete`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusedDelete {
    /// Not a comment or reply refused for its parent's sake: settled as today (a live
    /// cloud row is brought back, see [`restore_after_refused_delete`]).
    Final,
    /// A comment or reply whose note's (or comment's) delete is still owed: the workspace
    /// takes it only once that delete lands, so it waits behind it and is not restored.
    AfterParent,
    /// Every node it hangs on is deleted in the workspace now (that delete landed in the
    /// meantime): it is sent once more before it counts as refused.
    SendAgain,
    /// The reads that tell the cases apart failed: it stays owed and is asked again.
    Undecided,
}

/// Judge the delete of `id` that the workspace answered with zero rows. The workspace
/// takes the delete of someone else's comment from a person who may not edit it only
/// once every node the comment is on is deleted, and of a reply only once its comment
/// is, so a comment or reply delete that arrives before its parent's is refused. Its
/// parents are the ones this device recorded and the ones the workspace links it to.
/// `answered` holds the ids whose delete the workspace has just answered for (in the
/// same drain): a parent among them is no longer owed.
async fn judge_refused_delete(
    writer: &PostgrestWriter,
    jwt: &str,
    state: Option<&Arc<Mutex<SyncStateManager>>>,
    id: &str,
    answered: &HashSet<String>,
) -> RefusedDelete {
    let mut parents = match state {
        Some(state) => state.lock().await.recorded_thread_parents_of(id),
        None => Vec::new(),
    };
    match writer.thread_parents(jwt, id).await {
        Ok(in_cloud) => parents.extend(in_cloud),
        Err(e) if parents.is_empty() => {
            debug!(node_id = id, error = %e, "refused delete: could not read what it hangs on");
            return RefusedDelete::Undecided;
        }
        Err(e) => {
            debug!(node_id = id, error = %e, "refused delete: could not read its links in the workspace, judged from the recorded ones");
        }
    }
    parents.sort();
    parents.dedup();
    if parents.is_empty() {
        return RefusedDelete::Final;
    }
    for parent in &parents {
        if parent_delete_owed(writer, state, parent, answered).await {
            return RefusedDelete::AfterParent;
        }
    }
    match writer.deleted_node_ids(jwt, &parents).await {
        Ok(deleted) if parents.iter().all(|p| deleted.contains(p)) => RefusedDelete::SendAgain,
        Ok(_) => RefusedDelete::Final,
        Err(e) => {
            debug!(node_id = id, error = %e, "refused delete: could not read whether its parents are deleted");
            RefusedDelete::Undecided
        }
    }
}

/// Is a delete of `parent` still owed to the workspace? It is when this device deleted it
/// and the workspace has not answered for it yet: queued in the outbox, or recorded as held
/// by the workspace while the local store no longer has it (its delete is still on its way
/// through the live push). A note that exists here again owes nothing. A parent held and
/// absent stops being owed once the lost-delete recovery parks its delete and it lands; while
/// that recovery refuses to run (most of the record missing, read as a replaced database)
/// the child waits until a restart reads the record again.
async fn parent_delete_owed(
    writer: &PostgrestWriter,
    state: Option<&Arc<Mutex<SyncStateManager>>>,
    parent: &str,
    answered: &HashSet<String>,
) -> bool {
    let Some(state) = state else {
        return false;
    };
    if answered.contains(parent) {
        return false;
    }
    let (queued, held) = {
        let st = state.lock().await;
        (
            st.pending_deletes().iter().any(|p| p == parent),
            st.has_synced_id(parent),
        )
    };
    if !queued && !held {
        return false;
    }
    match writer.exists_locally(parent).await {
        Some(true) => false,
        Some(false) => true,
        None => queued,
    }
}

/// A node DELETE that matched no row. Either the cloud row is already gone or
/// tombstoned (nothing is owed), or the database refused the delete (RLS): the
/// cloud row is still live and readable, so the cloud version replaces the local
/// node (the deleted node comes back) and a `SupersededEdit` with cause `rls` is
/// journaled. The node is already gone locally, so the record has no content.
///
/// `false` when the outcome could not be decided and should be asked again (the probe
/// failed, or the record could not be journaled); `true` when it is settled.
async fn restore_after_refused_delete(
    writer: &PostgrestWriter,
    jwt: &str,
    conflicts: Option<&ConflictHandling>,
    cloud_time: &CloudTimeCache,
    id: &str,
) -> bool {
    let Some(conflicts) = conflicts else {
        return true;
    };
    match writer.probe_node(jwt, id).await {
        Ok(Some(cloud)) if !cloud.is_deleted => {
            warn!(
                node_id = id,
                "supabase push: delete refused by the database (RLS) — the cloud version replaces the local node"
            );
            let edit = SupersededEdit::new(id, ConflictCause::Rls).winning(
                Some(cloud.version),
                Some(authoritative_cloud_time(
                    cloud_time,
                    id,
                    cloud.version,
                    cloud.modified_at,
                )),
            );
            // `Some(0)`: the node was ABSENT locally when the delete was pushed, so
            // a row that exists now (the person re-created or restored the id in
            // the meantime) holds text this record does not, and is left alone.
            conflicts
                .resolve_at(edit, LocalAction::ReplaceWithCloud, Some(0))
                .await
                .is_settled()
        }
        Ok(_) => true,
        Err(e) => {
            debug!(node_id = id, error = %e, "supabase push delete: probe after a no-op delete failed");
            false
        }
    }
}

/// A delete this device pushed has just tombstoned the cloud row `row`. A tombstone keeps
/// the row's text and never bumps its version, so when the row's version is past the
/// one this device last synced AND its text differs from what was synced, another
/// device pushed an edit that this device never saw: the delete wins, but that text
/// would stay reachable only inside the tombstoned cloud row. It is saved to the
/// conflict journal (cause `delete_wins`) so the person can recover it.
///
/// Nothing is saved for a note this device never synced, for a row held exactly as
/// synced (a plain delete, or a delete after seeing the edit), or when the version
/// moved without the text changing (a peer's move). Journal failures are logged and
/// never fail the push: the delete has already landed.
async fn journal_unseen_cloud_text(
    conflicts: Option<&ConflictHandling>,
    state: &Arc<Mutex<SyncStateManager>>,
    id: &str,
    row: &Value,
) {
    let Some(conflicts) = conflicts else {
        return;
    };
    let (base_fingerprint, base_version) = {
        let st = state.lock().await;
        match st.get_node_state(id) {
            Some(n) => match &n.synced_content {
                Some(f) => (f.clone(), n.synced_cloud_version),
                None => return,
            },
            None => return,
        }
    };
    let version = row.get("version").and_then(Value::as_i64).unwrap_or(0);
    if version.max(0) as u64 <= base_version
        || crate::merge::fingerprint_of_row(row)
            .is_none_or(|f| crate::merge::same_content(&f, &base_fingerprint))
    {
        return;
    }
    let content = row.get("content").and_then(Value::as_str).unwrap_or("");
    let properties = row.get("properties").cloned();
    let has_properties = properties
        .as_ref()
        .and_then(Value::as_object)
        .is_some_and(|o| !o.is_empty());
    if content.trim().is_empty() && !has_properties {
        return;
    }
    let modified_at = row
        .get("modified_at")
        .and_then(Value::as_str)
        .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.with_timezone(&Utc));
    let edit = SupersededEdit::new(id, ConflictCause::DeleteWins)
        .losing(Some(content.to_owned()), properties, modified_at)
        .winning(Some(version), None)
        .base(Some(base_version as i64));
    match conflicts.journal().record(&edit) {
        Ok(()) => warn!(
            node_id = id,
            "supabase push delete: the cloud row held an edit this device never saw — saved a copy"
        ),
        Err(e) => {
            warn!(node_id = id, error = %e, "supabase push delete: could not save the unseen edit's text")
        }
    }
}

/// Did this device already know the cloud's current parent edge of `child`? Every cloud
/// parent edge applied here, and every one of ours that came back from the cloud, is in
/// the durable edge table under its deterministic id; an edge missing from it is a write
/// this device has not seen (another device's newer move).
pub fn cloud_parent_edge_known(
    state: &SyncStateManager,
    cloud_parent: Option<&str>,
    child: &str,
) -> bool {
    cloud_parent.is_some_and(|parent| {
        state
            .edge_endpoints(&edge_id(parent, child, "has_child"))
            .is_some()
    })
}

/// The cloud no longer holds `child`'s parent edge from `parent` (this device just
/// retired it): the device stops treating it as an edge it holds. Only the realtime
/// delete would otherwise clear it, and a missed one would leave a stale entry that
/// makes a later move of the note back under `parent` look like the cloud's own edge.
pub async fn forget_held_parent_edge(writer: &PostgrestWriter, parent: &str, child: &str) {
    if let Some(state) = writer.known_edges() {
        state
            .lock()
            .await
            .forget_edge_endpoints(&edge_id(parent, child, "has_child"));
    }
}

/// Is the local parent edge of `child` one that exists on this device only (a move made
/// here)? An edge the cloud gave this device is in the durable edge table; such an edge is
/// no move made here, whatever its local time says. But the table also holds this device's
/// own edge once the push of it comes back from the cloud, so an edge in the table is still
/// a move made here when the live push recorded the move (see [`local_parent_edge_time`]):
/// otherwise a move whose new edge came back before the old one was retired would read as
/// "a peer moved it" and the old edge would stay in the cloud.
pub fn local_parent_edge_is_local_only(
    state: &SyncStateManager,
    local_parent: &LocalParent,
    child: &str,
) -> bool {
    match local_parent {
        LocalParent::Under(parent) => {
            state
                .edge_endpoints(&edge_id(parent, child, "has_child"))
                .is_none()
                || state.reparented_at(child, parent).is_some()
        }
        LocalParent::Root | LocalParent::Unknown => true,
    }
}

/// What [`settle_structure`] needs to know about the local side of one note.
pub struct StructureInput<'a> {
    pub id: &'a str,
    /// The note's local text, kept with a journaled lost move.
    pub content: Option<&'a str>,
    pub local_parent: &'a LocalParent,
    /// When this device moved the note under its local parent (see
    /// [`local_parent_edge_time`]).
    pub local_edge_modified_at: Option<DateTime<Utc>>,
    /// Whether this device already knew the cloud's current parent edge of the note
    /// (see [`cloud_parent_edge_known`]): the evidence for a move to the root, which
    /// leaves no local edge to time.
    pub cloud_edge_known: bool,
    /// Whether the local parent edge is a move made here rather than one the cloud gave
    /// this device (see [`local_parent_edge_is_local_only`]): it is not in the durable
    /// edge table, or the live push recorded the move even though the edge has since come
    /// back from the cloud.
    pub local_edge_local_only: bool,
    /// Whether this device moved the note since it last synced it (see
    /// [`crate::merge::moved_without_edit`]): only then does losing the place to a newer
    /// move count as a lost move of its own.
    pub moved_since_sync: bool,
}

/// Settle the PLACE of a note whose local and cloud parents may differ, from the
/// parent edges' own times (never the nodes', which also move with every text edit).
/// A newer local move moves the cloud's parent edge; a newer cloud move is adopted
/// through the relationship replay, and a move this device made since its last sync
/// that lost is journaled. `true` when nothing is left half done (a move whose stale
/// edge may remain is `false`, so the caller keeps the node eligible for the sweep's
/// stale-edge backstop).
pub async fn settle_structure(
    writer: &PostgrestWriter,
    token: impl Fn() -> String,
    conflicts: Option<&ConflictHandling>,
    input: &StructureInput<'_>,
    cloud: &CloudNodeProbe,
) -> bool {
    settle_structure_outcome(writer, token, conflicts, input, cloud).await
        == StructureOutcome::Settled
}

/// What [`settle_structure_outcome`] left behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum StructureOutcome {
    /// Nothing is left half done.
    Settled,
    /// The move did not finish (a fault, or a stale parent edge may remain): the note
    /// stays eligible for the sweep.
    Pending,
}

/// [`settle_structure`] with the reason a move is not settled.
pub async fn settle_structure_outcome(
    writer: &PostgrestWriter,
    token: impl Fn() -> String,
    conflicts: Option<&ConflictHandling>,
    input: &StructureInput<'_>,
    cloud: &CloudNodeProbe,
) -> StructureOutcome {
    let verdict = crate::merge::structural_verdict(
        input.local_parent,
        cloud.parent_id.as_deref(),
        input.local_edge_modified_at,
        cloud.parent_edge_time(),
        input.cloud_edge_known,
        input.local_edge_local_only,
    );
    match (verdict, input.local_parent) {
        (StructuralVerdict::Nothing, _) => StructureOutcome::Settled,
        (StructuralVerdict::LocalWins, local_parent) => {
            let new_parent = match local_parent {
                LocalParent::Under(parent) => Some(parent.as_str()),
                LocalParent::Root | LocalParent::Unknown => None,
            };
            match repush_parent_move(
                writer,
                token,
                input.id,
                cloud.parent_id.as_deref(),
                cloud.parent_edge_sync_seq,
                new_parent,
                input.local_edge_modified_at,
            )
            .await
            {
                ParentMoveOutcome::Converged => StructureOutcome::Settled,
                ParentMoveOutcome::StaleEdgeMayRemain | ParentMoveOutcome::Failed => {
                    StructureOutcome::Pending
                }
            }
        }
        (StructuralVerdict::CloudWins, _) => {
            journal_lost_move(conflicts, input, cloud);
            StructureOutcome::Settled
        }
    }
}

/// Record that a move made on this device since its last sync lost to a newer move of
/// the same note, so the person can see why the note is not where they put it. Nothing
/// is recorded for a note this device never moved (its parent merely differs because
/// the cloud's moved).
fn journal_lost_move(
    conflicts: Option<&ConflictHandling>,
    input: &StructureInput<'_>,
    cloud: &CloudNodeProbe,
) {
    let Some(conflicts) = conflicts else {
        return;
    };
    // A parent edge the cloud gave this device is no move of its own, whatever bumped
    // the node.
    if !input.moved_since_sync || !input.local_edge_local_only {
        return;
    }
    let losing_parent = match input.local_parent {
        LocalParent::Under(parent) => Some(parent.clone()),
        LocalParent::Root | LocalParent::Unknown => None,
    };
    let edit = SupersededEdit::new(input.id, ConflictCause::Occ)
        .losing(
            input.content.map(str::to_owned),
            None,
            input.local_edge_modified_at,
        )
        // No winning node version: the place is decided by the edges, and the same loss
        // is recorded once whether the pull or the sweep sees it first.
        .winning(None, cloud.parent_edge_time())
        .moved(losing_parent, cloud.parent_id.clone());
    if conflicts.journal().record(&edit).is_err() {
        warn!(
            node_id = input.id,
            "supabase push: could not journal the lost move"
        );
    }
}

/// Re-propagate a structural move after an LWW content win.
///
/// A content write carries no edge change, so when the local parent differs from
/// the cloud's the `has_child` edge has to be moved too: insert the new-parent
/// edge FIRST (the node is never parentless mid-move), then delete the stale one.
/// Both endpoints are deterministic edge ids, so this is idempotent — a `23505` on
/// insert and a zero-row delete each mean "already converged". A `None` parent is a
/// root: nothing to insert (became root) or nothing to delete (was root).
///
/// Free rather than a method because BOTH write paths that resolve a
/// `StructuralAndContent` conflict need it — the live push consumer and the
/// connect-heal sweep's reconcile. The sweep previously wrote only the node row and
/// left the stale edge in place, and its follow-up edge pass is additive, so a node
/// moved while offline ended up with two incoming `has_child` edges. The ordering
/// guarantee above is the part that must not be re-derived per call site.
///
/// `token` is read once per request rather than taken as a `&str`, so a JWT
/// rotation landing between the insert and the delete reaches the delete with the
/// fresh credential instead of retrying the whole move next sweep.
///
/// `old_parent_edge_sync_seq` is the stale edge's own `sync_seq`, snapshotted by
/// whatever probe (`PostgrestWriter::probe_node`) told this caller `old_parent` in
/// the first place — the delete is a genuine compare-and-delete against it via
/// [`PostgrestWriter::delete_relationship_if_sync_seq`], never a bare
/// delete-by-id. Without this guard, ANY write landing on that edge id between the
/// probe and this DELETE's HTTP call — in particular a peer's ordinary UPSERT
/// re-affirming that SAME edge (a later, legitimate move back to `old_parent`) —
/// would be silently erased: the old edge id is a deterministic hash of its
/// endpoints, so a peer's re-affirmation lands on the exact row this call is about
/// to delete. `None` (no snapshot — a defensive/parse-failure case, see
/// `CloudNodeProbe::parent_edge_sync_seq`) declines the delete entirely rather
/// than fall back to the unguarded behavior: leaving a stale edge in place is a
/// visible, retirable state the next pass can still fix; deleting it blind is not
/// recoverable.
///
/// Returns a [`ParentMoveOutcome`] rather than `()`: the insert and the delete are
/// two independent, unguarded network calls, so a new edge that lands followed by
/// a delete that does NOT (an error, a raced-row decline, or no snapshot to guard
/// it with at all) leaves the child with two live `has_child` edges in the cloud.
/// Every caller MUST inspect the result and treat anything other than
/// [`ParentMoveOutcome::Converged`] as "not settled this pass" — see
/// [`ParentMoveOutcome`]'s own doc comment for why marking the node synced anyway
/// would let that duplicate go permanently unrepaired.
#[allow(clippy::too_many_arguments)] // one move: who, what kind, from where (with its edge guard), to where, when
pub async fn repush_parent_move(
    writer: &PostgrestWriter,
    token: impl Fn() -> String,
    id: &str,
    old_parent: Option<&str>,
    old_parent_edge_sync_seq: Option<i64>,
    new_parent: Option<&str>,
    moved_at: Option<DateTime<Utc>>,
) -> ParentMoveOutcome {
    let old = old_parent.map(strip_thing);
    let new = new_parent.map(strip_thing);
    if old == new {
        return ParentMoveOutcome::Converged; // no structural change
    }
    // Tracks whether a NEW edge now actually exists in the cloud — the only
    // circumstance under which a stale old-parent edge left in place is a
    // DUPLICATE rather than merely a move that didn't happen. An insert that was
    // declined or errored leaves exactly the pre-existing single edge (at
    // `old_parent`, untouched below), which is the same "unconverged but not
    // duplicated" shape the RLS/OCC-decline case has always left the caller —
    // unchanged by this fix.
    let mut new_edge_landed = false;
    if let Some(parent) = new {
        let edge = json!({
            "id": edge_id(parent, id, "has_child"),
            "in_node": parent,
            "out_node": id,
            "relationship_type": "has_child",
            // When the move was made (this device's clock): the cloud's own time for the
            // edge is only its arrival, which for a device that was offline is long
            // after the move, and another device's move is compared against it.
            "properties": match moved_at {
                Some(at) => json!({ "moved_at": at.to_rfc3339() }),
                None => json!({}),
            },
        });
        let mut edge = edge;
        stamp_edge_origin(
            &mut edge,
            crate::push::postgrest::own_edge_origin(writer.known_edges())
                .await
                .as_deref(),
        );
        match writer.insert_relationship(&token(), &edge).await {
            Ok(WriteOutcome::Applied { .. }) => {
                debug!(
                    node_id = id,
                    new_parent = parent,
                    "supabase push: moved has_child edge to new parent"
                );
                new_edge_landed = true;
            }
            // NotApplied = the new-parent edge was RLS-rejected (42501) or an OCC
            // miss — 0 rows written. Under open-default moving a node
            // under a restricted collection the actor can't write lands here. Do
            // NOT delete the old edge, or the node is stranded parentless.
            Ok(WriteOutcome::NotApplied) => {
                warn!(node_id = id, new_parent = parent, "supabase push: move-edge insert not applied (RLS reject / OCC) — keeping old parent edge");
                return ParentMoveOutcome::Converged;
            }
            Err(e) => {
                error!(error = %e, node_id = id, "supabase push: move-edge insert errored — leaving stale edge");
                // Don't delete the old edge if the new one didn't land. The move is not
                // sent, though, and a fault like this clears: it is still owed.
                return ParentMoveOutcome::Failed;
            }
        }
    }
    if let Some(parent) = old {
        let stale = edge_id(parent, id, "has_child");
        match old_parent_edge_sync_seq {
            Some(sync_seq) => {
                match writer
                    .delete_relationship_if_sync_seq(&token(), &stale, parent, id, sync_seq)
                    .await
                {
                    Ok(WriteOutcome::Applied { .. }) => {
                        debug!(
                            node_id = id,
                            old_parent = parent,
                            "supabase push: retired stale move-edge"
                        );
                        forget_held_parent_edge(writer, parent, id).await;
                    }
                    // The guard caught a race: something wrote this edge id
                    // (most likely a peer re-affirming it) between the probe
                    // that gave us `old_parent` and this DELETE landing. Leave
                    // it — deleting on the stale snapshot would erase whatever
                    // just landed there. If the new edge also landed above, the
                    // child now has two live parents; see `ParentMoveOutcome`'s
                    // doc comment for what actually retires the duplicate.
                    Ok(WriteOutcome::NotApplied) => {
                        debug!(
                            node_id = id,
                            old_parent = parent,
                            "supabase push: stale move-edge changed or vanished since the probe — delete guard declined, leaving it for the next reconcile pass"
                        );
                        if new_edge_landed {
                            return ParentMoveOutcome::StaleEdgeMayRemain;
                        }
                    }
                    Err(e) => {
                        error!(error = %e, node_id = id, "supabase push: stale move-edge delete errored");
                        if new_edge_landed {
                            return ParentMoveOutcome::StaleEdgeMayRemain;
                        }
                        // A move to the top level: the delete was the whole move.
                        return ParentMoveOutcome::Failed;
                    }
                }
            }
            // No snapshot to guard the delete with — decline rather than fall
            // back to an unconditional delete-by-id (the exact TOCTOU hazard
            // this guard exists to close). If the new edge also landed above,
            // the child now has two live parents; see `ParentMoveOutcome`'s
            // doc comment for what actually retires the duplicate.
            None => {
                warn!(
                    node_id = id,
                    old_parent = parent,
                    "supabase push: no sync_seq snapshot for the stale parent edge — declining to delete unconditionally rather than risk erasing a peer's concurrent write"
                );
                if new_edge_landed {
                    return ParentMoveOutcome::StaleEdgeMayRemain;
                }
            }
        }
    }
    // Membership is not touched here. A root that becomes nested is first taken out of
    // its collection (the store refuses to give a member a parent), and that removal
    // reaches the cloud as the live `member_of` delete (`handle_member_of_delete`), owed
    // durably in `pending_member_removals` until it lands. A move that this function
    // repairs never starts at a cloud root: for a note the cloud holds as a root the
    // verdict is never `LocalWins` (a root has no parent edge time to compare).
    ParentMoveOutcome::Converged
}

/// What [`repush_parent_move`] actually left behind in the cloud.
///
/// The insert (new-parent edge) and the delete (stale old-parent edge) are two
/// separate, unguarded network calls. When the insert lands and the delete does
/// NOT — for any reason, not just a bare transport error — the child ends up with
/// two live `has_child` edges in the cloud. A caller that marks the node
/// "settled"/"synced" anyway hides that duplicate from every later sweep: nothing
/// else in this codebase does a periodic full-tree scan for it (the edge-delete
/// backstop in `crate::migration::push::push_children_edges_limited` only fires as a side
/// effect of sweeping some OTHER child's parent), so a node marked settled with a
/// duplicate edge can carry it forever.
///
/// A caller that instead withholds settlement (see [`StaleEdgeMayRemain`] below)
/// does NOT make a later call to `repush_parent_move` itself retry the delete:
/// once the new edge has landed, any later probe of this node's cloud parent
/// (`PostgrestWriter::probe_node`'s `created_at DESC LIMIT 1` embed) reports the
/// NEW edge as the only one it sees, so `old_parent == new_parent` on the next
/// attempt and this function short-circuits straight to `Converged` with zero
/// network calls — it never re-attempts the failed delete. What actually retires
/// the duplicate is `push_children_edges_limited`'s separate, un-capped `parent_edges`
/// probe, which sees every live edge (not just the newest) and retires whichever
/// ones it has evidence for.
///
/// [`StaleEdgeMayRemain`]: ParentMoveOutcome::StaleEdgeMayRemain
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum ParentMoveOutcome {
    /// No duplicate `has_child` edge is left behind: either no structural move
    /// was needed, the move fully landed (new edge inserted and the stale edge
    /// retired, or there was no stale edge to retire), or the new edge never
    /// landed at all because the database refused it (RLS reject, OCC miss) so
    /// the child still has exactly the one edge it always did. Safe for the
    /// caller to treat this pass as fully settled.
    Converged,
    /// The new-parent edge landed, but the stale old-parent edge's delete did
    /// NOT conclusively land — it errored, was declined by the `sync_seq` race
    /// guard, or was declined outright for lack of a snapshot to guard it with.
    /// The child may now have TWO live `has_child` edges in the cloud. The
    /// caller MUST NOT treat this pass as fully settled — leave the node
    /// eligible for `push_children_edges_limited` (not a repeated call to this
    /// function — see this type's own doc comment) to retire the duplicate on
    /// a later pass.
    StaleEdgeMayRemain,
    /// The move did not reach the cloud because of a fault that may clear (a transport
    /// error or a 5xx on the new parent edge's insert, or on the delete of a move to the
    /// top level). Nothing is duplicated, but the move is still owed: the caller must
    /// not treat the note as settled, and has to be offered it again.
    Failed,
}

/// LWW on the structural axis: given a local `has_child` edge's own
/// `modified_at` and a cloud `has_child` edge's own `modified_at` for the same
/// child, does the local edge win? `true` ⇒ the local edge is the more recent
/// structural write and the cloud edge should be repaired/retired to match it;
/// `false` ⇒ leave both edges alone rather than guess.
///
/// Used wherever a structural divergence is found with no OCC/version evidence
/// to lean on — the connect-heal reconcile's `NoConflict` branch (comparing the
/// reconciled node's own edge) and the unsynced push sweep's `has_child` pass
/// (comparing an UNedited child's edge, discovered via its current local
/// parent rather than via `find_unsynced_nodes`). Both reach here because a
/// move never bumps `nodes.version`, so `ConflictResolver::detect`
/// (`crate::conflict`) — which classifies purely from `cloud.version` vs.
/// `base_version` — cannot see it, and the only evidence available to tell
/// "this device moved the node" apart from "a peer moved it" is each side's
/// `has_child` edge's own `modified_at` (not either node's — a node's
/// `modified_at` conflates content and structural history and is never
/// consulted here). Strictly newer wins; anything else — a tie, or either
/// timestamp missing (no parent edge on that side, or an unparseable cloud
/// value) — declines rather than guesses. A tie deliberately does NOT favour
/// local: with no timestamp evidence that local is actually the newer write,
/// treating a coincidence as a win risks deleting a peer's real edge.
/// Guessing wrong in the other direction only ever leaves a visible,
/// retirable duplicate — the two mistakes are not symmetric, so this never
/// resolves a tie or an evidence gap by picking local anyway.
pub fn local_parent_edge_wins(
    local_edge_modified_at: Option<DateTime<Utc>>,
    cloud_edge_modified_at: Option<DateTime<Utc>>,
) -> bool {
    match (local_edge_modified_at, cloud_edge_modified_at) {
        (Some(local), Some(cloud)) => local > cloud,
        _ => false,
    }
}

/// When this device last MOVED `child` under its current local parent, for comparing
/// with the time of the cloud's parent edge. Core stamps the parent edge's own
/// `modified_at` on a same-parent reorder just as on a move, so that time alone would
/// let a later reorder make an old move look newer than a peer's move in between. The
/// move's own time, when this device saw the move (`state`), stands in for it, never later
/// than the edge's time; otherwise the edge's time is all there is. `None` for a root
/// (no edge) or an unreadable edge.
pub async fn local_parent_edge_time(
    ns: &nodespace_core::services::NodeService,
    state: Option<&Mutex<SyncStateManager>>,
    child: &str,
) -> Result<Option<DateTime<Utc>>, nodespace_core::services::NodeServiceError> {
    let Some(edge_at) = ns.get_parent_edge_modified_at(child).await? else {
        return Ok(None);
    };
    let Some(state) = state else {
        return Ok(Some(edge_at));
    };
    let Ok(Some(parent)) = ns.get_parent(child).await else {
        return Ok(Some(edge_at));
    };
    let moved_at = state.lock().await.reparented_at(child, &parent.id);
    Ok(Some(moved_at.map_or(edge_at, |at| at.min(edge_at))))
}

/// Record a local write of the `has_child` edge `parent -> child` (`removed` false) or its
/// removal (`removed` true) for [`local_parent_edge_time`], and persist the record when it
/// changed. A failed save is only logged: the record is a refinement, and without it the
/// edge's own time is used, as before.
async fn note_local_parent_edge(
    state: &Option<Arc<Mutex<SyncStateManager>>>,
    parent: &str,
    child: &str,
    removed: bool,
) {
    let Some(state) = state else {
        return;
    };
    let mut st = state.lock().await;
    let before = st.reparented_at(child, parent);
    st.note_local_parent_edge(child, parent, removed, Utc::now());
    if st.reparented_at(child, parent) != before {
        if let Err(e) = st.flush_owed_edge() {
            tracing::warn!(child, error = %e, "push: could not persist the time of the move");
        }
    }
}

#[cfg(test)]
mod local_parent_edge_wins_tests {
    use super::local_parent_edge_wins;
    use chrono::{DateTime, Utc};

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn strictly_newer_local_wins() {
        assert!(local_parent_edge_wins(
            Some(ts("2026-01-02T00:00:00Z")),
            Some(ts("2026-01-01T00:00:00Z")),
        ));
    }

    #[test]
    fn strictly_newer_cloud_does_not_win_for_local() {
        assert!(!local_parent_edge_wins(
            Some(ts("2026-01-01T00:00:00Z")),
            Some(ts("2026-01-02T00:00:00Z")),
        ));
    }

    #[test]
    fn an_exact_tie_does_not_favour_local() {
        // Guessing on a coincidence is exactly the unsafe direction: no
        // evidence local is actually newer, so it must not win.
        let same = ts("2026-01-01T00:00:00Z");
        assert!(!local_parent_edge_wins(Some(same), Some(same)));
    }

    #[test]
    fn missing_local_evidence_does_not_win() {
        // Local has no parent edge at all (root) — nothing to compare.
        assert!(!local_parent_edge_wins(
            None,
            Some(ts("2026-01-01T00:00:00Z"))
        ));
    }

    #[test]
    fn missing_cloud_evidence_does_not_win() {
        // Cloud has no parent edge, or its timestamp was unparseable —
        // either way, no evidence to weigh against, so local does not win by
        // default even though it has a real timestamp.
        assert!(!local_parent_edge_wins(
            Some(ts("2026-01-01T00:00:00Z")),
            None
        ));
    }

    #[test]
    fn missing_evidence_on_both_sides_does_not_win() {
        assert!(!local_parent_edge_wins(None, None));
    }
}

/// Has this node landed a confirmed push before? `None` (no sync-state entry)
/// and a fresh `NodeSyncState::new` (still at its `last_synced_cloud_version ==
/// 0` default) both mean "never synced" — a create-race, not a delete.
fn node_has_prior_sync(entry: Option<&NodeSyncState>) -> bool {
    entry.is_some_and(|n| n.last_synced_cloud_version > 0)
}

/// The node id a node-level event terminally targets — a create/update (upsert) or
/// a delete all name one node. Relationship events are not node-terminal (they
/// never supersede a node's content push) and return `None`. Used to coalesce a
/// drained burst so only the last event per node survives.
fn node_event_target(event: &DomainEvent) -> Option<&str> {
    match event {
        DomainEvent::NodeCreated { node_id, .. } | DomainEvent::NodeUpdated { node_id, .. } => {
            Some(node_id)
        }
        DomainEvent::NodeDeleted { id, .. } => Some(id),
        _ => None,
    }
}

/// Whether an event is a node upsert (create/update) — the only kind safe to drop
/// when a later event supersedes it, because the push path re-fetches the node's
/// CURRENT local state at handle time, so only the terminal state matters.
fn is_node_upsert(event: &DomainEvent) -> bool {
    matches!(
        event,
        DomainEvent::NodeCreated { .. } | DomainEvent::NodeUpdated { .. }
    )
}

/// Collapse a drained burst so repeated updates to the same node coalesce into a
/// single push. A node upsert is dropped when a later event in the batch also
/// targets that node id: the push path fetches the node's current local state, so
/// only the terminal event per node needs handling. Keeping the LAST occurrence
/// preserves ordering against an interleaved delete — update-then-delete collapses
/// to just the delete, while delete-then-recreate stays `[delete, upsert]`. Deletes
/// and relationship events are always kept, in order; distinct nodes never coalesce
/// with each other. This bounds cloud writes to one-per-node per drained burst
/// regardless of local edit rate.
fn coalesce_push_batch(batch: Vec<EventEnvelope>) -> Vec<EventEnvelope> {
    if batch.len() < 2 {
        return batch;
    }
    // Last index at which each node id is targeted by a node-level event.
    let mut last_idx: HashMap<String, usize> = HashMap::new();
    for (i, env) in batch.iter().enumerate() {
        if let Some(id) = node_event_target(&env.event) {
            last_idx.insert(id.to_string(), i);
        }
    }
    batch
        .into_iter()
        .enumerate()
        .filter_map(|(i, env)| {
            let keep = if is_node_upsert(&env.event) {
                // An upsert survives only if it is the last event for its node.
                node_event_target(&env.event).and_then(|id| last_idx.get(id)) == Some(&i)
            } else {
                // Deletes and relationship events are always kept.
                true
            };
            keep.then_some(env)
        })
        .collect()
}

/// Domain-event → PostgREST push consumer. One per running sync session.
/// How long a node's push stays suppressed after it lost LWW and its local edit
/// was journaled and replaced by the cloud version. Long enough to swallow the immediate re-push that
/// the resolution itself provokes, short enough to bound the delay of a genuine
/// later user edit to the same node (such an edit within the window has its event
/// dropped and is re-pushed via the unsynced-node backstop, not lost). The
/// connect-heal reconciliation sweep re-pushes any node the window happened to
/// gate, so nothing is permanently withheld.
const LOST_LWW_REPUSH_DEBOUNCE: Duration = Duration::from_secs(5);

/// Minimum spacing between pending-delete drains attempted from the push loop.
///
/// The drain is a network round-trip, so running one before every drained burst
/// would, while the cloud is unreachable, add a dead request (and its full timeout)
/// to each burst — and a head entry the cloud keeps erroring on would be retried
/// forever at burst rate. Spacing them bounds that to one wasted round-trip per
/// window while still re-sending a delete within seconds of the fault clearing. The
/// connect-heal sweep drains on its own schedule regardless, so nothing depends on
/// this window alone.
const DELETE_DRAIN_INTERVAL: Duration = Duration::from_secs(30);

/// Breaks the self-feeding conflict loop (ADR-026 LWW).
///
/// When a push loses LWW, the losing local edit is journaled and the local node is
/// replaced by the cloud version. Replacing is itself a local write, so it can
/// produce a fresh domain event that the consumer would push right back. Under a
/// re-pull storm the cloud row is still newer, so that re-push loses again: a
/// bounded set of nodes churns `conflict → journal → push → cloud-wins → …`,
/// amplifying itself off a transient burst.
///
/// Recording the loss here makes the very next push of that same node a no-op for a
/// short window, so a resolution can't immediately re-conflict. The entry expires
/// after `window` (a real later edit still pushes) and a successful push clears it
/// at once, so a legitimate later edit is never permanently blocked.
struct LostLwwDebounce {
    /// Node id → the instant its local edit last lost LWW to a newer cloud row.
    seen: Mutex<HashMap<String, Instant>>,
    window: Duration,
}

impl LostLwwDebounce {
    fn new(window: Duration) -> Self {
        Self {
            seen: Mutex::new(HashMap::new()),
            window,
        }
    }

    /// Remember that `id` just lost LWW and was journaled.
    async fn note_loss(&self, id: &str) {
        self.seen
            .lock()
            .await
            .insert(id.to_string(), Instant::now());
    }

    /// A node that converged (a successful push) is no longer in a losing state —
    /// drop its debounce so a subsequent edit pushes without waiting out the window.
    async fn clear(&self, id: &str) {
        self.seen.lock().await.remove(id);
    }

    /// Should `id`'s push be suppressed because it lost LWW within the window?
    /// Prunes the entry once it has expired, so this never permanently blocks a node.
    async fn suppress_repush(&self, id: &str) -> bool {
        let mut seen = self.seen.lock().await;
        match seen.get(id) {
            Some(at) if at.elapsed() < self.window => true,
            Some(_) => {
                seen.remove(id);
                false
            }
            None => false,
        }
    }
}

/// Queue depths at which the intake logs once per upward crossing.
const QUEUE_DEPTH_WARN_LEVELS: [usize; 2] = [10_000, 100_000];

/// The most events one burst takes from the queue. A burst after a long stall would
/// otherwise build one huge batch before coalescing; the rest stay queued, in order,
/// for the next burst.
const MAX_BURST_EVENTS: usize = 4096;

/// How many events the consumer has not finished handling (in the intake queue, or in the
/// burst being handled), for depth visibility and for the lost-delete recovery, which
/// waits for it to reach zero (the counter is shared with the sync state). The intake
/// counts each event in, the consumer counts each one out once it is handled.
#[derive(Debug, Default)]
struct QueueDepth(Arc<std::sync::atomic::AtomicUsize>);

impl QueueDepth {
    /// Count one event in. Returns the warn level this event just reached, if any.
    /// The depth moves up one at a time, so it equals a level exactly once per upward
    /// crossing; falling back below a level re-arms it.
    fn pushed(&self) -> Option<usize> {
        let depth = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        QUEUE_DEPTH_WARN_LEVELS.into_iter().find(|l| *l == depth)
    }

    /// Count `n` events out.
    fn taken(&self, n: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        let _ = self
            .0
            .fetch_update(Relaxed, Relaxed, |d| Some(d.saturating_sub(n)));
    }
}

/// The events of one burst, counted out of the pending count when this drops: on every
/// way out of the burst (finished, skipped, cancelled mid-burst, or the consumer's future
/// dropped while a push is in flight), exactly once.
struct BurstCount {
    depth: Arc<QueueDepth>,
    len: usize,
}

impl Drop for BurstCount {
    fn drop(&mut self) {
        self.depth.taken(self.len);
    }
}

/// Collect one burst: `first` plus whatever is already queued, up to `cap` events,
/// in queue order. Anything beyond the cap stays queued for the next burst, so a
/// chunk boundary never reorders events: chunks are handled one after another.
fn take_burst(
    queue: &mut mpsc::UnboundedReceiver<EventEnvelope>,
    first: EventEnvelope,
    cap: usize,
) -> Vec<EventEnvelope> {
    let mut batch = vec![first];
    while batch.len() < cap {
        match queue.try_recv() {
            Ok(ev) => batch.push(ev),
            Err(_) => break,
        }
    }
    batch
}

pub struct SupabasePushConsumer<F, Fut> {
    /// The domain-event broadcast, until `run` hands it to the intake pump.
    rx: Option<broadcast::Receiver<EventEnvelope>>,
    /// Events the intake pump took off the broadcast, in order. The consumer reads
    /// only from here, so a slow push never lets the broadcast buffer overrun.
    queue: mpsc::UnboundedReceiver<EventEnvelope>,
    queue_tx: Option<mpsc::UnboundedSender<EventEnvelope>>,
    queue_depth: Arc<QueueDepth>,
    echo: Arc<EchoGuard>,
    /// Server commit-timestamp cache, authoritative over the replicated
    /// client `modified_at` for the LWW tie-break — see `resolve_update_conflict`.
    cloud_time: Arc<CloudTimeCache>,
    writer: PostgrestWriter,
    /// Live source of the acting user's access-token JWT. Every write reads the
    /// current value so a mid-session refresh (T9, [`crate::auth::refresh`])
    /// rotates the `Authorization` header transparently. Each write is evaluated
    /// by Postgres RLS as this user.
    token_rx: watch::Receiver<String>,
    /// Consent gate: current value of the active database's `sync_enabled` flag.
    /// While `false` (signed in, not yet opted into cloud sync) every received
    /// local event is dropped instead of published — mirroring the sweep's
    /// `get_sync_enabled` guard, so consent gates BOTH push paths. Nothing is
    /// lost: the dropped nodes stay locally unsynced, and the EnableSync-kicked
    /// sweep uploads the withheld graph the moment the user opts in.
    sync_enabled_rx: watch::Receiver<bool>,
    fetch: F,
    cancel: CancellationToken,
    /// Sync-state bookkeeping. On a successful live push, record
    /// `mark_synced(node_id, cloud_version)` so the connect-heal sweep's
    /// `find_unsynced_nodes` agrees with what the live path already pushed —
    /// otherwise every reconnect re-probes the whole migratable graph via INSERT
    /// (each already-present node → `23505`) until it's been swept once. `None`
    /// disables the bookkeeping (tests / a session without a state handle).
    sync_state: Option<Arc<Mutex<SyncStateManager>>>,
    /// Raised when the database refuses a write (row-level security), so the owner of
    /// the session can re-read the person's workspace status. `None` raises nothing.
    rls_rejection: Option<Arc<Notify>>,
    /// Raised when a change could not be sent for a reason that may clear, so the sweep
    /// schedules a retry. `None` raises nothing.
    push_failed: Option<Arc<Notify>>,
    /// Keeps core's built-in items (and edges to them) off the wire (ADR-037).
    built_in_gate: BuiltInGate,
    /// Suppresses the immediate re-push of a node that just lost LWW and was moved
    /// to the conflict journal, so a conflict resolution can't feed itself into a churn
    /// loop under a re-pull storm.
    lost_lww_debounce: LostLwwDebounce,
    /// Journal + local resolver for a write that lost (ADR-026, ADR-096 §7). `None`
    /// (tests, a session without a journal) keeps the old log-only behaviour.
    conflicts: Option<ConflictHandling>,
    /// When the push loop last attempted a pending-delete drain, so a queue that
    /// keeps failing costs one dead round-trip per [`DELETE_DRAIN_INTERVAL`] rather
    /// than one per burst. `None` until the first attempt.
    last_delete_drain: Mutex<Option<Instant>>,
    // `fn() -> Fut` so the consumer is Send + Sync regardless of `Fut` — `Fut` is
    // only ever a return-type witness, never stored (mirrors `EventConsumer`).
    _phantom: PhantomData<fn() -> Fut>,
}

/// Everything [`SupabasePushConsumer::new`] needs to build a consumer. Named
/// fields rather than a long positional list: `token_rx` and `sync_enabled_rx`
/// are both `watch::Receiver`s and were adjacent as arguments, so transposing
/// them was a plain typo away. See the [`SupabasePushConsumer`] fields of the
/// same names for what each one carries.
pub struct SupabasePushConsumerParams<F> {
    pub rx: broadcast::Receiver<EventEnvelope>,
    pub echo: Arc<EchoGuard>,
    pub cloud_time: Arc<CloudTimeCache>,
    pub writer: PostgrestWriter,
    pub token_rx: watch::Receiver<String>,
    pub sync_enabled_rx: watch::Receiver<bool>,
    pub fetch: F,
    pub cancel: CancellationToken,
    pub sync_state: Option<Arc<Mutex<SyncStateManager>>>,
    /// Where a losing write is recorded and how the local node is brought into line.
    pub conflicts: Option<ConflictHandling>,
    pub rls_rejection: Option<Arc<Notify>>,
    /// Raised when a live push could not send a change for a reason that may clear
    /// (see [`SupabasePushConsumer::note_push_failed`]).
    pub push_failed: Option<Arc<Notify>>,
    /// Core's built-in items stay on the device; the live push drops their events.
    pub built_in_gate: BuiltInGate,
}

impl<F, Fut> SupabasePushConsumer<F, Fut>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<PushNode>>> + Send,
{
    pub fn new(params: SupabasePushConsumerParams<F>) -> Self {
        let SupabasePushConsumerParams {
            rx,
            echo,
            cloud_time,
            writer,
            token_rx,
            sync_enabled_rx,
            fetch,
            cancel,
            sync_state,
            conflicts,
            rls_rejection,
            push_failed,
            built_in_gate,
        } = params;
        let (queue_tx, queue) = mpsc::unbounded_channel();
        Self {
            rx: Some(rx),
            queue,
            queue_tx: Some(queue_tx),
            queue_depth: Arc::new(QueueDepth::default()),
            echo,
            cloud_time,
            writer,
            token_rx,
            sync_enabled_rx,
            fetch,
            cancel,
            sync_state,
            lost_lww_debounce: LostLwwDebounce::new(LOST_LWW_REPUSH_DEBOUNCE),
            conflicts,
            rls_rejection,
            push_failed,
            built_in_gate,
            last_delete_drain: Mutex::new(None),
            _phantom: PhantomData,
        }
    }

    /// Record a successful live push in sync state so the connect-heal
    /// sweep treats this node as already synced. Delegates to [`record_pushed`].
    async fn mark_pushed(&self, node_id: &str, cloud_version: i64, push: &PushNode) {
        // A confirmed push means this node converged with the cloud — drop any
        // lost-conflict debounce so a following edit isn't needlessly held.
        self.lost_lww_debounce.clear(node_id).await;
        // ... and any earlier RLS refusal of its INSERT no longer counts towards a drop.
        if let Some(conflicts) = &self.conflicts {
            conflicts.rls_insert_cleared(node_id).await;
        }
        record_pushed(
            &self.sync_state,
            node_id,
            cloud_version,
            push.version,
            &push.row,
        )
        .await;
    }

    /// The cloud version a live update of `id` is keyed on. `local_base` is what the
    /// local counter implies (`local.version - 1`), right while the cloud version
    /// follows the local one. It stops following once this device's edit won a
    /// conflict (the rebase wrote one past the cloud's version and the local row kept
    /// its own) or a pull closed a jump of several cloud versions: the cloud then sits
    /// AHEAD of the local counter, and an update keyed on `local_base` would miss and go
    /// round the conflict path on every later edit.
    ///
    /// The cloud's own version of the content this device and the cloud last held in
    /// common is `synced_cloud_version` (recorded with that content by a confirmed push
    /// or a landed pull). It is the base when the local row was edited since it held
    /// that content (`push.version > confirmed_local_version`, with something confirmed
    /// at all) and it is past `local_base`; otherwise the local counter is the base it
    /// always was. A write keyed on it lands only while the cloud row still holds that
    /// content, so it never lands over another device's edit. The sweep mark
    /// (`last_synced_cloud_version`) cannot serve: it is the lower of the two counters.
    ///
    /// A built-in root yielded at first contact records the WORKSPACE's row there, which
    /// this device never held; its live push is left to the sweep before this is reached
    /// (`first_contact_held_back`), and the hold ends only when a push or a pull records
    /// a version this device does hold.
    async fn occ_base(&self, id: &str, push: &PushNode, local_base: i64) -> i64 {
        let Some(state) = &self.sync_state else {
            return local_base;
        };
        let st = state.lock().await;
        let Some(entry) = st.get_node_state(id) else {
            return local_base;
        };
        let synced = i64::try_from(entry.synced_cloud_version).unwrap_or(0);
        let confirmed = i64::try_from(entry.confirmed_local_version).unwrap_or(i64::MAX);
        if confirmed > 0 && push.version > confirmed && synced > local_base {
            synced
        } else {
            local_base
        }
    }

    /// Tell the session's owner a write was refused by row-level security. The
    /// owner re-reads the person's workspace status: a removed or suspended identity
    /// is refused on every write, and only that status says which.
    fn note_rls_rejection(&self) {
        if let Some(notify) = &self.rls_rejection {
            notify.notify_one();
        }
    }

    /// Tell the sweep a change could not be sent for a reason that may clear (the cloud
    /// refused the connection or answered 5xx, or the change was handed to the sweep):
    /// the sweep arms a backed-off retry. Not raised for a refusal of the person's
    /// access, which is not a fault and has its own signal.
    fn note_push_failed(&self) {
        if let Some(notify) = &self.push_failed {
            notify.notify_one();
        }
    }

    /// Is `node_id` a built-in root held back at a first-contact yield? See
    /// [`SyncStateManager::first_contact_text_held_back`]. No sync-state handle: no.
    async fn first_contact_held_back(&self, node_id: &str) -> bool {
        let Some(state) = &self.sync_state else {
            return false;
        };
        state.lock().await.first_contact_text_held_back(node_id)
    }

    /// Has `node_id` ever landed a confirmed push? See [`node_has_prior_sync`]
    /// for what counts. No sync-state handle (tests / a session without one)
    /// can't distinguish create-race from delete, so it defaults to "not
    /// previously synced" — the pre-existing re-insert behavior.
    async fn previously_synced(&self, node_id: &str) -> bool {
        let Some(state) = &self.sync_state else {
            return false;
        };
        node_has_prior_sync(state.lock().await.get_node_state(node_id))
    }

    /// The acting user's current access-token JWT, read fresh from the bus so
    /// refreshes take effect on the very next write.
    fn token(&self) -> String {
        self.token_rx.borrow().clone()
    }

    /// Run until cancelled or the broadcast sender drops. Recoverable errors are
    /// logged and the loop continues — the reconnect/reconciliation path is
    /// responsible for ensuring nothing is permanently dropped.
    ///
    /// A dedicated intake task moves events off the broadcast into an unbounded queue
    /// the moment they arrive, so a push that is slow or stuck (an offline network, a
    /// long retry) cannot make the 4096-slot broadcast buffer overrun while the
    /// consumer is busy. Nothing the consumer is handling can skip a local delete.
    ///
    /// Residual risk: the intake task itself can only lag if it is starved while more
    /// than the buffer's capacity of events is emitted, and then the skipped events
    /// are gone (it logs a lag at error level). A skipped delete is not in the
    /// pending-delete outbox and the reconciliation sweep walks the local snapshot, so
    /// nothing in the event path can find it. The sweep recovers it from the record of
    /// synced ids (`SyncStateManager::lost_deletes`, parked by [`park_lost_deletes`]):
    /// a note the cloud was seen to hold that the store no longer has. That record is
    /// separate from the per-node sync marks, which are not pruned when a note goes
    /// away, and is dropped when the database is not the one recorded.
    pub async fn run(mut self) {
        info!("supabase push consumer started");
        // Share the count of unhandled events with the sync state, which the lost-delete
        // recovery reads. A consumer that starts has nothing in flight.
        if let Some(state) = &self.sync_state {
            let gauge = state.lock().await.intake_pending_handle();
            gauge.store(0, std::sync::atomic::Ordering::Relaxed);
            self.queue_depth = Arc::new(QueueDepth(gauge));
        }
        let pump = self.start_intake();
        loop {
            // Block for the first event of the next burst (or shutdown).
            let first = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    info!("supabase push consumer: cancelled");
                    // Deletes still queued for this consumer were never handled.
                    let queued = self.drain_queued(pump).await;
                    self.park_unhandled_deletes(&queued).await;
                    return;
                }
                event = self.queue.recv() => match event {
                    Some(ev) => ev,
                    None => {
                        info!("supabase push consumer: broadcast closed, stopping");
                        return;
                    }
                },
            };

            // Drain the rest of the already-queued burst without blocking, then
            // coalesce repeated same-node upserts to a single latest-state push. A
            // rapid edit that arrives faster than pushes complete piles up in the
            // broadcast buffer while the previous push is in flight; draining it here
            // collapses that write amplification. There is no artificial delay, so a
            // single spaced edit keeps its current push latency.
            // One burst is capped; the rest stays queued, in order, for the next one.
            let batch = take_burst(&mut self.queue, first, MAX_BURST_EVENTS);
            // Counted out only once the burst is handled: an event being handled may be
            // the delete that explains a missing note.
            let _burst = BurstCount {
                depth: self.queue_depth.clone(),
                len: batch.len(),
            };

            // Consent gate: with sync disabled (signed in, not yet opted in)
            // nothing may leave the device. Drop the burst — the nodes stay
            // locally unsynced, and the EnableSync bump kicks an immediate full
            // sweep that uploads them if/when the user consents.
            if !*self.sync_enabled_rx.borrow() {
                debug!(
                    dropped = batch.len(),
                    "supabase push: sync disabled — withholding local events until consent"
                );
                continue;
            }

            // A note created again under the id of a delete still owed is a new note: the
            // owed delete must not reach it. Cleared before the drain below can send it.
            for env in &batch {
                self.forget_owed_delete_of_created(env).await;
                // Coalescing below may fold a chat's creation into its later update, which
                // is not a creation: record the chat from the burst as it was drained.
                if matches!(env.event, DomainEvent::NodeCreated { .. }) {
                    let withheld = self.withheld_by_chat_policy(&env.event).await;
                    self.record_chat_created_here(env, withheld);
                }
            }

            // Drain any delete the cloud never received before pushing this burst.
            // The connect-heal sweep drains it too, but only fires on connect / a
            // local node-create / an opt-in — so on a session that stays connected
            // through a transient 5xx this is what actually re-sends the delete.
            self.drain_pending_deletes().await;

            let mut pending = coalesce_push_batch(batch).into_iter();
            while let Some(env) = pending.next() {
                // Stay responsive to shutdown mid-burst. An unpushed create or edit is
                // recovered by the connect-heal reconciliation sweep, but a delete is
                // not (the node is gone from the local snapshot the sweep walks), so
                // the deletes of the rest of the burst are parked in the outbox first.
                if self.cancel.is_cancelled() {
                    info!("supabase push consumer: cancelled mid-burst");
                    let mut unhandled = vec![env];
                    unhandled.extend(pending);
                    unhandled.extend(self.drain_queued(pump).await);
                    self.park_unhandled_deletes(&unhandled).await;
                    // The burst being handled leaves with the consumer and is counted out
                    // by `_burst` as it drops, like the events still queued.
                    return;
                }
                if let Err(e) = self.handle_event(env).await {
                    self.note_push_failed();
                    if !crate::auth::is_repeat_of_open_expiry(&format!("{e:#}")) {
                        error!(error = %e, "supabase push: event handler errored");
                    }
                }
            }
        }
    }

    /// Start the intake task: it moves every broadcast event into the queue the
    /// consumer reads, in order, and on cancel takes what is still buffered before it
    /// ends. The handle is joined by [`Self::drain_queued`].
    fn start_intake(&mut self) -> tokio::task::JoinHandle<()> {
        let mut rx = self.rx.take().expect("the intake starts once");
        let tx = self.queue_tx.take().expect("the intake starts once");
        let cancel = self.cancel.clone();
        let depth = self.queue_depth.clone();
        tokio::spawn(async move {
            let count_in = |depth: &QueueDepth| {
                if let Some(level) = depth.pushed() {
                    warn!(
                        level,
                        "supabase push: the intake queue reached {level} events"
                    );
                }
            };
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    event = rx.recv() => match event {
                        Ok(ev) => {
                            count_in(&depth);
                            if tx.send(ev).is_err() {
                                return;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            error!(missed = n, "supabase push: the intake lagged behind the broadcast — the reconciliation sweep recovers missed upserts, but a missed delete is not recovered (the sweep walks the local snapshot)");
                        }
                        Err(broadcast::error::RecvError::Closed) => return,
                    },
                }
            }
            // Cancelled: hand over what is still buffered so the consumer can park it.
            loop {
                match rx.try_recv() {
                    Ok(ev) => {
                        count_in(&depth);
                        let _ = tx.send(ev);
                    }
                    Err(broadcast::error::TryRecvError::Lagged(n)) => {
                        error!(missed = n, "supabase push: the intake lagged while draining on shutdown — a missed delete is not recovered");
                    }
                    Err(_) => return,
                }
            }
        })
    }

    /// Every event not yet handled, once the intake has handed over what the broadcast
    /// still held (it ends when the consumer is cancelled).
    async fn drain_queued(&mut self, pump: tokio::task::JoinHandle<()>) -> Vec<EventEnvelope> {
        let _ = pump.await;
        let mut queued = Vec::new();
        while let Ok(ev) = self.queue.try_recv() {
            queued.push(ev);
        }
        self.queue_depth.taken(queued.len());
        queued
    }

    /// Park the cloud delete of every local `NodeDeleted` in `events`, which this
    /// consumer is stopping without having handled. Walked in order so a later create
    /// of the same id (a new note) cancels the owed delete, as in the live path. A
    /// delete that stays on the device (settings node, chat policy) or came from the
    /// cloud is not parked. Persisted once.
    async fn park_unhandled_deletes(&self, events: &[EventEnvelope]) {
        let Some(state) = &self.sync_state else {
            return;
        };
        if !*self.sync_enabled_rx.borrow() {
            return;
        }
        let mut parked = false;
        for env in events {
            match &env.event {
                DomainEvent::NodeCreated { .. } => self.forget_owed_delete_of_created(env).await,
                DomainEvent::NodeDeleted { id, .. } => {
                    if touches_device_local_state(&env.event)
                        || EchoGuard::is_own_event(env.metadata.source_client_id.as_deref())
                        || self.withheld_by_chat_policy(&env.event).await
                        // A delete the gate withholds (a device-only item, the body of a seeded
                        // root, or a seeded root, whose deletion is never sent: core recreates
                        // it, and a sent delete would remove it for the whole workspace) is
                        // dropped; a node the store could not classify is owed, as in the live
                        // path.
                        || self.built_in_gate.judge_node(id).await == BuiltInVerdict::BuiltIn
                    {
                        continue;
                    }
                    let mut st = state.lock().await;
                    if st
                        .local_seed_person_id()
                        .is_some_and(|seed| event_mentions_node(&env.event, seed))
                    {
                        continue;
                    }
                    st.mark_pending_delete(strip_thing(id));
                    parked = true;
                }
                _ => {}
            }
        }
        if parked {
            if let Err(e) = state.lock().await.save() {
                warn!(error = %e, "supabase push: could not persist the pending-delete outbox on shutdown");
            }
        }
    }

    /// Record a chat (or something under one) created by a local writer as created in
    /// this database, given that the chat judgement `withheld` has just classified it (no
    /// lookup). Reports whether it was newly recorded. A node the pull applied carries the
    /// sync service's origin tag and is never recorded.
    fn record_chat_created_here(&self, envelope: &EventEnvelope, withheld: bool) -> bool {
        let DomainEvent::NodeCreated { node_id, .. } = &envelope.event else {
            return false;
        };
        withheld
            && !EchoGuard::is_own_event(envelope.metadata.source_client_id.as_deref())
            && self
                .writer
                .chat_gate()
                .note_created_here_if_chat(strip_thing(node_id))
    }

    async fn handle_event(&self, envelope: EventEnvelope) -> Result<()> {
        // The settings node and its `has_role` edge stay on the device (ADR-083 §2).
        if touches_device_local_state(&envelope.event) {
            debug!("supabase push skip: the settings node and its edges stay on the device");
            return Ok(());
        }
        // A delete whose node could not be classified because the local store is
        // unreadable is owed to the cloud if the node turns out to be the person's own,
        // and nothing else would rediscover it (the node is gone locally): park it in
        // the outbox, which asks again once the store answers. A withheld delete (a
        // device-only item, a seeded body, a seeded root) is never sent: the gate knows
        // those ids from the store, so it still withholds them once the node is gone.
        // Only for a delete that is the person's own event and that the chat policy
        // permits: a chat's unclassified delete is deliberately never queued (a retry
        // could not tell it from an ordinary node), and a cloud-originated delete is
        // never echoed back.
        if let DomainEvent::NodeDeleted { id, node_type } = &envelope.event {
            if !EchoGuard::is_own_event(envelope.metadata.source_client_id.as_deref())
                && !self.withheld_by_chat_policy(&envelope.event).await
                && self.built_in_gate.judge_node(id).await == BuiltInVerdict::Unknown
            {
                let _ = node_type;
                warn!(
                    node_id = %id,
                    "supabase push skip delete: the local store could not be read, queued for retry"
                );
                self.queue_delete_retry(id).await;
                return Ok(());
            }
        }
        // A delete queued earlier in this same burst is cleared by a later create of the id.
        self.forget_owed_delete_of_created(&envelope).await;
        // An AI chat, anything under one, and any edge touching one stays on the
        // device unless the person switched chat sync on (ADR-085 §3). This is the
        // live path's candidate filter; the writer holds the same line again.
        let mut withheld = self.withheld_by_chat_policy(&envelope.event).await;
        // A chat (or something under one) created by a local writer is recorded as
        // created in this database: the only chats this device first-uploads (ADR-085
        // §5). A newly recorded chat is judged again, now admitted.
        if self.record_chat_created_here(&envelope, withheld) {
            withheld = self.withheld_by_chat_policy(&envelope.event).await;
        }
        if withheld {
            debug!("supabase push skip: an AI chat (or something under one) stays on the device");
            return Ok(());
        }
        // Core's built-in items (seeded schemas, skills, plays, queries, native tools
        // and the text filed under them) stay on the device (ADR-037), and so does any
        // edge with one at either end: the cloud holds no built-ins, so the edge would
        // fail its foreign key. Editing a seeded item, a seed reconcile after a core
        // upgrade or a reset all raise events for these nodes.
        if self.withheld_as_built_in(&envelope.event).await {
            debug!("supabase push skip: a built-in item (or an edge to one) stays on the device");
            return Ok(());
        }
        // A member's local seeded person is never pushed: the member binds the
        // workspace person node `add_person` created, not this one.
        if let Some(state) = &self.sync_state {
            let seed = state
                .lock()
                .await
                .local_seed_person_id()
                .map(str::to_string);
            if seed.is_some_and(|seed| event_mentions_node(&envelope.event, &seed)) {
                debug!("supabase push skip: the member's local seeded person stays on the device");
                return Ok(());
            }
        }
        let source = envelope.metadata.source_client_id.clone();
        match envelope.event {
            DomainEvent::NodeCreated { node_id, .. } | DomainEvent::NodeUpdated { node_id, .. } => {
                self.handle_node_upsert(node_id, source).await
            }
            DomainEvent::NodeDeleted { id, node_type } => {
                self.handle_node_delete(id, &node_type, source).await
            }
            DomainEvent::RelationshipCreated { relationship }
            | DomainEvent::RelationshipUpdated { relationship } => {
                self.handle_rel_upsert(relationship, source).await
            }
            DomainEvent::RelationshipDeleted {
                from_id,
                to_id,
                relationship_type,
                ..
            } => {
                self.handle_rel_delete(&from_id, &to_id, &relationship_type, source)
                    .await
            }
            // A background-import failure is local UI-notification-facing —
            // it reports that an already-acknowledged create didn't finish
            // populating, not a node/relationship mutation. There is nothing
            // for the push path to upsert or delete: the (empty) root node
            // this event names already went through its own NodeCreated,
            // and any content that DID land already went through its own
            // NodeUpdated/RelationshipCreated events, each pushed normally.
            DomainEvent::BackgroundImportFailed { .. } => Ok(()),
        }
    }

    /// Does this domain event concern something that stays on the device (a device-only
    /// item, the body filed beneath a seeded root, a seeded root's deletion, a root a
    /// member's bind holds back), or an edge with such a node at either end?
    async fn withheld_as_built_in(&self, event: &DomainEvent) -> bool {
        let gate = &self.built_in_gate;
        match event {
            DomainEvent::NodeCreated { node_id, .. } | DomainEvent::NodeUpdated { node_id, .. } => {
                gate.withholds_node(node_id).await
            }
            DomainEvent::NodeDeleted { id, .. } => gate.withholds_node(id).await,
            DomainEvent::RelationshipCreated { relationship }
            | DomainEvent::RelationshipUpdated { relationship } => {
                gate.withholds_edge(&relationship.from_id, &relationship.to_id)
                    .await
            }
            DomainEvent::RelationshipDeleted { from_id, to_id, .. } => {
                gate.withholds_edge(from_id, to_id).await
            }
            DomainEvent::BackgroundImportFailed { .. } => false,
        }
    }

    /// Does this domain event concern an AI chat, something under one, or an edge
    /// with such a node at either end, while chat sync is off?
    async fn withheld_by_chat_policy(&self, event: &DomainEvent) -> bool {
        let gate = self.writer.chat_gate();
        let permitted = match event {
            DomainEvent::NodeCreated { node_id, node_type }
            | DomainEvent::NodeUpdated {
                node_id, node_type, ..
            } => {
                gate.permits(Subject::Node {
                    id: strip_thing(node_id),
                    node_type: Some(node_type),
                })
                .await
            }
            DomainEvent::NodeDeleted { id, node_type } => {
                gate.permits(Subject::Node {
                    id: strip_thing(id),
                    node_type: Some(node_type),
                })
                .await
            }
            DomainEvent::RelationshipCreated { relationship }
            | DomainEvent::RelationshipUpdated { relationship } => {
                gate.permits(Subject::Edge {
                    from: strip_thing(&relationship.from_id),
                    to: strip_thing(&relationship.to_id),
                })
                .await
            }
            DomainEvent::RelationshipDeleted { from_id, to_id, .. } => {
                gate.permits(Subject::Edge {
                    from: strip_thing(from_id),
                    to: strip_thing(to_id),
                })
                .await
            }
            DomainEvent::BackgroundImportFailed { .. } => true,
        };
        !permitted
    }

    async fn handle_node_upsert(&self, node_id: String, source: Option<String>) -> Result<()> {
        // L1: origin-tag check before any DB / network work.
        if EchoGuard::is_own_event(source.as_deref()) {
            debug!(node_id, "supabase push skip: L1 origin tag = sync-service");
            return Ok(());
        }

        // The retired default collection's local row never goes to the cloud.
        if node_id == crate::push::LEGACY_DEFAULT_COLLECTION_ID {
            debug!(
                node_id,
                "supabase push skip: retired default collection stays local"
            );
            return Ok(());
        }

        // Break the self-feeding conflict loop: a node whose push just lost LWW had
        // its local edit journaled and its local node replaced. Re-pushing it right
        // away would only re-conflict, a churn that amplifies off a re-pull storm.
        // Suppress that immediate re-push; the window expires (a real later edit
        // still pushes) and the reconciliation sweep re-pushes anything this
        // happened to gate.
        if self.lost_lww_debounce.suppress_repush(&node_id).await {
            debug!(node_id, "supabase push skip: just lost a conflict — debouncing re-push to break the conflict loop");
            // The edit is withheld, not sent: ask the sweep to arm its backed-off retry so
            // a person's own edit inside the window still reaches the cloud.
            self.note_push_failed();
            return Ok(());
        }

        let Some(push) = (self.fetch)(node_id.clone()).await? else {
            debug!(node_id, "supabase push skip: node gone locally");
            return Ok(());
        };

        // L2: version cache. If the version we're about to push matches a recent
        // local-write echo, we're pushing our own pull-applied write — skip.
        //
        // Load-bearing invariant: the pull path records the version the LOCAL row
        // landed at, never the cloud version the change carried (see
        // [`crate::pull::supabase::ApplySupabase::apply`]). Local versions only ever
        // increase, so a version the pull already wrote is one no future user edit
        // can reach — which is what makes this check incapable of swallowing a
        // genuine edit. A cloud-space key has no such property: one apply can close a
        // multi-version cloud jump, leaving the local row below the cloud number and
        // the user's own next edits walking straight onto it.
        let v = push.version;
        if v >= 0 && self.echo.is_local_echo(&node_id, v as u64) {
            debug!(node_id, version = v, "supabase push skip: L2 local-echo");
            return Ok(());
        }

        // A built-in root yielded to the workspace's row at first contact still holds the
        // person's own text, and this device never held the workspace's. Writing the edit
        // here would replace the workspace's text with no copy of it anywhere, so the edit
        // is left to the sweep, which saves that text on this device before its write.
        if self.first_contact_held_back(&node_id).await {
            debug!(
                node_id,
                "supabase push skip: built-in root held back at first contact — left to the sweep"
            );
            self.note_push_failed();
            return Ok(());
        }

        match push.expected_cloud_version {
            None => {
                // First push: atomic node + member_of into the node's collection; a root
                // that names none goes in unfiled (a plain row, no edge, open to every
                // active member).
                let collection = push.collection_id.as_deref().unwrap_or_default();
                let outcome = self
                    .writer
                    .insert_new_node(
                        &self.token(),
                        &push.row,
                        collection,
                        push.version,
                        &push.local_parent_id,
                        push.local_parent_order,
                    )
                    .await?;
                match outcome {
                    InsertNodeOutcome::Inserted { cloud_version } => {
                        debug!(node_id, cloud_version, "supabase push: inserted");
                        self.mark_pushed(&node_id, cloud_version, &push).await;
                        // A root went in with its membership (a child has none, and
                        // neither has a contact: a person goes in as a plain row).
                        // (An unfiled root went in with none: nothing to record.)
                        if matches!(push.local_parent_id, LocalParent::Root)
                            && !push
                                .row
                                .get("node_type")
                                .and_then(Value::as_str)
                                .is_some_and(crate::node_kinds::is_person)
                        {
                            if let Some(collection) =
                                crate::push::named_collection(Some(collection))
                            {
                                record_member_of(&self.sync_state, collection, &node_id).await;
                            }
                        }
                    }
                    // A row with this id was already in cloud, and this push wrote
                    // nothing to it. Record NO push: claiming a sync at a version
                    // the cloud row does not hold is what hid such a node from the
                    // connect-heal sweep. Leaving it unsynced routes it to that
                    // sweep, which probes the cloud row and reconciles under LWW.
                    InsertNodeOutcome::AlreadyPresent => {
                        // Only the sweep reconciles it, and nothing else would ask for one.
                        self.note_push_failed();
                        debug!(
                            node_id,
                            "supabase push: cloud already holds this id — membership ensured, \
                             row untouched; deferring reconciliation to the connect-heal sweep"
                        )
                    }
                    // An INSERT 0-rows is an RLS rejection (stranger / lost access),
                    // not an OCC conflict — there's nothing to rebase onto. The local
                    // node is dropped like a lost-access subtree and the edit is
                    // journaled with cause `rls` (ADR-096 §7).
                    InsertNodeOutcome::RlsRejected => {
                        warn!(node_id, "supabase push: insert RLS-rejected");
                        self.note_rls_rejection();
                        self.handle_rls_insert_rejected(&node_id, &push).await;
                    }
                    // 42501 that is NOT a row-level-security policy refusal (a missed
                    // GRANT, a schema not exposed yet): a deployment fault, never a
                    // reason to touch the local node. Retried on the next event/sweep.
                    InsertNodeOutcome::PermissionDenied => {
                        self.note_push_failed();
                        warn!(node_id, "supabase push: insert denied (42501, not an RLS policy refusal) — local node untouched, will retry")
                    }
                }
            }
            Some(local_base) => {
                // After this device's edit won a conflict, the cloud row sits at the
                // version the rebase wrote, past anything the local counter implies:
                // key the write on that version, so the next edit does not miss and
                // go round the conflict path again.
                let expected = self.occ_base(&node_id, &push, local_base).await;
                let outcome = self
                    .writer
                    .update_node(
                        &self.token(),
                        &node_id,
                        &push.row,
                        expected,
                        next_cloud_version(push.version, expected),
                    )
                    .await?;
                match outcome {
                    WriteOutcome::Applied { cloud_version } => {
                        debug!(node_id, cloud_version, "supabase push: updated");
                        self.mark_pushed(&node_id, cloud_version, &push).await;
                    }
                    // OCC miss / RLS reject / absent — probe cloud and run the
                    // ConflictResolver (T8) to rebase-and-re-push or surface a loss.
                    WriteOutcome::NotApplied => {
                        self.resolve_update_conflict(&node_id, &push, expected, local_base)
                            .await;
                    }
                }
            }
        }
        Ok(())
    }

    /// Disambiguate a `NotApplied` UPDATE by probing the live cloud version and
    /// running the [`ConflictResolver`] (ADR-026 LWW):
    ///
    /// - cloud advanced past `base` → **ContentOnly** → rebase the local patch on
    ///   the current cloud version and re-push once (local content wins).
    /// - cloud row absent after a prior sync → the cloud delete wins; the edit is
    ///   journaled (`delete_wins`) and the local node dropped.
    /// - cloud advanced past `base` and the cloud time is later → the cloud wins;
    ///   the edit is journaled (`occ`) and the local node replaced by the cloud one.
    /// - cloud unchanged at `base` → not an OCC conflict: the database refused the
    ///   write (RLS). The cloud version replaces the local node and the edit is
    ///   journaled with cause `rls`.
    ///
    /// One re-push attempt only: if the rebase also misses (cloud moved again),
    /// the next domain event or the reconciliation sweep (T10) picks it up rather
    /// than spinning here.
    ///
    /// `base` is the cloud version the missed write was keyed on; `local_base` the
    /// one the local counter implied (`local.version - 1`). They differ after this
    /// device's edit won a conflict (see [`Self::occ_base`]).
    async fn resolve_update_conflict(&self, id: &str, push: &PushNode, base: i64, local_base: i64) {
        self.resolve_update_conflict_once(id, push, base, local_base, true)
            .await;
    }

    /// [`Self::resolve_update_conflict`]. When the row turns out to have moved while the
    /// refusal check ran, `may_redecide` allows ONE more pass against the row as it now
    /// is: the pull never replaces a local edit that wins on the clocks, so without it a
    /// device whose write the database refused would keep its own text for good.
    async fn resolve_update_conflict_once(
        &self,
        id: &str,
        push: &PushNode,
        base: i64,
        local_base: i64,
        may_redecide: bool,
    ) {
        let cloud = match self.writer.probe_node(&self.token(), id).await {
            Ok(Some(p)) => p,
            Ok(None) => {
                // A row the update could not see is also what row-level security
                // returns to an identity that lost access.
                self.note_rls_rejection();
                // Cloud row ABSENT on an UPDATE. Two situations land here and must
                // be told apart (ADR-042 delete-wins):
                //
                // - create-race: the node was created and then typed into fast, so
                //   its local version bumped past 1 before its create event was
                //   pushed — build_fetch then read version>1, took the UPDATE path,
                //   and the node was never inserted at all. It has no prior
                //   successful sync recorded, so re-inserting is correct.
                // - genuine cloud hard-delete: the node WAS previously synced (sync
                //   state remembers a `last_synced_cloud_version > 0`) and the row is
                //   now gone. Re-inserting here would resurrect a node the delete
                //   path meant to keep dead, so the local node is NOT re-inserted
                //   (an empty probe is treated as lost visibility, below).
                if self.previously_synced(id).await {
                    // An empty probe is NOT a confirmed delete: nothing is
                    // hard-deleted in the cloud (a delete is a tombstone row, which
                    // the probe returns), so an absent row almost always means RLS
                    // can no longer see it. Leave the local node and its subtree
                    // alone; a real tombstone arrives through the pull, and the
                    // membership reconcile removes what access loss orphans.
                    warn!(node_id = id, "supabase push conflict: cloud row not visible after a prior sync — local node kept (not a confirmed delete)");
                    // Debounce the immediate re-push like the LWW branch below, so a
                    // resolution can't feed itself into a churn.
                    self.lost_lww_debounce.note_loss(id).await;
                    return;
                }
                {
                    let collection = push.collection_id.as_deref().unwrap_or_default();
                    match self
                        .writer
                        .insert_new_node(
                            &self.token(),
                            &push.row,
                            collection,
                            push.version,
                            &push.local_parent_id,
                            push.local_parent_order,
                        )
                        .await
                    {
                        Ok(InsertNodeOutcome::Inserted { cloud_version }) => {
                            debug!(
                                node_id = id,
                                cloud_version,
                                "supabase push: re-inserted node after cloud-absent (create race)"
                            );
                            self.mark_pushed(id, cloud_version, push).await;
                        }
                        // The row reappeared between the probe and the re-insert (a
                        // concurrent create). Nothing of ours was written, so record
                        // no push — the connect-heal sweep reconciles the two rows.
                        Ok(InsertNodeOutcome::AlreadyPresent) => {
                            warn!(node_id = id, "supabase push: re-insert raced a concurrent create — cloud row present and untouched")
                        }
                        Ok(InsertNodeOutcome::RlsRejected) => {
                            warn!(node_id = id, "supabase push: re-insert RLS-rejected");
                            self.handle_rls_insert_rejected(id, push).await;
                        }
                        Ok(InsertNodeOutcome::PermissionDenied) => {
                            warn!(node_id = id, "supabase push: re-insert denied (42501, not an RLS policy refusal) — local node untouched")
                        }
                        Err(e) => {
                            self.note_push_failed();
                            error!(error = %e, node_id = id, "supabase push: re-insert after cloud-absent errored")
                        }
                    }
                }
                return;
            }
            Err(e) => {
                self.note_push_failed();
                error!(error = %e, node_id = id, "supabase push conflict: probe failed");
                return;
            }
        };

        // The local side in the base's own counter: the version this write puts in the
        // cloud. The base can be the cloud's recorded version, above the local counter
        // (see `occ_base`), and it was chosen only for an edit made since, so the local
        // side has changed past it; the raw local number would read as unchanged and a
        // newer edit from another device as no conflict at all.
        let local_info = conflict_info(
            id,
            next_cloud_version(push.version, base),
            push.local_modified_at,
            false, // a local push is never a delete
            push.local_parent_id.for_comparison(),
        );
        let cloud_modified_at =
            authoritative_cloud_time(&self.cloud_time, id, cloud.version, cloud.modified_at);
        let cloud_info = conflict_info(
            id,
            cloud.version,
            cloud_modified_at,
            cloud.is_deleted, // tombstone → DeleteConflict (cloud-delete wins)
            cloud.parent_id.clone(),
        );
        let base_version = cloud_version_for_echo(base, id);
        // Content and place are merged separately (see `crate::merge`): a move and a
        // text edit made apart touch different fields and both stand. Only a write the
        // cloud took past the base can be one of those; everything else is the
        // ordinary resolution below.
        let content_merge = if !cloud.is_deleted
            && ConflictResolver::detect(&local_info, &cloud_info, base_version).is_some()
        {
            self.content_merge(id, push, &cloud).await
        } else {
            None
        };
        let resolution = match content_merge {
            // The cloud holds what this device last synced: only this device edited the
            // content, so it stands whatever the clocks say.
            Some(ContentMerge::PushLocal) => ResolutionOutcome::PushMerged {
                target_version: cloud_version_for_echo(cloud.version, id),
            },
            // This device edited nothing the cloud lacks (its version moved by a move,
            // not a text edit): the cloud's content stands and nothing is lost.
            Some(ContentMerge::TakeCloud) => {
                self.take_cloud_content(id, push, &cloud).await;
                return;
            }
            // The text is the same on both sides, so there is nothing to push or to
            // lose: only the place can differ, and that is decided from the parent
            // edges. The cloud already holds this device's content at its version.
            Some(ContentMerge::Same) => {
                let converged = self.settle_structure(id, push, &cloud).await;
                if converged {
                    self.mark_pushed(id, cloud.version, push).await;
                } else {
                    record_confirmed_only(&self.sync_state, id, push.version).await;
                }
                return;
            }
            Some(ContentMerge::Conflict) | None => {
                ConflictResolver::detect_and_resolve(&local_info, &cloud_info, base_version)
            }
        };
        match resolution {
            ResolutionOutcome::NoConflict => {
                // Single-writer catch-up (the "trailing words don't sync" bug).
                // Our OCC base = local.version-1 overshot cloud because rapid
                // keystrokes bumped the local version many times between network
                // round-trips, so cloud fell behind and every UPDATE missed (0
                // rows). NoConflict means cloud holds OUR OWN earlier write (not a
                // foreign edit), so re-push the LATEST content onto cloud's actual
                // version — cloud catches up to local in one write. Without this,
                // cloud freezes at the last-matched version and all later edits are
                // permanently dropped (each retry reads an even-higher local
                // version, so the base only overshoots further).
                if cloud.version < base {
                    match self
                        .writer
                        .update_node(
                            &self.token(),
                            id,
                            &push.row,
                            cloud.version,
                            next_cloud_version(push.version, cloud.version),
                        )
                        .await
                    {
                        Ok(WriteOutcome::Applied { cloud_version }) => {
                            debug!(
                                node_id = id,
                                cloud_version,
                                from = cloud.version,
                                "supabase push: caught cloud up to local after rapid edits"
                            );
                            self.mark_pushed(id, cloud_version, push).await;
                        }
                        Ok(WriteOutcome::NotApplied) => debug!(
                            node_id = id,
                            "supabase push: catch-up still 0 rows (cloud moved) — next event/sweep"
                        ),
                        Err(e) => {
                            self.note_push_failed();
                            error!(error = %e, node_id = id, "supabase push: catch-up re-push errored")
                        }
                    }
                } else {
                    // The cloud row sits exactly at our OCC base, so the version
                    // check cannot have missed: the database refused the write
                    // (row-level security). Not a conflict — the cloud version
                    // replaces the local node and the edit is journaled `rls`.
                    //
                    // Only when the local row really is past `base`: a snapshot that
                    // is not ahead of the recorded sync carries no edit to lose.
                    if push.version <= local_base {
                        debug!(node_id = id, base, cloud_version = cloud.version, "supabase push: local snapshot not ahead of the recorded sync — nothing refused");
                        return;
                    }
                    // One retry before concluding anything. A zero-row PATCH followed by
                    // a probe at the base is also what this device's OWN previous
                    // in-flight PATCH landing between the two looks like (rapid typing):
                    // the probe then shows the version that PATCH wrote. Re-issue the
                    // write against the probed version; only a SECOND zero-row result
                    // is a refusal. A transport error is not evidence of a refusal
                    // either: leave the node for the next event or sweep.
                    //
                    // Only when the cloud sits exactly at the base: a row already past it
                    // (an echo of our own newer write) must not be overwritten with an
                    // older local version.
                    if cloud.version == base {
                        match self
                            .writer
                            .update_node(
                                &self.token(),
                                id,
                                &push.row,
                                cloud.version,
                                next_cloud_version(push.version, cloud.version),
                            )
                            .await
                        {
                            Ok(WriteOutcome::Applied { cloud_version }) => {
                                debug!(
                                    node_id = id,
                                    cloud_version,
                                    "supabase push: zero-row update applied on retry (raced our own earlier write) — no refusal"
                                );
                                self.mark_pushed(id, cloud_version, push).await;
                                return;
                            }
                            Ok(WriteOutcome::NotApplied) => {}
                            Err(e) => {
                                self.note_push_failed();
                                error!(error = %e, node_id = id, "supabase push: retry after a zero-row update errored — not treated as a refusal");
                                return;
                            }
                        }
                        // Zero rows again. A second zero-row result is also what a
                        // write landing after the first probe looks like (a foreign edit
                        // or our own next PATCH), so look again: only a row STILL at the
                        // base, live, is a refusal; anything else is the OCC/LWW path's
                        // to decide on the next event or sweep.
                        match self.writer.probe_node(&self.token(), id).await {
                            Ok(Some(p)) if p.version == cloud.version && !p.is_deleted => {}
                            other => {
                                debug!(node_id = id, probe = ?other.as_ref().map(|o| o.as_ref().map(|p| p.version)), "supabase push: the cloud row moved during the retry — not a refusal; deciding again against the row as it is now");
                                if may_redecide {
                                    Box::pin(self.resolve_update_conflict_once(
                                        id, push, base, local_base, false,
                                    ))
                                    .await;
                                }
                                return;
                            }
                        }
                    }
                    self.replace_refused_update(id, push, base, cloud.version, cloud_modified_at)
                        .await;
                }
            }
            ResolutionOutcome::PushMerged { target_version } => {
                // Local won the tie-break (≥ cloud modified_at). Re-push the local
                // patch rebased onto the current cloud version. The content
                // update_node carries content/properties/version/modified_at only;
                // for a `StructuralAndContent` win the local *move* (a changed
                // has_child parent) must be re-propagated separately — see
                // `repush_parent_move` below.
                let target = target_version as i64;
                match self
                    .writer
                    .update_node(&self.token(), id, &push.row, target, target + 1)
                    .await
                {
                    Ok(WriteOutcome::Applied { cloud_version }) => {
                        debug!(
                            node_id = id,
                            cloud_version,
                            "supabase push: conflict resolved (LWW rebase — local newer)"
                        );
                        // The content patch landed. The place is decided apart from the
                        // content, by the parent edges' own times (`settle_structure`):
                        // winning the text does not win a move the other side made
                        // later, and losing it does not lose this side's later move.
                        //
                        // Only mark this node synced once any edge move is known to
                        // have fully converged: a `StaleEdgeMayRemain` result means the
                        // new edge landed but the stale one's delete did not, so a
                        // duplicate `has_child` edge may be live in the cloud. Marking
                        // synced anyway would drop the node from `find_unsynced_nodes`,
                        // and the node staying unsynced is the only thing that gives a
                        // later sweep's `push_children_edges_limited` backstop a chance to
                        // retire the duplicate.
                        let move_converged = self.settle_structure(id, push, &cloud).await;
                        if move_converged {
                            self.mark_pushed(id, cloud_version, push).await;
                        } else {
                            record_confirmed_only(&self.sync_state, id, push.version).await;
                            warn!(
                                node_id = id,
                                cloud_version,
                                "supabase push: has_child edge move did not fully converge (stale edge may remain) — not marking this node synced, so it stays eligible for a later connect-heal sweep's push_children_edges_limited backstop to retire the duplicate"
                            );
                        }
                    }
                    Ok(WriteOutcome::NotApplied) => {
                        // Zero rows is a race (the cloud moved again) or a refusal by the
                        // database. Only a row that is still live at the version the write
                        // was keyed on is a refusal; a refused rebase otherwise leaves both
                        // devices holding their own text for good.
                        match self.writer.probe_node(&self.token(), id).await {
                            Ok(Some(p)) if p.version == target && !p.is_deleted => {
                                self.replace_refused_update(
                                    id,
                                    push,
                                    base,
                                    p.version,
                                    authoritative_cloud_time(&self.cloud_time, id, p.version, p.modified_at),
                                )
                                .await;
                            }
                            _ => warn!(
                                node_id = id,
                                "supabase push: rebase re-push still 0 rows (cloud moved again) — deferring to next event / sweep"
                            ),
                        }
                    }
                    Err(e) => {
                        self.note_push_failed();
                        error!(error = %e, node_id = id, "supabase push: rebase re-push errored")
                    }
                }
            }
            ResolutionOutcome::CloudWins { reason } => {
                // Single-writer self-echo guard. LWW chose the cloud because its
                // `modified_at` is newer — but if the cloud row at this version is
                // our OWN earlier push (a later keystroke reached the cloud first,
                // so this push carries a stale older snapshot), there is no foreign
                // edit to preserve. The cloud already holds our newer content, so
                // drop the stale snapshot rather than surface a spurious conflict
                // and journal a superseded edit on every rapid keystroke.
                //
                // A genuine remote edit bumps the cloud version past anything we
                // pushed, so `is_own_cloud_write` is false and the real conflict
                // still recovers — no risk of dropping a foreign edit.
                if !cloud.is_deleted
                    && self
                        .echo
                        .is_own_cloud_write(id, cloud_version_for_echo(cloud.version, id))
                {
                    debug!(
                        node_id = id,
                        cloud_version = cloud.version,
                        "supabase push: dropped stale self-echo snapshot (our own newer edit already in cloud) — not a conflict"
                    );
                } else {
                    warn!(node_id = id, %reason, "supabase push conflict: cloud wins (newer remote edit or delete) — the local edit is journaled");
                    // Remember the loss so the replacement this provokes isn't
                    // pushed straight back into the same conflict.
                    self.lost_lww_debounce.note_loss(id).await;
                    // A tombstone is journaled (`delete_wins`) by the pull apply,
                    // which removes the local node and still holds its content;
                    // doing it here too would record the same loss twice. A live
                    // cloud row that is newer is an `occ` loss.
                    if !cloud.is_deleted {
                        if let Some(conflicts) = &self.conflicts {
                            let edit = losing_edit(id, ConflictCause::Occ, push, Some(base))
                                .winning(Some(cloud.version), Some(cloud_modified_at));
                            conflicts
                                .resolve_at(edit, LocalAction::ReplaceWithCloud, Some(push.version))
                                .await;
                        }
                        // The text lost, the place is a separate question: a move made
                        // here after the cloud's parent edge was written still stands.
                        self.settle_structure(id, push, &cloud).await;
                    }
                }
            }
        }
    }

    /// The database refused this device's update of a live row that did not move: the
    /// cloud version replaces the local node and the edit is journaled `rls`.
    async fn replace_refused_update(
        &self,
        id: &str,
        push: &PushNode,
        base: i64,
        cloud_version: i64,
        cloud_modified_at: DateTime<Utc>,
    ) {
        warn!(
            node_id = id,
            base,
            cloud_version,
            "supabase push: update refused by the database (RLS) — the cloud version replaces the local node"
        );
        self.note_rls_rejection();
        self.lost_lww_debounce.note_loss(id).await;
        if let Some(conflicts) = &self.conflicts {
            let edit = losing_edit(id, ConflictCause::Rls, push, Some(base))
                .winning(Some(cloud_version), Some(cloud_modified_at));
            conflicts
                .resolve_at(edit, LocalAction::ReplaceWithCloud, Some(push.version))
                .await;
        }
    }

    /// The content verdict for a note both sides took past the base, from the content
    /// this device last synced. `None` when it cannot be decided (no sync state, no
    /// recorded base, the probe carried no content): the ordinary last-writer-wins
    /// resolution then applies, as it did before the merge existed.
    async fn content_merge(
        &self,
        id: &str,
        push: &PushNode,
        cloud: &CloudNodeProbe,
    ) -> Option<ContentMerge> {
        let base = self.synced_base(id).await?.0;
        let local = crate::merge::fingerprint_of_row(&push.row)?;
        // The cloud's text is only read now that a foreign write is known to have
        // taken the row past the base: a row can be large, and the common OCC miss
        // (our own earlier write) never needs it.
        let full = self
            .writer
            .probe_node_with_content(&self.token(), id)
            .await
            .ok()
            .flatten()?;
        // The row moved on between the two reads: decide on the next event or sweep.
        if full.version != cloud.version || full.is_deleted {
            return None;
        }
        let body = full.body.as_ref()?;
        let cloud_fp = crate::merge::fingerprint_of_cloud_columns(
            &body.node_type,
            &body.content,
            &body.properties,
            &body.lifecycle_status,
        );
        Some(crate::merge::merge_content(Some(&base), &local, &cloud_fp))
    }

    /// The content fingerprint this device last synced for `id`, and the local version
    /// that content was confirmed at.
    async fn synced_base(&self, id: &str) -> Option<(String, u64)> {
        let state = self.sync_state.as_ref()?.lock().await;
        let entry = state.get_node_state(id)?;
        Some((entry.synced_content.clone()?, entry.confirmed_local_version))
    }

    /// This device edited nothing the cloud lacks, and the cloud holds newer content:
    /// settle the place, then replace the local node by the cloud's. Nothing is
    /// journaled, nothing is lost. A move that could not finish leaves the node as it
    /// is, unsynced, for the next sweep to decide again.
    async fn take_cloud_content(&self, id: &str, push: &PushNode, cloud: &CloudNodeProbe) {
        let converged = self.settle_structure(id, push, cloud).await;
        if !converged {
            warn!(
                node_id = id,
                "supabase push: this device edited no text, but its move did not finish (a stale edge may remain) — keeping the node unsynced for the next sweep"
            );
            return;
        }
        // The replacement is the cloud's own row coming back: do not push it again.
        self.lost_lww_debounce.note_loss(id).await;
        if let Some(conflicts) = &self.conflicts {
            conflicts.adopt_cloud(id, Some(push.version)).await;
        }
    }

    /// [`settle_structure`] for the node `push` describes. `true` when nothing is left
    /// half done.
    async fn settle_structure(&self, id: &str, push: &PushNode, cloud: &CloudNodeProbe) -> bool {
        let (cloud_edge_known, local_edge_local_only) = match &self.sync_state {
            Some(state) => {
                let st = state.lock().await;
                (
                    cloud_parent_edge_known(&st, cloud.parent_id.as_deref(), id),
                    local_parent_edge_is_local_only(&st, &push.local_parent_id, id),
                )
            }
            None => (false, true),
        };
        let moved_since_sync = match (
            self.synced_base(id).await,
            crate::merge::fingerprint_of_row(&push.row),
        ) {
            (Some((synced, confirmed)), Some(local)) => crate::merge::moved_without_edit(
                Some(&synced),
                &local,
                push.version.max(0) as u64,
                confirmed,
            ),
            _ => false,
        };
        let outcome = settle_structure_outcome(
            &self.writer,
            || self.token(),
            self.conflicts.as_ref(),
            &StructureInput {
                id,
                content: push.row.get("content").and_then(Value::as_str),
                local_parent: &push.local_parent_id,
                local_edge_modified_at: push.local_parent_edge_modified_at,
                cloud_edge_known,
                local_edge_local_only,
                moved_since_sync,
            },
            cloud,
        )
        .await;
        let converged = outcome == StructureOutcome::Settled;
        if !converged {
            // A stale parent edge may remain; the edge sweep retires it and needs a pass to do so.
            self.note_push_failed();
        }
        converged
    }

    /// A node INSERT refused by row-level security (`42501`): the person has no
    /// write access where the node lives. Not a version conflict and nothing to
    /// rebase onto, so the local node is dropped like a lost-access subtree and the
    /// edit is journaled with cause `rls` (ADR-096 §7).
    async fn handle_rls_insert_rejected(&self, id: &str, push: &PushNode) {
        // Never drop a person node: it is the identity (the owner's seeded person,
        // ADR-037), not content the database can refuse.
        if push
            .row
            .get("node_type")
            .and_then(Value::as_str)
            .is_some_and(crate::node_kinds::is_person)
        {
            return;
        }
        if let Some(conflicts) = &self.conflicts {
            // The drop waits for a refusal that repeats well after the first one
            // (membership lag, a child ahead of its collection); the node stays
            // and the next event or sweep retries it.
            if !conflicts.rls_insert_may_drop(id).await {
                debug!(node_id = id, "supabase push: first RLS refusal of this insert — keeping the local node until it repeats");
                return;
            }
            self.lost_lww_debounce.note_loss(id).await;
            let edit = losing_edit(id, ConflictCause::Rls, push, None);
            // No same-read creation time here: a `PushNode` carries the row being pushed,
            // not the local node's `created_at`, so the resolver reads the stamp itself
            // when the drop starts (a delete and re-create between the push snapshot and
            // that read restarts the version and is covered only by the version guard).
            conflicts
                .resolve_at(edit, LocalAction::DropLocal, Some(push.version))
                .await;
        }
    }

    /// A node DELETE that matched no row: see [`restore_after_refused_delete`].
    async fn handle_delete_not_applied(&self, id: &str) {
        let settled = restore_after_refused_delete(
            &self.writer,
            &self.token(),
            self.conflicts.as_ref(),
            &self.cloud_time,
            id,
        )
        .await;
        if !settled {
            self.queue_delete_retry(id).await;
        }
    }

    async fn handle_node_delete(
        &self,
        node_id: String,
        node_type: &str,
        source: Option<String>,
    ) -> Result<()> {
        if EchoGuard::is_own_event(source.as_deref()) {
            debug!(
                node_id,
                "supabase push skip delete: L1 origin tag = sync-service"
            );
            // The pull took this note away (a cloud delete, a lost collection): it is not a
            // delete this device owes, so it leaves the record a lost delete is read from.
            self.forget_synced_id(&node_id).await;
            return Ok(());
        }
        // The person deleted this note here: the text this device pushed for it is
        // theirs to have deleted, and no Saved copy is made for a delete they made.
        if let Some(state) = &self.sync_state {
            state
                .lock()
                .await
                .forget_pushed_edits(std::slice::from_ref(&node_id));
        }
        // A delete whose parent's delete is queued (it failed for a while) waits behind it
        // in the outbox: the workspace takes a comment's delete only after its note's, and
        // a reply's only after its comment's.
        if self.parent_delete_queued(strip_thing(&node_id)).await {
            debug!(
                node_id,
                "supabase push delete: its parent's delete is queued — queued behind it"
            );
            self.queue_delete_retry(strip_thing(&node_id)).await;
            return Ok(());
        }
        // Delete-wins (ADR-026) — no OCC guard. Re-deleting an absent row is a
        // benign NotApplied.
        let mut outcome = self
            .writer
            .delete_node_returning(&self.token(), &node_id)
            .await;
        // A comment or reply refused because its parent's delete has not landed yet is
        // not a refusal: it waits behind that delete, or is sent again when it has landed.
        if node_type == COMMENT_NODE_TYPE && matches!(outcome, Ok((WriteOutcome::NotApplied, _))) {
            match judge_refused_delete(
                &self.writer,
                &self.token(),
                self.sync_state.as_ref(),
                strip_thing(&node_id),
                &HashSet::new(),
            )
            .await
            {
                RefusedDelete::AfterParent | RefusedDelete::Undecided => {
                    debug!(
                        node_id,
                        "supabase push delete: refused before its parent's delete landed — queued behind it"
                    );
                    self.queue_delete_retry(strip_thing(&node_id)).await;
                    return Ok(());
                }
                RefusedDelete::SendAgain => {
                    outcome = self
                        .writer
                        .delete_node_returning(&self.token(), &node_id)
                        .await;
                }
                RefusedDelete::Final => {}
            }
        }
        match outcome {
            // Applied (tombstoned) and NotApplied (already absent, or RLS-rejected —
            // not ours to remove) are both terminal: nothing is owed to the cloud.
            Ok((WriteOutcome::Applied { .. }, row)) => {
                debug!(node_id, "supabase push: deleted");
                self.forget_synced_id(&node_id).await;
                if let (Some(row), Some(state)) = (&row, &self.sync_state) {
                    journal_unseen_cloud_text(self.conflicts.as_ref(), state, &node_id, row).await;
                }
                self.clear_delete_retry(&node_id).await;
                self.delete_mention_edges_of_deleted_note(&node_id, false)
                    .await;
            }
            Ok((WriteOutcome::NotApplied, _)) => {
                debug!(node_id, "supabase push delete: absent / RLS-rejected");
                self.forget_synced_id(&node_id).await;
                self.clear_delete_retry(&node_id).await;
                self.handle_delete_not_applied(&node_id).await;
                // Only a note the cloud holds as deleted loses its edges: a refused
                // delete that brought the note back leaves them alone.
                self.delete_mention_edges_of_deleted_note(&node_id, true)
                    .await;
            }
            // Transport fault / 5xx — the delete did NOT reach the cloud. Letting
            // this propagate would drop it for good: the local row is already gone,
            // so the connect-heal sweep (which walks the LOCAL node snapshot) can
            // never rediscover it, and every peer — and this device, on the next
            // foreign edit's re-create — keeps a node the user deleted. Park it in
            // the durable outbox instead and retry on the next drain.
            // An AI chat's delete is never sent while chat sync is off, so there is
            // nothing to retry and nothing to queue.
            Err(e) if e.downcast_ref::<ChatWithheld>().is_some() => {
                debug!(
                    node_id,
                    "supabase push delete: withheld, an AI chat stays on the device"
                );
                self.forget_synced_id(&node_id).await;
            }
            // An admitted chat's delete is owed: the workspace has not reported the type
            // family yet, so it is queued and drained once it has.
            Err(e) if e.downcast_ref::<ChatAwaitingTypedWorkspace>().is_some() => {
                debug!(
                    node_id,
                    "supabase push delete: the workspace is not typed yet — queued for retry"
                );
                self.queue_delete_retry(&node_id).await;
            }
            // A withheld delete is never sent and owes the cloud nothing.
            Err(e) if e.downcast_ref::<BuiltInWithheld>().is_some() => {
                debug!(
                    node_id,
                    "supabase push delete: withheld, a built-in item stays on the device"
                );
                self.forget_synced_id(&node_id).await;
            }
            // The store could not be read at the writer's check: owed, so queued.
            Err(e) if e.downcast_ref::<BuiltInNotClassified>().is_some() => {
                warn!(
                    node_id,
                    "supabase push delete: could not classify against the local store — queued for retry"
                );
                self.queue_delete_retry(&node_id).await;
            }
            // The local store could not say whether this is a chat. The node is gone
            // locally, so a retry could never classify it (a missing node reads as
            // clear) and would send a chat's delete. Fail closed: not sent, not queued.
            Err(e) if e.downcast_ref::<ChatNotClassified>().is_some() => {
                warn!(
                    node_id,
                    "supabase push delete: could not tell whether this is an AI chat — not sent and not queued"
                );
            }
            Err(e) => {
                warn!(node_id, error = %e, "supabase push delete failed — queued for retry");
                self.queue_delete_retry(&node_id).await;
            }
        }
        Ok(())
    }

    /// Re-issue queued cloud deletes, at most once per [`DELETE_DRAIN_INTERVAL`].
    ///
    /// Free when the outbox is empty — the emptiness check is one uncontended lock
    /// and no network, and it deliberately runs BEFORE the interval guard so a
    /// delete queued moments ago is re-sent on the very next burst rather than
    /// waiting out a window opened by an earlier no-op drain.
    async fn drain_pending_deletes(&self) {
        let Some(state) = &self.sync_state else {
            return;
        };
        // Bound to a `let` so the guard is unambiguously released here:
        // `retry_pending_deletes` re-locks the same (non-reentrant) mutex below.
        let nothing_owed = state.lock().await.pending_deletes().is_empty();
        if nothing_owed {
            return;
        }
        {
            let mut last = self.last_delete_drain.lock().await;
            match *last {
                Some(at) if at.elapsed() < DELETE_DRAIN_INTERVAL => return,
                _ => *last = Some(Instant::now()),
            }
        }
        let (_, edges_failed) = retry_pending_deletes_settling_edges(
            &self.writer,
            &self.token(),
            state,
            self.conflicts.as_ref(),
            &self.cloud_time,
        )
        .await;
        if edges_failed {
            self.note_push_failed();
        }
    }

    /// Is the delete of a recorded parent of `node_id` (its `has_child` parent, the node a
    /// comment is on, the comment a reply answers) queued in the outbox? Free when the
    /// outbox is empty.
    async fn parent_delete_queued(&self, node_id: &str) -> bool {
        let Some(state) = &self.sync_state else {
            return false;
        };
        let st = state.lock().await;
        if st.pending_deletes().is_empty() {
            return false;
        }
        st.recorded_parents_of(node_id)
            .iter()
            .any(|parent| st.pending_deletes().contains(parent))
    }

    /// Park `node_id`'s failed cloud delete durably so a later drain re-issues it.
    /// Persisted immediately: the delete-while-offline case usually ends with the
    /// daemon stopping before it ever reconnects, so an in-memory mark would be lost
    /// exactly when it matters. No sync-state handle (tests) ⇒ nothing to park.
    async fn queue_delete_retry(&self, node_id: &str) {
        // A delete the cloud did not take is owed a retry, and the outbox is only drained
        // by a sweep pass or the next burst: ask for one.
        self.note_push_failed();
        let Some(state) = &self.sync_state else {
            return;
        };
        let mut st = state.lock().await;
        st.mark_pending_delete(node_id);
        if let Err(e) = st.save() {
            warn!(node_id, error = %e, "supabase push delete: could not persist the pending-delete outbox");
        }
    }

    /// A note created on this device under the id of a delete still owed to the cloud is a
    /// new note, so the owed delete is dropped before anything can send it. Only the
    /// person's own create counts: the pull applying a cloud row carries the sync service's
    /// origin tag, and the pull skips a row whose delete is owed.
    async fn forget_owed_delete_of_created(&self, envelope: &EventEnvelope) {
        let DomainEvent::NodeCreated { node_id, .. } = &envelope.event else {
            return;
        };
        if EchoGuard::is_own_event(envelope.metadata.source_client_id.as_deref()) {
            return;
        }
        self.clear_delete_retry(strip_thing(node_id)).await;
    }

    /// Drop `node_id` from the pending-delete outbox now that its cloud row is gone.
    /// Only writes the state file when the id was actually parked — a delete that
    /// succeeded first time (the overwhelmingly common case, and the one a bulk
    /// cascade repeats thousands of times) must not cost an fsync.
    /// The delete of `node_id` is settled (the cloud answered, or it is never sent): it no
    /// longer counts as held by the cloud, so its absence here is not a lost delete.
    async fn forget_synced_id(&self, node_id: &str) {
        if let Some(state) = &self.sync_state {
            // The record holds bare ids; an event may carry the `node:` form.
            state.lock().await.forget_synced_id(strip_thing(node_id));
        }
    }

    async fn clear_delete_retry(&self, node_id: &str) {
        let Some(state) = &self.sync_state else {
            return;
        };
        let mut st = state.lock().await;
        if !st.pending_deletes().iter().any(|id| id == node_id) {
            return;
        }
        st.clear_pending_delete(node_id);
        if let Err(e) = st.save() {
            warn!(node_id, error = %e, "supabase push delete: could not persist the cleared pending-delete outbox");
        }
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

        // A node's FIRST membership rides along atomically with its node insert
        // (insert_node_with_member_of), so that primary edge needs no separate
        // push. But a node can belong to MORE than one collection — e.g. a doc that
        // is member_of both the Default collection and a topic collection. Those
        // extra memberships have no atomic carrier: if we don't replicate them here
        // they stay local-only, and the topic collection looks empty on every other
        // device and on a first-time pull. `ensure_member_of` writes the edge with
        // the SAME deterministic id the atomic path uses, so re-pushing the primary
        // membership is a benign idempotent no-op while each secondary membership
        // lands as its own row. Core emits `from_id` = member, `to_id` = collection.
        // A person membership carries its tier (`permission`), which must reach
        // the cloud with the edge; an unreadable tier stops the push.
        if rel.relationship_type == "member_of" {
            let member = strip_thing(&rel.from_id);
            let collection = strip_thing(&rel.to_id);
            // The retired default collection exists only in a device's local copy: the
            // cloud has no such row, and sending the edge would make the cloud-side
            // healing re-create it. Never pushed.
            if collection == crate::push::LEGACY_DEFAULT_COLLECTION_ID {
                debug!(rel_id = %rel.id, "supabase push: member_of into the retired default collection stays local");
                return Ok(());
            }
            let permission = MemberPermission::from_edge_properties(&rel.properties)
                .with_context(|| format!("member_of edge {} not pushed", rel.id))?;
            // Put back after a removal that was still owed: the cloud edge was never
            // deleted, so the removal no longer applies.
            if let Some(state) = &self.sync_state {
                let mut st = state.lock().await;
                if st.has_pending_member_removal(collection, member) {
                    st.clear_pending_member_removal(collection, member);
                    let _ = st.save();
                }
            }
            return match self
                .writer
                .ensure_member_of(&self.token(), member, collection, permission)
                .await
            {
                Ok(WriteOutcome::Applied { .. }) => {
                    debug!(rel_id = %rel.id, "supabase push: member_of edge applied");
                    record_member_of(&self.sync_state, collection, member).await;
                    Ok(())
                }
                Ok(WriteOutcome::NotApplied) => {
                    warn!(rel_id = %rel.id, "supabase push: member_of edge RLS-rejected");
                    Ok(())
                }
                // Unlike has_child, a member_of FK violation (an endpoint node not
                // yet in cloud) is NOT healed inline. It is rare in practice: the
                // member node is replicated through its own node insert first, and a
                // secondary collection already exists as a synced node, so both
                // endpoints are normally present before this edge is pushed. Surface
                // the error rather than silently dropping it — the reconnect
                // reconciliation only re-pushes primary (atomic) memberships and
                // has_child, so a dropped secondary membership's durable backstop is
                // the dedicated unsynced-membership sweep, not this path.
                //
                // Except the database's final answer for a node that has a parent: only
                // a root takes a membership, and retrying cannot change that.
                Err(e) if crate::push::postgrest::is_root_only_membership_refusal(&e) => {
                    warn!(rel_id = %rel.id, "supabase push: member_of edge refused for a node that has a parent — not retried");
                    Ok(())
                }
                Err(e) => Err(e),
            };
        }

        if rel.relationship_type == "mentions" {
            return self.push_mention_edge(&rel).await;
        }
        if crate::typed_edges::is_typed_kind(&rel.relationship_type) {
            return self.push_typed_edge(&rel).await;
        }
        let Some(mut edge) = pushable_edge_row(&rel) else {
            debug!(rel_id = %rel.id, relationship_type = %rel.relationship_type, "supabase push: edge type not pushed (member_of, mentions and the typed kinds are handled above)");
            return Ok(());
        };
        // Name this device on the link, so it is not applied back here when the cloud
        // sends it round.
        stamp_edge_origin(
            &mut edge,
            crate::push::postgrest::own_edge_origin(self.sync_state.as_ref())
                .await
                .as_deref(),
        );
        // No client `id`: the schema default `gen_random_uuid()` assigns it. No
        // L2 echo key for edges (no version column); the pull side re-applies via
        // a sync-tagged NodeService so the L1 origin gate breaks the loop.
        let child = strip_thing(&rel.to_id);
        // A write under a new parent is a move; under the same parent, a reorder. Recorded
        // before the send: the move was made here whether or not the cloud takes it.
        note_local_parent_edge(&self.sync_state, strip_thing(&rel.from_id), child, false).await;
        let sent = match self.writer.insert_relationship(&self.token(), &edge).await {
            Ok(WriteOutcome::Applied { .. }) => {
                debug!(rel_id = %rel.id, "supabase push: has_child edge applied");
                Ok(())
            }
            Ok(WriteOutcome::NotApplied) => {
                warn!(rel_id = %rel.id, "supabase push: has_child edge RLS-rejected");
                Ok(())
            }
            Err(e) => match e.downcast_ref::<FkViolation>() {
                // The edge outran one of its endpoint `nodes` rows: heal inline.
                Some(fk) => {
                    self.heal_edge_endpoint_and_retry(&rel, &edge, &fk.body)
                        .await
                }
                None => Err(e),
            },
        };
        // Not sent (offline, a 5xx): owed to the cloud until the sweep has seen it land.
        if let Err(e) = &sent {
            owe_parent_edge_unless_refused(&self.sync_state, child, e).await;
        }
        // The membership a root held is taken out by the member_of delete that nesting
        // raises; an unfiled root holds none.
        sent
    }

    /// Push one typed edge (every kind but `has_child`, `member_of` and `mentions`); see
    /// [`deliver_typed_edge`].
    async fn push_typed_edge(&self, rel: &RelationshipEvent) -> Result<()> {
        let delivery = deliver_typed_edge(
            &self.writer,
            &self.token(),
            &self.sync_state,
            strip_thing(&rel.from_id),
            strip_thing(&rel.to_id),
            &rel.relationship_type,
            &rel.properties,
        )
        .await;
        match delivery {
            Ok(TypedDelivery::OwedSoon) => {
                self.note_push_failed();
                Ok(())
            }
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Take a typed edge out of the cloud (the edge was removed here); see
    /// [`deliver_typed_removal`].
    async fn delete_typed_edge(&self, from_id: &str, to_id: &str, kind: &str) -> Result<()> {
        deliver_typed_removal(
            &self.writer,
            &self.token(),
            &self.sync_state,
            strip_thing(from_id),
            strip_thing(to_id),
            kind,
        )
        .await
        .map(|_| ())
    }

    /// Push one mention edge: an upsert of the deterministic row. An endpoint that is
    /// not in the cloud yet (`23503`) holds the edge, which is neither an error nor a
    /// parent link owed: the mention sweep sends it once both nodes exist, so the node
    /// is always written before the edge that names it. A refusal (RLS, the chat gate)
    /// sends nothing and records nothing.
    async fn push_mention_edge(&self, rel: &RelationshipEvent) -> Result<()> {
        let Some(edge) = pushable_edge_row(rel) else {
            return Ok(());
        };
        let in_node = strip_thing(&rel.from_id);
        let out_node = strip_thing(&rel.to_id);
        match self
            .writer
            .insert_immutable_relationship(&self.token(), &edge)
            .await
        {
            Ok(WriteOutcome::Applied { .. }) => {
                debug!(rel_id = %rel.id, "supabase push: mention edge applied");
                record_mention_edge(&self.sync_state, in_node, out_node).await;
                Ok(())
            }
            Ok(WriteOutcome::NotApplied) => {
                warn!(rel_id = %rel.id, "supabase push: mention edge RLS-rejected");
                Ok(())
            }
            // Held or settled, never an error: an endpoint not in the cloud yet or not
            // classified yet waits for the mention sweep; an AI chat's or a built-in
            // item's edge, or a cloud that does not take `mentions` yet, is not sent.
            Err(e) if crate::push::postgrest::mention_refusal(&e).is_some() => {
                debug!(rel_id = %rel.id, reason = %e, "supabase push: mention edge not sent — the mention sweep decides");
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// The cloud now holds `node_id` as deleted: delete in the cloud the mention edges
    /// recorded for it. Deleting a note removes its edge rows locally with no edge event,
    /// so nothing else would send these deletes. They go in one request per 100 and are
    /// forgotten once answered, so an edge between two deleted notes is sent once. With
    /// `confirm`, the cloud row is read first and nothing is sent unless it is a
    /// tombstone (a refused delete may have brought the note back). A failure leaves the
    /// edges recorded and asks for a sweep pass, which retires them.
    async fn delete_mention_edges_of_deleted_note(&self, node_id: &str, confirm: bool) {
        let Some(state) = &self.sync_state else {
            return;
        };
        if state
            .lock()
            .await
            .recorded_mention_edges_of(node_id)
            .is_empty()
        {
            return;
        }
        let jwt = self.token();
        if confirm {
            match self
                .writer
                .deleted_node_ids(&jwt, &[node_id.to_string()])
                .await
            {
                Ok(deleted) if deleted.contains(node_id) => {}
                Ok(_) => return,
                Err(e) => {
                    debug!(node_id, error = %e, "supabase push: could not confirm the note is deleted — its mention edges stay for the sweep");
                    self.note_push_failed();
                    return;
                }
            }
        }
        if let Err(e) = delete_recorded_mention_edges(&self.writer, &jwt, state, node_id).await {
            warn!(node_id, error = %e, "supabase push: mention edge delete of a deleted note failed — the mention sweep retries");
            self.note_push_failed();
        }
    }

    /// Delete a mention edge in the cloud by its deterministic id. The row is gone
    /// afterwards whether or not this call removed it, so the recorded endpoints are
    /// forgotten either way. A failure is returned; the mention sweep compares the
    /// recorded edges with the local ones and sends the delete again.
    async fn delete_mention_edge(&self, from_id: &str, to_id: &str) -> Result<()> {
        let in_node = strip_thing(from_id);
        let out_node = strip_thing(to_id);
        let id = edge_id(in_node, out_node, "mentions");
        let outcome = match self
            .writer
            .delete_relationship(&self.token(), &id, in_node, out_node)
            .await
        {
            Ok(outcome) => outcome,
            // Not sent, and nothing to retry by timer: the edge is withheld or its
            // endpoints cannot be classified yet. The mention sweep compares the
            // recorded edges with the local ones.
            Err(e) if crate::push::postgrest::mention_refusal(&e).is_some() => {
                debug!(reason = %e, "supabase push: mention edge delete not sent");
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        debug!(
            source = in_node,
            target = out_node,
            removed = matches!(outcome, WriteOutcome::Applied { .. }),
            "supabase push: mention edge delete"
        );
        forget_mention_edge(&self.sync_state, &id).await;
        Ok(())
    }

    /// Heal a has_child edge whose INSERT hit a foreign-key violation (`23503`):
    /// one — or BOTH — of its endpoint `nodes` rows is missing in cloud — the
    /// live edge-before-node race (the edge event outran its endpoint's insert,
    /// or the endpoint was marked synced against a since-reprovisioned tenant).
    /// Under a bulk flood the broadcast can drop both node-create events, leaving
    /// neither endpoint present. Neither the live path nor the reconciliation
    /// sweep would ever retry an edge whose endpoints are both already marked
    /// synced, so resolve each missing endpoint locally via `fetch`, push it
    /// through the same atomic node+`member_of` path a first push uses, and retry
    /// the edge — healing the second endpoint too if the retry trips its FK.
    /// Unresolvable states log and give up — the reconciliation sweep stays the
    /// backstop for the nodes themselves.
    async fn heal_edge_endpoint_and_retry(
        &self,
        rel: &RelationshipEvent,
        edge: &Value,
        fk_body: &str,
    ) -> Result<()> {
        let parent = strip_thing(&rel.from_id);
        let child = strip_thing(&rel.to_id);
        // A has_child edge can outrun BOTH endpoint nodes at once: under a cold-pull
        // broadcast flood the lag drops both node-create events, so healing only the
        // endpoint the first `23503` names and retrying just trips the SECOND
        // endpoint's FK — which is exactly how a bulk re-seed leaked ERROR-level FK
        // violations. Heal iteratively: fix the named endpoint, retry, and if the
        // other endpoint is also absent the retry's FK names it — heal that too.
        // Bounded to the two endpoints, so an unresolvable state (endpoint gone
        // locally, RLS-rejected) degrades to the reconciliation-sweep backstop
        // instead of looping or surfacing an error.
        let mut fk_body = fk_body.to_string();
        for _ in 0..2 {
            let Some(missing) = missing_edge_endpoint(&fk_body, parent, child) else {
                warn!(rel_id = %rel.id, "supabase push: edge FK violation names neither endpoint — giving up (sweep backstop)");
                return Ok(());
            };
            let Some(push) = (self.fetch)(missing.to_string()).await? else {
                warn!(rel_id = %rel.id, node_id = missing, "supabase push: missing edge endpoint not found locally — giving up (sweep backstop)");
                return Ok(());
            };
            let collection = push.collection_id.as_deref().unwrap_or_default();
            // Always the atomic INSERT path (never the OCC UPDATE): the cloud row is
            // what's missing, regardless of what the local sync state believes.
            match self
                .writer
                .insert_new_node(
                    &self.token(),
                    &push.row,
                    collection,
                    push.version,
                    &push.local_parent_id,
                    push.local_parent_order,
                )
                .await?
            {
                InsertNodeOutcome::Inserted { cloud_version } => {
                    debug!(
                        node_id = missing,
                        cloud_version, "supabase push: inserted missing edge endpoint"
                    );
                    self.mark_pushed(missing, cloud_version, &push).await;
                }
                // The endpoint row exists after all (it raced in, or the FK named a
                // row RLS-hidden from the probe) — which is all the edge retry needs.
                // No push is recorded: this wrote nothing to the endpoint's row.
                InsertNodeOutcome::AlreadyPresent => {
                    debug!(
                        node_id = missing,
                        "supabase push: missing edge endpoint already present in cloud"
                    );
                }
                InsertNodeOutcome::RlsRejected | InsertNodeOutcome::PermissionDenied => {
                    warn!(
                        node_id = missing,
                        "supabase push: missing edge endpoint insert refused — giving up"
                    );
                    return Ok(());
                }
            }
            // Retry the edge. If the OTHER endpoint is also missing, this FK-fails
            // again naming it — loop once more to heal it. Any non-FK error propagates.
            match self.writer.insert_relationship(&self.token(), edge).await {
                Ok(WriteOutcome::Applied { .. }) => {
                    debug!(rel_id = %rel.id, "supabase push: has_child edge applied after endpoint heal");
                    return Ok(());
                }
                Ok(WriteOutcome::NotApplied) => {
                    warn!(rel_id = %rel.id, "supabase push: has_child edge RLS-rejected after endpoint heal");
                    return Ok(());
                }
                Err(e) => match e.downcast_ref::<FkViolation>() {
                    Some(fk) => {
                        fk_body = fk.body.clone();
                        continue;
                    }
                    None => return Err(e),
                },
            }
        }
        // Both endpoints healed but the edge still FK-fails — a concurrent delete or
        // an unexpected third referent. Defer to the reconciliation sweep rather than
        // surface an error.
        warn!(rel_id = %rel.id, "supabase push: has_child edge still FK-failing after healing both endpoints — deferring to sweep");
        owe_parent_edge(&self.sync_state, child).await;
        Ok(())
    }

    /// Delete a has_child edge in the cloud when a node is unparented to root or
    /// reparented (S4). The edge `id` is a deterministic UUIDv5 of its
    /// endpoints, so we can correlate it from the event's from_id/to_id without a
    /// server-assigned id — which is why this can now be wired (the old "can't
    /// correlate" blocker doesn't apply to has_child). Only has_child is pushed
    /// (member_of is owned by the membership RPC; mentions go through `delete_mention_edge`). A
    /// zero-row delete (already gone / never landed) is idempotent success.
    /// A note was taken out of a collection here: delete its `member_of` edge in the
    /// cloud, so the other devices drop it too.
    ///
    /// Core emits `from_id` = member, `to_id` = collection. Three removals stay
    /// local on purpose:
    ///
    /// - out of the retired default collection a device may still hold locally: the
    ///   cloud no longer has that row, so there is nothing to delete there;
    /// - a person (the roster): membership of a person is changed through the
    ///   add/remove-person flows, never by an edge delete;
    /// - a node that no longer exists locally: its node delete takes the edge with it.
    ///
    /// A failure (offline, a 5xx) is returned and the live push logs it; the
    /// connect-time membership reconcile re-sends any removal the cloud still lacks
    /// (`reconcile_member_of_removals` in the orchestrator), judged against the
    /// memberships recorded as synced. A delete the database refuses (a restricted
    /// collection the person may not change) comes back as nothing removed and is
    /// logged, never retried in a loop.
    async fn handle_member_of_delete(&self, from_id: &str, to_id: &str) -> Result<()> {
        let member = strip_thing(from_id);
        let collection = strip_thing(to_id);
        if collection == crate::push::LEGACY_DEFAULT_COLLECTION_ID {
            debug!(
                member,
                "supabase push: removal from the retired default collection stays local"
            );
            return Ok(());
        }
        let local = match (self.fetch)(member.to_string()).await {
            Ok(local) => local,
            Err(e) => {
                // The local read failed, so the member cannot be classified (person, chat,
                // gone) here. The removal happened, and this event is its only trace: owe
                // it, and the removal reconcile classifies it when it sends or drops it.
                owe_member_removal(&self.sync_state, collection, member).await;
                return Err(e);
            }
        };
        let note_text = match local {
            None => {
                debug!(
                    member,
                    "supabase push: member gone locally — its delete carries the edge"
                );
                return Ok(());
            }
            Some(p)
                if p.row
                    .get("node_type")
                    .and_then(Value::as_str)
                    .is_some_and(crate::node_kinds::is_person) =>
            {
                debug!(
                    member,
                    "supabase push: a person's membership is not changed by an edge delete"
                );
                return Ok(());
            }
            Some(p) => p
                .row
                .get("content")
                .and_then(Value::as_str)
                .map(str::to_string),
        };
        // An AI chat (or anything under one) stays on the device: nothing is sent for it
        // and nothing may be owed. Judged here, before the debt is written, so no path
        // into this handler can leave a removal owed that the writer then refuses to send.
        if !self
            .writer
            .chat_gate()
            .permits(Subject::Edge {
                from: member,
                to: collection,
            })
            .await
        {
            debug!(
                member,
                "supabase push: a removal from a collection of an AI chat stays on the device"
            );
            return Ok(());
        }
        // Owe the delete durably BEFORE sending it: if it cannot be sent (offline, a 5xx)
        // it is the only record of the removal, and while it is owed a pull of this edge
        // must not put the membership back (see `pending_member_removals`).
        owe_member_removal(&self.sync_state, collection, member).await;
        match self
            .writer
            .delete_member_of(&self.token(), member, collection)
            .await?
        {
            WriteOutcome::Applied { .. } => {
                debug!(member, collection, "supabase push: member_of edge deleted");
            }
            WriteOutcome::NotApplied => {
                warn!(
                    member,
                    collection,
                    "supabase push: member_of delete removed nothing (already gone, or the database refused it)"
                );
                report_refused_removal(
                    self.conflicts.as_ref(),
                    &self.writer,
                    &self.token(),
                    member,
                    collection,
                    note_text,
                )
                .await;
            }
        }
        // Landed, already gone, or refused: nothing more is owed. A refused removal
        // leaves the edge in the cloud and the pull may bring the membership back, which
        // is the database's decision standing (the person has been told, above).
        settle_member_removal(&self.sync_state, collection, member).await;
        Ok(())
    }

    async fn handle_rel_delete(
        &self,
        from_id: &str,
        to_id: &str,
        relationship_type: &str,
        source: Option<String>,
    ) -> Result<()> {
        if EchoGuard::is_own_event(source.as_deref()) {
            debug!(from = %from_id, to = %to_id, "supabase push skip rel delete: L1 origin tag = sync-service");
            return Ok(());
        }
        if relationship_type == "member_of" {
            return self.handle_member_of_delete(from_id, to_id).await;
        }
        if relationship_type == "mentions" {
            return self.delete_mention_edge(from_id, to_id).await;
        }
        if crate::typed_edges::is_typed_kind(relationship_type) {
            return self
                .delete_typed_edge(from_id, to_id, relationship_type)
                .await;
        }
        if relationship_type != "has_child" {
            debug!(
                relationship_type,
                "supabase push: rel delete type not pushed"
            );
            return Ok(());
        }
        let in_node = strip_thing(from_id);
        let out_node = strip_thing(to_id);
        note_local_parent_edge(&self.sync_state, in_node, out_node, true).await;
        let id = edge_id(in_node, out_node, "has_child");
        let deleted = self
            .writer
            .delete_relationship(&self.token(), &id, in_node, out_node)
            .await;
        // Not sent (offline, a 5xx): the old parent edge stays in the cloud until the
        // sweep retires it, so the child is owed.
        if let Err(e) = &deleted {
            owe_parent_edge_unless_refused(&self.sync_state, out_node, e).await;
        }
        let outcome = deleted?;
        match outcome {
            WriteOutcome::Applied { .. } => {
                debug!(
                    parent = in_node,
                    child = out_node,
                    "supabase push: has_child edge deleted"
                )
            }
            WriteOutcome::NotApplied => {
                debug!(
                    parent = in_node,
                    child = out_node,
                    "supabase push: has_child edge delete 0 rows (already gone)"
                )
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

    fn env_upsert(id: &str) -> EventEnvelope {
        use nodespace_core::EventMetadata;
        EventEnvelope {
            event: DomainEvent::NodeCreated {
                node_id: id.into(),
                node_type: "text".into(),
            },
            metadata: EventMetadata {
                source_client_id: None,
                playbook_context: None,
            },
        }
    }

    fn env_delete(id: &str) -> EventEnvelope {
        use nodespace_core::EventMetadata;
        EventEnvelope {
            event: DomainEvent::NodeDeleted {
                id: id.into(),
                node_type: "text".into(),
            },
            metadata: EventMetadata {
                source_client_id: None,
                playbook_context: None,
            },
        }
    }

    /// (node id, is_upsert) for each surviving event, in order.
    fn shape(batch: Vec<EventEnvelope>) -> Vec<(String, bool)> {
        batch
            .iter()
            .map(|e| {
                (
                    node_event_target(&e.event).unwrap().to_string(),
                    is_node_upsert(&e.event),
                )
            })
            .collect()
    }

    /// The intake logs at 10k and 100k once per upward crossing, and re-arms after
    /// the depth falls back below the level.
    #[test]
    fn queue_depth_reports_each_level_once_per_crossing() {
        let d = QueueDepth::default();
        let mut hits = Vec::new();
        for _ in 0..100_000 {
            if let Some(l) = d.pushed() {
                hits.push(l);
            }
        }
        assert_eq!(hits, vec![10_000, 100_000], "once each, no flood");
        assert_eq!(d.pushed(), None, "above the level, no repeat");
        // Fall back below 10k, then climb again: re-armed.
        d.taken(100_001 - 9_999);
        assert_eq!(d.pushed(), Some(10_000), "re-armed after falling below");
        assert_eq!(d.pushed(), None);
    }

    /// A burst is capped, the remainder stays queued, and a create/delete pair for one
    /// node split across the chunk boundary is still handled create first, delete second.
    #[test]
    fn take_burst_caps_and_keeps_order_across_chunks() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        for e in [
            env_upsert("a"),
            env_upsert("n"),
            env_delete("n"),
            env_upsert("b"),
            env_upsert("c"),
        ] {
            tx.send(e).unwrap();
        }
        let mut handled = Vec::new();
        let mut sizes = Vec::new();
        while let Ok(first) = rx.try_recv() {
            let chunk = take_burst(&mut rx, first, 2);
            sizes.push(chunk.len());
            handled.extend(shape(coalesce_push_batch(chunk)));
        }
        assert_eq!(sizes, vec![2, 2, 1], "each burst capped at 2");
        assert_eq!(
            handled,
            vec![
                ("a".to_string(), true),
                ("n".to_string(), true),
                ("n".to_string(), false),
                ("b".to_string(), true),
                ("c".to_string(), true),
            ],
            "create of n is handled before its delete across the boundary"
        );
    }

    /// A rapid-edit burst on one node collapses to a single latest-state push.
    #[test]
    fn coalesce_collapses_same_node_upsert_burst_to_one() {
        let out = coalesce_push_batch(vec![
            env_upsert("x"),
            env_upsert("x"),
            env_upsert("x"),
            env_upsert("x"),
            env_upsert("x"),
        ]);
        assert_eq!(out.len(), 1, "5 upserts to one node → one push");
        assert_eq!(node_event_target(&out[0].event), Some("x"));
    }

    /// Distinct nodes are not blocked by each other's coalescing; each keeps
    /// its own (last) push and relative order is preserved.
    #[test]
    fn coalesce_keeps_distinct_nodes_independent() {
        let out = coalesce_push_batch(vec![env_upsert("x"), env_upsert("y"), env_upsert("x")]);
        assert_eq!(
            shape(out),
            vec![("y".into(), true), ("x".into(), true)],
            "x collapses to its last occurrence; y kept; order [y, x]"
        );
    }

    /// An update burst followed by a delete collapses to just the delete —
    /// the intermediate upserts are moot once the node is removed.
    #[test]
    fn coalesce_update_burst_then_delete_is_just_the_delete() {
        let out = coalesce_push_batch(vec![env_upsert("x"), env_upsert("x"), env_delete("x")]);
        assert_eq!(shape(out), vec![("x".into(), false)]);
    }

    /// Delete-then-recreate must keep BOTH, in order — coalescing to the last
    /// upsert must not reorder it ahead of the delete.
    #[test]
    fn coalesce_delete_then_recreate_preserves_order() {
        let out = coalesce_push_batch(vec![env_upsert("x"), env_delete("x"), env_upsert("x")]);
        assert_eq!(
            shape(out),
            vec![("x".into(), false), ("x".into(), true)],
            "stays [delete, upsert]"
        );
    }

    /// Empty and singleton batches pass through unchanged (fast path).
    #[test]
    fn coalesce_noop_for_empty_and_singleton() {
        assert!(coalesce_push_batch(vec![]).is_empty());
        assert_eq!(coalesce_push_batch(vec![env_upsert("x")]).len(), 1);
    }

    type GateFut = std::pin::Pin<Box<dyn Future<Output = Result<Option<PushNode>>> + Send>>;

    fn gate_fetch(id: String) -> GateFut {
        Box::pin(async move {
            Ok(Some(PushNode {
                row: json!({ "id": id, "node_type": "text", "content": "x", "version": 1 }),
                expected_cloud_version: None,
                collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                version: 1,
                local_modified_at: Utc::now(),
                local_parent_id: LocalParent::Root,
                local_parent_order: None,
                local_parent_edge_modified_at: None,
            }))
        })
    }

    /// The consent gate: with `sync_enabled=false` (signed in, not yet opted
    /// into cloud sync) the live consumer must publish NOTHING — no bytes leave
    /// the device — and flipping the gate lets the very next event through.
    /// Mirrors the sweep-gate test's stand-in cloud: a TCP listener that flags
    /// any connection. Pins the round-1 consent-bypass finding.
    #[tokio::test]
    async fn consent_gate_withholds_live_pushes_until_enabled() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connected = Arc::new(AtomicBool::new(false));
        let flag = connected.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                flag.store(true, Ordering::SeqCst);
                drop(socket);
            }
        });

        let (event_tx, event_rx) = broadcast::channel::<EventEnvelope>(16);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (gate_tx, gate_rx) = watch::channel(false);
        let cancel = CancellationToken::new();
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(
                format!("http://{addr}"),
                "anon",
                "tenant_test",
            )
            .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                crate::typed_wire::REQUIRED_LEVEL,
            )),
            Arc::new(EchoGuard::new()),
        );
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: event_rx,
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            writer,
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: gate_fetch as fn(String) -> GateFut,
            cancel: cancel.clone(),
            sync_state: None,
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::default(),
        });
        let handle = tokio::spawn(consumer.run());

        // Signed in, consent OFF: a local create must not reach the cloud.
        event_tx.send(env_upsert("n-gated")).unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !connected.load(Ordering::SeqCst),
            "no bytes leave the device while sync_enabled=false"
        );

        // Consent ON (EnableSync): the next event publishes.
        gate_tx.send(true).unwrap();
        event_tx.send(env_upsert("n-open")).unwrap();
        for _ in 0..200 {
            if connected.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            connected.load(Ordering::SeqCst),
            "after EnableSync the live consumer pushes again"
        );

        cancel.cancel();
        let _ = handle.await;
    }

    fn env_of(event: DomainEvent) -> EventEnvelope {
        use nodespace_core::EventMetadata;
        EventEnvelope {
            event,
            metadata: EventMetadata {
                source_client_id: None,
                playbook_context: None,
            },
        }
    }

    /// A node event, or either end of an edge event, mentions a node.
    #[test]
    fn events_mention_the_nodes_they_touch() {
        let created = |id: &str| DomainEvent::NodeCreated {
            node_id: id.into(),
            node_type: "person".into(),
        };
        assert!(event_mentions_node(&created("seed"), "seed"));
        assert!(event_mentions_node(&created("node:seed"), "seed"));
        assert!(!event_mentions_node(&created("other"), "seed"));
        assert!(event_mentions_node(
            &DomainEvent::NodeDeleted {
                id: "seed".into(),
                node_type: "person".into()
            },
            "seed"
        ));
        assert!(event_mentions_node(
            &DomainEvent::RelationshipCreated {
                relationship: rel("r", "seed", "c1", "member_of"),
            },
            "seed"
        ));
        assert!(event_mentions_node(
            &DomainEvent::RelationshipUpdated {
                relationship: rel("r", "c1", "seed", "has_child"),
            },
            "seed"
        ));
        assert!(event_mentions_node(
            &DomainEvent::RelationshipDeleted {
                id: "r".into(),
                from_id: "seed".into(),
                to_id: "c1".into(),
                relationship_type: "member_of".into(),
            },
            "seed"
        ));
        assert!(!event_mentions_node(
            &DomainEvent::RelationshipCreated {
                relationship: rel("r", "a", "b", "has_child"),
            },
            "seed"
        ));
    }

    /// A member's local seeded person is never pushed by the live path: its events
    /// are dropped before the node is even read, while any other node still goes
    /// through.
    #[tokio::test]
    async fn the_live_push_skips_the_members_local_seeded_person() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        state
            .lock()
            .await
            .set_bind_record("Acme", Some("seed-person"));
        let fetched = Arc::new(AtomicUsize::new(0));
        let counter = fetched.clone();
        let consumer = test_consumer_with_state(
            "http://127.0.0.1:1",
            move |_id: String| {
                counter.fetch_add(1, Ordering::SeqCst);
                async { Ok::<Option<PushNode>, anyhow::Error>(None) }
            },
            Some(state),
        );

        consumer
            .handle_event(env_upsert("seed-person"))
            .await
            .unwrap();
        assert_eq!(
            fetched.load(Ordering::SeqCst),
            0,
            "the seed is not even read"
        );
        consumer
            .handle_event(env_upsert("ordinary-node"))
            .await
            .unwrap();
        assert_eq!(
            fetched.load(Ordering::SeqCst),
            1,
            "other nodes still go through"
        );
    }

    /// Every kind of domain event on the settings node or its `has_role` edge is
    /// device-local; the same kinds on ordinary nodes and edges are not.
    #[test]
    fn device_local_events_are_recognised() {
        use crate::device_local::SETTINGS_NODE_ID;
        let settings = SETTINGS_NODE_ID;
        let created = |id: &str| DomainEvent::NodeCreated {
            node_id: id.into(),
            node_type: "text".into(),
        };
        let deleted = |id: &str| DomainEvent::NodeDeleted {
            id: id.into(),
            node_type: "text".into(),
        };
        let rel_deleted = |from: &str, to: &str, ty: &str| DomainEvent::RelationshipDeleted {
            id: "r".into(),
            from_id: from.into(),
            to_id: to.into(),
            relationship_type: ty.into(),
        };

        assert!(touches_device_local_state(&created(settings)));
        assert!(touches_device_local_state(&created(&format!(
            "node:{settings}"
        ))));
        assert!(touches_device_local_state(&DomainEvent::NodeUpdated {
            node_id: settings.into(),
            node_type: "text".into(),
            node: nodespace_core::Node::new("text".into(), String::new(), json!({})),
            changed_properties: Vec::new(),
        }));
        assert!(touches_device_local_state(&deleted(settings)));
        assert!(touches_device_local_state(
            &DomainEvent::RelationshipCreated {
                relationship: rel("r", "person-1", settings, "has_role"),
            }
        ));
        assert!(touches_device_local_state(&rel_deleted(
            "person-1", settings, "has_role"
        )));
        assert!(touches_device_local_state(
            &DomainEvent::RelationshipUpdated {
                relationship: rel("r", "person-1", "c1", "has_role"),
            }
        ));
        assert!(touches_device_local_state(&rel_deleted(
            settings,
            "c1",
            "member_of"
        )));

        assert!(!touches_device_local_state(&created("n1")));
        assert!(!touches_device_local_state(&deleted("n1")));
        assert!(!touches_device_local_state(
            &DomainEvent::RelationshipCreated {
                relationship: rel("r", "p1", "c1", "has_child"),
            }
        ));
        assert!(!touches_device_local_state(&rel_deleted(
            "p1",
            "c1",
            "member_of"
        )));
    }

    /// The live consumer publishes nothing for the settings node or its edges, even
    /// with sync consented, and still publishes the next ordinary event: the
    /// silence is the exclusion's, not a stalled consumer's.
    #[tokio::test]
    async fn the_live_consumer_never_pushes_the_settings_node_or_its_edges() {
        use crate::device_local::SETTINGS_NODE_ID;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let counter = connections.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                drop(socket);
            }
        });

        let (event_tx, event_rx) = broadcast::channel::<EventEnvelope>(16);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(
                format!("http://{addr}"),
                "anon",
                "tenant_test",
            )
            .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                crate::typed_wire::REQUIRED_LEVEL,
            )),
            Arc::new(EchoGuard::new()),
        );
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: event_rx,
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            writer,
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: gate_fetch as fn(String) -> GateFut,
            cancel: cancel.clone(),
            sync_state: None,
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::default(),
        });
        let handle = tokio::spawn(consumer.run());

        event_tx.send(env_upsert(SETTINGS_NODE_ID)).unwrap();
        event_tx.send(env_delete(SETTINGS_NODE_ID)).unwrap();
        event_tx
            .send(env_of(DomainEvent::RelationshipCreated {
                relationship: rel("r1", "person-1", SETTINGS_NODE_ID, "has_role"),
            }))
            .unwrap();
        event_tx
            .send(env_of(DomainEvent::RelationshipDeleted {
                id: "r1".into(),
                from_id: "person-1".into(),
                to_id: SETTINGS_NODE_ID.into(),
                relationship_type: "has_role".into(),
            }))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            connections.load(Ordering::SeqCst),
            0,
            "no bytes leave the device for the settings node or its edges"
        );

        event_tx.send(env_upsert("n-ordinary")).unwrap();
        for _ in 0..200 {
            if connections.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            connections.load(Ordering::SeqCst) > 0,
            "an ordinary node is still pushed"
        );

        cancel.cancel();
        let _ = handle.await;
    }

    /// A consumer wired to a scripted PostgREST stand-in, for driving handlers
    /// directly (no run loop / event bus involved).
    fn test_consumer<F, Fut>(base_url: &str, fetch: F) -> SupabasePushConsumer<F, Fut>
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<PushNode>>> + Send,
    {
        test_consumer_with_state(base_url, fetch, None)
    }

    /// [`test_consumer`] with a real sync-state handle, for the paths whose whole
    /// job is the bookkeeping (the pending-delete outbox).
    fn test_consumer_with_state<F, Fut>(
        base_url: &str,
        fetch: F,
        sync_state: Option<Arc<Mutex<SyncStateManager>>>,
    ) -> SupabasePushConsumer<F, Fut>
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<PushNode>>> + Send,
    {
        test_consumer_full(base_url, fetch, sync_state, None)
    }

    /// [`test_consumer_with_state`] plus conflict handling, for the paths that
    /// journal a losing write and reconcile the local node.
    fn test_consumer_full<F, Fut>(
        base_url: &str,
        fetch: F,
        sync_state: Option<Arc<Mutex<SyncStateManager>>>,
        conflicts: Option<ConflictHandling>,
    ) -> SupabasePushConsumer<F, Fut>
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<PushNode>>> + Send,
    {
        test_consumer_with_signal(base_url, fetch, sync_state, conflicts, None)
    }

    /// [`test_consumer_full`] with the refused-write signal wired.
    fn test_consumer_with_signal<F, Fut>(
        base_url: &str,
        fetch: F,
        sync_state: Option<Arc<Mutex<SyncStateManager>>>,
        conflicts: Option<ConflictHandling>,
        rls_rejection: Option<Arc<Notify>>,
    ) -> SupabasePushConsumer<F, Fut>
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<PushNode>>> + Send,
    {
        test_consumer_at_level(
            base_url,
            fetch,
            sync_state,
            conflicts,
            rls_rejection,
            crate::typed_wire::REQUIRED_LEVEL,
        )
    }

    /// [`test_consumer_with_signal`] against a workspace that answers `level`.
    fn test_consumer_at_level<F, Fut>(
        base_url: &str,
        fetch: F,
        sync_state: Option<Arc<Mutex<SyncStateManager>>>,
        conflicts: Option<ConflictHandling>,
        rls_rejection: Option<Arc<Notify>>,
        level: i64,
    ) -> SupabasePushConsumer<F, Fut>
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<PushNode>>> + Send,
    {
        let (_event_tx, event_rx) = broadcast::channel::<EventEnvelope>(4);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(base_url, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(level)),
            Arc::new(EchoGuard::new()),
        );
        SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: event_rx,
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            writer,
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch,
            cancel: CancellationToken::new(),
            sync_state,
            conflicts,
            rls_rejection,
            push_failed: None,
            built_in_gate: BuiltInGate::default(),
        })
    }

    /// The FK body names the violated column; the heal path must resolve it to
    /// the right endpoint id — and refuse to guess when neither is named.
    #[test]
    fn missing_edge_endpoint_parses_violated_column() {
        let in_body = r#"{"code":"23503","details":"Key (in_node)=(p1) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;
        assert_eq!(missing_edge_endpoint(in_body, "p1", "c1"), Some("p1"));
        let out_body = r#"{"code":"23503","details":"Key (out_node)=(c1) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        assert_eq!(missing_edge_endpoint(out_body, "p1", "c1"), Some("c1"));
        assert_eq!(
            missing_edge_endpoint(r#"{"code":"23503"}"#, "p1", "c1"),
            None
        );
    }

    /// Live edge-before-node race: a has_child edge whose endpoint `nodes` row
    /// is missing FK-fails (23503). The consumer must heal inline — fetch the
    /// named endpoint, push it through the atomic node+member_of RPC, then
    /// retry the edge exactly once. Without this, an edge whose endpoints are
    /// both already marked-synced is never retried by any sweep.
    #[tokio::test]
    async fn edge_fk_violation_heals_endpoint_and_retries_once() {
        use crate::push::test_server;
        use std::sync::Mutex as StdMutex;

        let fk_body = r#"{"code":"23503","details":"Key (in_node)=(parent-1) is not present in table \"nodes\".","hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |nth, path| match (path, nth) {
            ("/rest/v1/relationships", 1) => (409, fk_body.to_string()),
            ("/rest/v1/relationships", _) => (201, String::new()),
            ("/rest/v1/rpc/insert_node_with_member_of", _) => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;

        let fetched: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let fetched_in_closure = fetched.clone();
        let fetch = move |id: String| -> GateFut {
            let fetched = fetched_in_closure.clone();
            Box::pin(async move {
                fetched.lock().expect("fetched lock").push(id.clone());
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "p", "version": 3 }),
                    // Marked synced locally (an OCC UPDATE candidate) — the heal
                    // must still take the atomic INSERT path, because the cloud
                    // row is what's missing.
                    expected_cloud_version: Some(2),
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 3,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };
        let consumer = test_consumer(&base, fetch);

        consumer
            .handle_rel_upsert(
                rel("r1", "node:parent-1", "node:child-1", "has_child"),
                None,
            )
            .await
            .unwrap();

        assert_eq!(
            *fetched.lock().unwrap(),
            vec!["parent-1".to_string()],
            "the FK-named endpoint (in_node = parent) is resolved locally"
        );
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                "/rest/v1/relationships".to_string(),
                "/rest/v1/rpc/insert_node_with_member_of".to_string(),
                "/rest/v1/relationships".to_string(),
            ],
            "edge → endpoint push → edge retry, in order, exactly once each"
        );
    }

    /// A resolver for one node with the given collection id and OCC base.
    fn landing_fetch(
        collection: Option<&'static str>,
        expected: Option<i64>,
        version: i64,
    ) -> impl Fn(String) -> GateFut + Send + Sync + 'static {
        move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "x", "version": version }),
                    expected_cloud_version: expected,
                    collection_id: collection.map(str::to_string),
                    version,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        }
    }

    /// A resolver for a NEW node that sits under a parent locally.
    fn child_fetch() -> impl Fn(String) -> GateFut + Send + Sync + 'static {
        move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "x", "version": 1 }),
                    expected_cloud_version: None,
                    collection_id: None,
                    version: 1,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Under("parent-1".into()),
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        }
    }

    /// A resolver for an edit of a seeded built-in root at local `version`.
    fn seeded_root_edit(version: i64) -> impl Fn(String) -> GateFut + Send + Sync + 'static {
        move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({
                        "id": id, "node_type": "text", "content": "the person's later edit",
                        "properties": {"_seed": {"key": "k"}}, "version": version
                    }),
                    expected_cloud_version: Some(version - 1),
                    collection_id: None,
                    version,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        }
    }

    /// A built-in root yielded to the workspace's row at first contact (the device never
    /// held the workspace's text): the person's next edit is not written by the live push,
    /// whose OCC write or conflict re-push would replace the workspace's text with no copy
    /// of it. It is left to the sweep, which saves that text first, and the sweep is asked
    /// to run. Workspace row behind, tied with and ahead of the edit's base: no request at
    /// all, so none of the live write paths is reached. Once the hold ends, the live push
    /// writes the root again.
    #[tokio::test]
    async fn live_push_leaves_a_root_held_back_at_first_contact_to_the_sweep() {
        use crate::push::test_server;

        // Local root at v3 when the sweep yielded; the edit after it is v4 (base 3).
        for workspace_version in [2_u64, 3, 9] {
            let dir = tempfile::tempdir().unwrap();
            let state = Arc::new(Mutex::new(
                SyncStateManager::load(dir.path().join("state.json")).unwrap(),
            ));
            state.lock().await.record_first_contact_base(
                "root-1",
                workspace_version.min(3),
                3,
                "fp-workspace".into(),
                workspace_version,
            );
            // Every write would land, so a request reaching the cloud is the loss.
            let script: Arc<test_server::Script> = Arc::new(move |_, path| {
                if path.starts_with("/rest/v1/nodes") {
                    (200, format!(r#"[{{"version":{}}}]"#, workspace_version + 1))
                } else {
                    (200, "[]".to_string())
                }
            });
            let (base, seen) = test_server::spawn(script).await;
            let mut consumer =
                test_consumer_with_state(&base, seeded_root_edit(4), Some(state.clone()));
            let sweep_asked = Arc::new(Notify::new());
            consumer.push_failed = Some(sweep_asked.clone());

            consumer
                .handle_node_upsert("root-1".into(), None)
                .await
                .unwrap();

            assert!(
                seen.lock().unwrap().is_empty(),
                "workspace v{workspace_version}: nothing is written over the workspace's text: {:?}",
                seen.lock().unwrap()
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(100), sweep_asked.notified())
                    .await
                    .is_ok(),
                "workspace v{workspace_version}: the sweep is asked to take the edit"
            );
            assert!(state.lock().await.first_contact_text_held_back("root-1"));

            // The sweep's push ends the hold; the live push then writes as usual.
            state.lock().await.confirm_local("root-1", 4);
            consumer
                .handle_node_upsert("root-1".into(), None)
                .await
                .unwrap();
            assert!(
                !seen.lock().unwrap().is_empty(),
                "workspace v{workspace_version}: after the hold the live push writes"
            );
        }
    }

    /// Only a root is filed into a collection (ADR-059 section 2): the live first push
    /// of a node under a parent goes in with its parent link in one insert, with no
    /// membership edge and never as a plain row first.
    #[tokio::test]
    async fn live_push_of_a_new_child_goes_in_with_its_parent_link() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_parent" => (200, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let consumer = test_consumer(&base, child_fetch());

        consumer
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();

        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_parent".to_string()]
        );
    }

    /// The same rule when an edge's missing endpoint is pushed to heal an FK failure.
    #[tokio::test]
    async fn healing_a_missing_edge_endpoint_inserts_a_child_with_its_parent_link() {
        use crate::push::test_server;

        let fk_body = r#"{"code":"23503","details":"Key (in_node)=(parent-1) is not present in table \"nodes\".","hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |nth, path| match (path, nth) {
            ("/rest/v1/relationships", 1) => (409, fk_body.to_string()),
            ("/rest/v1/relationships", _) => (201, String::new()),
            ("/rest/v1/rpc/insert_node_with_parent", _) => (200, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let consumer = test_consumer(&base, child_fetch());

        consumer
            .handle_rel_upsert(
                rel("r1", "node:parent-1", "node:child-1", "has_child"),
                None,
            )
            .await
            .unwrap();

        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                "/rest/v1/relationships".to_string(),
                "/rest/v1/rpc/insert_node_with_parent".to_string(),
                "/rest/v1/relationships".to_string(),
            ]
        );
    }

    /// The `p_collection_id` of every atomic node insert the server received: `None` for
    /// an explicit JSON null (an unfiled root). The key must be present in every call.
    fn inserted_collections(
        requests: &[crate::push::test_server::Recorded],
    ) -> Vec<Option<String>> {
        requests
            .iter()
            .filter(|r| r.head.contains("/rest/v1/rpc/insert_node_with_member_of"))
            .map(|r| {
                let body: Value = serde_json::from_str(&r.body).expect("JSON body");
                let coll = body
                    .get("p_collection_id")
                    .expect("p_collection_id key present");
                coll.as_str().map(str::to_string)
            })
            .collect()
    }

    /// The live push of a NEW node whose database binding stores no collection (the
    /// sign-in bind stores none) sends it unfiled (a null collection) instead of
    /// skipping it. A database that still names a collection of its own keeps it.
    #[tokio::test]
    async fn live_push_of_a_new_node_without_a_collection_goes_in_unfiled() {
        use crate::push::test_server;

        for (given, expected) in [
            (None, None),
            (Some(""), None),
            (Some(crate::push::LEGACY_DEFAULT_COLLECTION_ID), None),
            (Some("c-own"), Some("c-own".to_string())),
        ] {
            let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
                "/rest/v1/rpc/insert_node_with_member_of" => (201, String::new()),
                _ => (500, format!("unexpected request: {path}")),
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let consumer = test_consumer(&base, landing_fetch(given, None, 1));

            consumer
                .handle_node_upsert("n1".into(), None)
                .await
                .unwrap();

            assert_eq!(
                inserted_collections(&requests.lock().unwrap()),
                vec![expected],
                "collection given as {given:?}"
            );
        }
    }

    /// A node created and typed into before its create event was pushed takes the
    /// UPDATE path, finds no cloud row and is re-inserted: with no collection it goes
    /// in unfiled rather than being dropped.
    #[tokio::test]
    async fn create_race_reinsert_goes_in_unfiled() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path == "/rest/v1/rpc/insert_node_with_member_of" {
                (201, String::new())
            } else if path.starts_with("/rest/v1/nodes") {
                (200, "[]".to_string()) // OCC UPDATE: 0 rows, and the probe: no cloud row
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let consumer = test_consumer(&base, landing_fetch(None, Some(1), 2));

        consumer
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();

        assert_eq!(inserted_collections(&requests.lock().unwrap()), vec![None]);
    }

    /// The edge-before-node heal inserts the missing endpoint through the same atomic
    /// insert: with no collection it goes in unfiled.
    #[tokio::test]
    async fn edge_endpoint_heal_goes_in_unfiled() {
        use crate::push::test_server;

        let fk_body = r#"{"code":"23503","details":"Key (in_node)=(parent-1) is not present in table \"nodes\".","hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |nth, path| match (path, nth) {
            ("/rest/v1/relationships", 1) => (409, fk_body.to_string()),
            ("/rest/v1/relationships", _) => (201, String::new()),
            ("/rest/v1/rpc/insert_node_with_member_of", _) => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let consumer = test_consumer(&base, landing_fetch(None, None, 1));

        consumer
            .handle_rel_upsert(
                rel("r1", "node:parent-1", "node:child-1", "has_child"),
                None,
            )
            .await
            .unwrap();

        assert_eq!(inserted_collections(&requests.lock().unwrap()), vec![None]);
    }

    /// Bulk-flood edge-before-node where BOTH endpoint nodes were dropped: the
    /// first edge insert FK-fails naming the in_node, and after healing it the
    /// retry FK-fails naming the out_node. The consumer must heal the second
    /// endpoint too and land the edge — never surfacing an FK error. Before the
    /// fix the retry's FK propagated as an ERROR and the edge dropped to the sweep
    /// (the 108 ERROR-level `23503`s seen during a large tenant re-seed).
    #[tokio::test]
    async fn edge_fk_violation_heals_both_endpoints() {
        use crate::push::test_server;
        use std::sync::Mutex as StdMutex;

        let in_fk = r#"{"code":"23503","details":"Key (in_node)=(parent-1) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;
        let out_fk = r#"{"code":"23503","details":"Key (out_node)=(child-1) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |nth, path| match (path, nth) {
            // Edge attempt 1 → in_node missing; retry → out_node missing; retry → ok.
            ("/rest/v1/relationships", 1) => (409, in_fk.to_string()),
            ("/rest/v1/relationships", 2) => (409, out_fk.to_string()),
            ("/rest/v1/relationships", _) => (201, String::new()),
            ("/rest/v1/rpc/insert_node_with_member_of", _) => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;

        let fetched: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let fetched_in_closure = fetched.clone();
        let fetch = move |id: String| -> GateFut {
            let fetched = fetched_in_closure.clone();
            Box::pin(async move {
                fetched.lock().expect("fetched lock").push(id.clone());
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "n", "version": 1 }),
                    expected_cloud_version: None,
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 1,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };
        let consumer = test_consumer(&base, fetch);

        consumer
            .handle_rel_upsert(
                rel("r1", "node:parent-1", "node:child-1", "has_child"),
                None,
            )
            .await
            .expect("both-endpoints heal must not surface an FK error");

        assert_eq!(
            *fetched.lock().unwrap(),
            vec!["parent-1".to_string(), "child-1".to_string()],
            "both endpoints resolved locally, in FK order (in_node then out_node)"
        );
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                "/rest/v1/relationships".to_string(),
                "/rest/v1/rpc/insert_node_with_member_of".to_string(),
                "/rest/v1/relationships".to_string(),
                "/rest/v1/rpc/insert_node_with_member_of".to_string(),
                "/rest/v1/relationships".to_string(),
            ],
            "edge → heal parent → edge → heal child → edge, in order"
        );
    }

    /// The safety guarantee: if BOTH endpoints heal but the edge STILL FK-fails
    /// (a concurrent delete, or an unexpected third referent), the consumer stops
    /// after the two bounded heals and DEFERS to the reconciliation sweep — it
    /// returns Ok, never surfacing an ERROR-level 23503 and never looping further.
    #[tokio::test]
    async fn edge_fk_violation_defers_to_sweep_after_two_heals() {
        use crate::push::test_server;
        use std::sync::Mutex as StdMutex;

        let in_fk = r#"{"code":"23503","details":"Key (in_node)=(parent-1) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;
        let out_fk = r#"{"code":"23503","details":"Key (out_node)=(child-1) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        // Every edge attempt FK-fails (1, 2, and the 3rd after both heals); node
        // inserts succeed. The loop is bounded to two heals, then defers.
        let script: Arc<test_server::Script> = Arc::new(move |nth, path| match (path, nth) {
            ("/rest/v1/relationships", 1) => (409, in_fk.to_string()),
            ("/rest/v1/relationships", _) => (409, out_fk.to_string()),
            ("/rest/v1/rpc/insert_node_with_member_of", _) => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;

        let fetched: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let fetched_in_closure = fetched.clone();
        let fetch = move |id: String| -> GateFut {
            let fetched = fetched_in_closure.clone();
            Box::pin(async move {
                fetched.lock().expect("fetched lock").push(id.clone());
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "n", "version": 1 }),
                    expected_cloud_version: None,
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 1,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let consumer = test_consumer_with_state(&base, fetch, Some(state.clone()));

        consumer
            .handle_rel_upsert(
                rel("r1", "node:parent-1", "node:child-1", "has_child"),
                None,
            )
            .await
            .expect("must defer to sweep (Ok), never surface an FK error");

        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                "/rest/v1/relationships".to_string(),
                "/rest/v1/rpc/insert_node_with_member_of".to_string(),
                "/rest/v1/relationships".to_string(),
                "/rest/v1/rpc/insert_node_with_member_of".to_string(),
                "/rest/v1/relationships".to_string(),
            ],
            "bounded to two heals: edge → heal → edge → heal → edge, then stop (no 3rd heal)"
        );
        // The edge was never sent and no error was surfaced: the sweep is the backstop,
        // and the child is owed to it (the heal recorded the child as synced).
        assert!(state.lock().await.has_pending_move("child-1"));
    }

    /// A chat nested under a shared page locally has a parent edge the policy never lets
    /// out. The refusal is final: nothing is owed to the sweep (it would offer the same
    /// edge forever), and a record left over from before is cleared.
    #[tokio::test]
    async fn a_policy_refused_parent_edge_of_a_chat_is_not_owed_and_clears_the_record() {
        let (base, seen) =
            crate::push::test_server::spawn(Arc::new(|_, _| (201, String::new()))).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        setting.record_created_here("chat-1");
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(setting);
        gate.note_chat("chat-1");
        consumer.writer = consumer.writer.clone().with_chat_gate(gate);
        consumer
            .writer
            .typed_wire()
            .set_level(crate::typed_wire::REQUIRED_LEVEL);
        {
            let mut st = state.lock().await;
            st.mark_synced("chat-1", 3);
            st.mark_pending_move("chat-1");
            assert!(st.has_pending_move("chat-1"));
        }

        consumer
            .handle_rel_upsert(rel("r1", "node:page-1", "node:chat-1", "has_child"), None)
            .await
            .expect_err("the writer refuses the edge");
        assert!(
            !state.lock().await.has_pending_move("chat-1"),
            "a refused-by-policy edge is not owed, and the old record is cleared"
        );
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// A SECONDARY collection membership (a node already member_of Default that is
    /// also added to a topic collection) must replicate as its own edge. Before
    /// the fix `member_of` events were dropped, so a topic collection looked empty
    /// on every device but the one that imported it. The consumer now routes the
    /// event through `ensure_member_of`, which POSTs the edge to `relationships`.
    #[tokio::test]
    async fn member_of_event_pushes_the_edge() {
        use crate::push::test_server;

        // ensure_member_of → insert_relationship POSTs to /rest/v1/relationships.
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/relationships" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;

        // Happy path: endpoints already in cloud, so `fetch` is never called.
        let fetch = move |_id: String| -> GateFut { Box::pin(async move { Ok(None) }) };
        let consumer = test_consumer(&base, fetch);

        // Core emits from_id = member (the doc root), to_id = collection.
        consumer
            .handle_rel_upsert(
                rel(
                    "m1",
                    "node:doc-root-1",
                    "node:coll-architecture",
                    "member_of",
                ),
                None,
            )
            .await
            .unwrap();

        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/relationships".to_string()],
            "a member_of event now pushes its edge (previously it was dropped)",
        );
    }

    // ── Mention edges ─────────────────────────────────────────────────────────────

    /// An edge the mention sync adds is pushed as an upsert of the deterministic row,
    /// and recorded as held by the cloud so a delete by id can be resolved later.
    #[tokio::test]
    async fn a_mention_event_pushes_the_edge_and_records_it() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/relationships" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen, requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_rel_upsert(rel("m1", "node:note-a", "node:note-b", "mentions"), None)
            .await
            .unwrap();

        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/relationships".to_string()]
        );
        let sent: Value = serde_json::from_str(&requests.lock().unwrap()[0].body).unwrap();
        assert_eq!(sent["id"], edge_id("note-a", "note-b", "mentions"));
        assert_eq!(sent["in_node"], "note-a");
        assert_eq!(sent["out_node"], "note-b");
        assert_eq!(sent["relationship_type"], "mentions");
        assert_eq!(
            state
                .lock()
                .await
                .edge_endpoints(&edge_id("note-a", "note-b", "mentions")),
            Some(("note-a", "note-b")),
            "a pushed mention is recorded under its id"
        );
    }

    /// An endpoint that is not in the cloud yet holds the edge: nothing is healed
    /// through the parent-edge path, nothing is owed as a parent link, and the edge
    /// is not recorded as held. The mention sweep sends it once both ends exist.
    #[tokio::test]
    async fn a_mention_whose_endpoint_is_missing_is_held_for_the_sweep() {
        use crate::push::test_server;

        let fk = r#"{"code":"23503","details":"Key (out_node)=(note-b) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/relationships" => (409, fk.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_rel_upsert(rel("m1", "node:note-a", "node:note-b", "mentions"), None)
            .await
            .expect("a held edge is not an error");

        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/relationships".to_string()],
            "one attempt, no endpoint insert"
        );
        let st = state.lock().await;
        assert!(
            !st.has_pending_move("note-b"),
            "a mention is not a parent link"
        );
        assert!(st
            .edge_endpoints(&edge_id("note-a", "note-b", "mentions"))
            .is_none());
    }

    /// The workspace's `sync_seq` of the row a typed edge was written as is recorded with the
    /// edge: it is the order that settles two devices' different values of a one-valued
    /// relationship.
    #[tokio::test]
    async fn the_sync_seq_of_a_pushed_typed_edge_is_recorded() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/relationships" => (201, r#"[{"id":"x","sync_seq":42}]"#.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let (state, _dir) = typed_state().await;
        let consumer = test_consumer_at_level(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
            None,
            None,
            crate::typed_wire::EDGE_LEVEL,
        );
        consumer
            .handle_rel_upsert(typed_rel("node:a", "node:b", "tasks", json!({})), None)
            .await
            .unwrap();
        let head = requests.lock().unwrap()[0].head.to_lowercase();
        assert!(head.contains("return=representation"), "{head}");
        let record = state
            .lock()
            .await
            .typed_edge(&edge_id("a", "b", "tasks"))
            .unwrap();
        assert_eq!(record.seq, 42);
    }

    fn typed_rel(from: &str, to: &str, ty: &str, props: Value) -> RelationshipEvent {
        RelationshipEvent {
            id: "r".into(),
            from_id: from.into(),
            to_id: to.into(),
            relationship_type: ty.into(),
            properties: props,
        }
    }

    async fn typed_state() -> (Arc<Mutex<SyncStateManager>>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        (state, dir)
    }

    /// Every kind of edge between two nodes is sent with its properties and recorded as
    /// held by the cloud: the assignee and project of a task (`tasks`), decision links,
    /// `blocks`, `duplicates`, `relates_to` and a relationship a person declared.
    #[tokio::test]
    async fn every_kind_of_edge_is_pushed_with_its_properties_and_recorded() {
        use crate::push::test_server;
        for kind in [
            "tasks",
            "decisions",
            "blocks",
            "duplicates",
            "relates_to",
            "described_by",
        ] {
            let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
                "/rest/v1/relationships" => (201, String::new()),
                _ => (500, format!("unexpected request: {path}")),
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let (state, _dir) = typed_state().await;
            let consumer = test_consumer_at_level(
                &base,
                no_fetch as fn(String) -> GateFut,
                Some(state.clone()),
                None,
                None,
                crate::typed_wire::EDGE_LEVEL,
            );
            consumer
                .handle_rel_upsert(
                    typed_rel("node:a", "node:b", kind, json!({ "since": "2026-11-01" })),
                    None,
                )
                .await
                .unwrap();
            let body: Value = {
                let seen = requests.lock().unwrap();
                assert_eq!(seen.len(), 1, "{kind}");
                serde_json::from_str(&seen[0].body).unwrap()
            };
            assert_eq!(body["relationship_type"], kind);
            assert_eq!(body["in_node"], "a");
            assert_eq!(body["out_node"], "b");
            assert_eq!(
                body["properties"],
                json!({ "since": "2026-11-01" }),
                "{kind}"
            );
            assert_eq!(body["id"], edge_id("a", "b", kind));
            let record = state
                .lock()
                .await
                .typed_edge(&edge_id("a", "b", kind))
                .unwrap();
            assert_eq!(record.state, TypedEdgeState::Synced, "{kind}");
        }
    }

    /// An edge that stays on the device never reaches the cloud: the owner's `has_role`
    /// edge and any edge on the settings singleton.
    #[tokio::test]
    async fn a_device_local_typed_edge_is_never_sent() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (500, "unexpected".to_string()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let consumer = test_consumer_at_level(
            &base,
            no_fetch as fn(String) -> GateFut,
            None,
            None,
            None,
            crate::typed_wire::EDGE_LEVEL,
        );
        for (from, to, kind) in [
            (
                "node:person",
                "node:database-settings-singleton",
                "has_role",
            ),
            ("node:database-settings-singleton", "node:x", "tasks"),
            ("node:x", "node:database-settings-singleton", "blocks"),
        ] {
            let event = DomainEvent::RelationshipCreated {
                relationship: typed_rel(from, to, kind, json!({})),
            };
            assert!(touches_device_local_state(&event), "{kind}");
        }
        consumer
            .handle_rel_upsert(
                typed_rel(
                    "node:person",
                    "node:database-settings-singleton",
                    "has_role",
                    json!({}),
                ),
                None,
            )
            .await
            .unwrap();
        assert!(requests.lock().unwrap().is_empty());
    }

    /// Against a workspace that answers the previous level, a typed edge is not sent and
    /// is kept as owed (not refused, not forgotten).
    #[tokio::test]
    async fn a_typed_edge_for_an_old_workspace_stays_owed_and_unsent() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/typed_wire_level" => (200, "3".to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let (state, _dir) = typed_state().await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer
            .handle_rel_upsert(typed_rel("node:a", "node:b", "tasks", json!({})), None)
            .await
            .expect("a workspace that is not upgraded is not an error");
        let sent: Vec<_> = requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.head.clone())
            .collect();
        assert!(
            sent.iter().all(|h| !h.contains("/rest/v1/relationships")),
            "{sent:?}"
        );
        let record = state
            .lock()
            .await
            .typed_edge(&edge_id("a", "b", "tasks"))
            .unwrap();
        assert_eq!(record.state, TypedEdgeState::Owed);
    }

    /// An endpoint that is not in the cloud yet holds the edge as owed, with no heal and
    /// no refusal.
    #[tokio::test]
    async fn a_typed_edge_whose_endpoint_is_missing_is_owed() {
        use crate::push::test_server;
        let fk = r#"{"code":"23503","details":"Key (out_node)=(b) is not present in table \"nodes\".","message":"violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/relationships" => (409, fk.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let (state, _dir) = typed_state().await;
        let consumer = test_consumer_at_level(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
            None,
            None,
            crate::typed_wire::EDGE_LEVEL,
        );
        consumer
            .handle_rel_upsert(typed_rel("node:a", "node:b", "blocks", json!({})), None)
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "one attempt, no endpoint insert"
        );
        let st = state.lock().await;
        assert_eq!(
            st.typed_edge(&edge_id("a", "b", "blocks")).unwrap().state,
            TypedEdgeState::Owed
        );
        assert!(st.refused_edges_summary().is_none());
    }

    /// A refused edge is recorded with the reason and shown in the status text, once, and
    /// the edge is not owed again.
    #[tokio::test]
    async fn a_refused_typed_edge_is_recorded_and_surfaced() {
        use crate::push::test_server;
        let check = r#"{"code":"23514","message":"new row violates check constraint \"relationships_relationship_type_check\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/relationships" => (400, check.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen) = test_server::spawn(script).await;
        let (state, _dir) = typed_state().await;
        let consumer = test_consumer_at_level(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
            None,
            None,
            crate::typed_wire::EDGE_LEVEL,
        );
        consumer
            .handle_rel_upsert(
                typed_rel("node:a", "node:b", "described_by", json!({})),
                None,
            )
            .await
            .expect("a refusal is not a fault to retry");
        let st = state.lock().await;
        let record = st.typed_edge(&edge_id("a", "b", "described_by")).unwrap();
        assert_eq!(record.state, TypedEdgeState::Refused);
        assert!(!record.reason.is_empty());
        let notice = st.status_notice().unwrap();
        assert!(notice.contains("described_by"), "{notice}");
        assert!(notice.contains("not synced"), "{notice}");
        assert!(st.typed_edges_in(TypedEdgeState::Owed).is_empty());
    }

    const RLS_DENIED: &str = r#"{"code":"42501","message":"new row violates row-level security policy for table \"relationships\""}"#;

    /// The workspace's access check refuses a typed edge (a member who may not write into a
    /// restricted collection, a person who cannot reach one of the two items) once both
    /// nodes are known to be there: one attempt, a record that carries the access reason, a
    /// notice in the status text, nothing owed, and no fault for the retry timer.
    #[tokio::test]
    async fn an_edge_the_workspaces_access_check_refuses_is_shown_and_not_retried() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/relationships" => (403, RLS_DENIED.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let (state, _dir) = typed_state().await;
        {
            let mut st = state.lock().await;
            st.mark_synced("a", 1);
            st.mark_synced("b", 1);
        }
        let consumer = test_consumer_at_level(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
            None,
            None,
            crate::typed_wire::EDGE_LEVEL,
        );
        consumer
            .handle_rel_upsert(typed_rel("node:a", "node:b", "blocks", json!({})), None)
            .await
            .expect("a refusal is not a fault to retry");
        assert_eq!(seen.lock().unwrap().len(), 1, "one attempt");
        let st = state.lock().await;
        let record = st.typed_edge(&edge_id("a", "b", "blocks")).unwrap();
        assert_eq!(record.state, TypedEdgeState::Refused);
        assert_eq!(record.reason, crate::state::ACCESS_REFUSAL);
        assert!(st.typed_edges_in(TypedEdgeState::Owed).is_empty());
        let notice = st.status_notice().unwrap();
        assert!(
            notice.contains("blocks") && notice.contains("not synced"),
            "{notice}"
        );
    }

    /// The same refusal while an endpoint is not known to be in the workspace says nothing
    /// (the access check runs before the foreign key): the edge stays owed, is not shown as
    /// refused, and the retry timer hears of it.
    #[tokio::test]
    async fn an_access_refusal_before_the_nodes_are_in_the_workspace_keeps_the_edge_owed() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/relationships" => (403, RLS_DENIED.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen) = test_server::spawn(script).await;
        let (state, _dir) = typed_state().await;
        let consumer = test_consumer_at_level(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
            None,
            None,
            crate::typed_wire::EDGE_LEVEL,
        );
        consumer
            .handle_rel_upsert(typed_rel("node:a", "node:b", "blocks", json!({})), None)
            .await
            .unwrap();
        let st = state.lock().await;
        assert_eq!(
            st.typed_edge(&edge_id("a", "b", "blocks")).unwrap().state,
            TypedEdgeState::Owed
        );
        assert!(st.refused_edges_summary().is_none());
    }

    /// A removed typed edge is deleted by its id and its record forgotten; a delete that
    /// cannot be sent is recorded as owed.
    #[tokio::test]
    async fn a_removed_typed_edge_is_deleted_by_id_or_owed() {
        use crate::push::test_server;
        let id = edge_id("a", "b", "tasks");
        let body = format!(r#"[{{"id":"{id}"}}]"#);
        let up = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let up_srv = up.clone();
        let script: Arc<test_server::Script> = Arc::new(move |_, path| {
            if !path.starts_with("/rest/v1/relationships") {
                (500, format!("unexpected request: {path}"))
            } else if up_srv.load(std::sync::atomic::Ordering::SeqCst) {
                (200, body.clone())
            } else {
                (503, "down".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let (state, _dir) = typed_state().await;
        state.lock().await.set_typed_edge(&TypedEdge::new(
            "a",
            "b",
            "tasks",
            TypedEdgeState::Synced,
        ));
        let consumer = test_consumer_at_level(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
            None,
            None,
            crate::typed_wire::EDGE_LEVEL,
        );
        consumer
            .handle_rel_delete("node:a", "node:b", "tasks", None)
            .await
            .unwrap();
        assert!(requests.lock().unwrap()[0].head.starts_with("DELETE"));
        assert!(state.lock().await.typed_edge(&id).is_none());

        up.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(consumer
            .handle_rel_delete("node:a", "node:b", "tasks", None)
            .await
            .is_err());
        assert_eq!(
            state.lock().await.typed_edge(&id).unwrap().state,
            TypedEdgeState::RemovalOwed
        );
    }

    /// A removed mention is deleted by the edge id, and the id stops resolving.
    #[tokio::test]
    async fn a_mention_removal_deletes_the_edge_by_id_and_forgets_it() {
        use crate::push::test_server;

        let id = edge_id("note-a", "note-b", "mentions");
        let body = format!(r#"[{{"id":"{id}"}}]"#);
        let script: Arc<test_server::Script> = Arc::new(move |_, path| {
            if path.starts_with("/rest/v1/relationships") {
                (200, body.clone())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        state
            .lock()
            .await
            .record_edge_endpoints(&id, "note-a", "note-b");
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_rel_delete("node:note-a", "node:note-b", "mentions", None)
            .await
            .unwrap();

        {
            let reqs = requests.lock().unwrap();
            assert_eq!(reqs.len(), 1);
            assert!(
                reqs[0].head.starts_with("DELETE /rest/v1/relationships?"),
                "{}",
                reqs[0].head
            );
            assert!(
                reqs[0].head.contains(&format!("id=eq.{id}")),
                "{}",
                reqs[0].head
            );
        }
        assert!(state.lock().await.edge_endpoints(&id).is_none());
    }

    /// A PostgREST that takes node tombstones and edge deletes (answering each with a
    /// row); the read of which nodes are deleted answers `deleted_nodes`.
    fn node_and_edge_delete_script(
        deleted_nodes: &'static [&'static str],
    ) -> Arc<crate::push::test_server::Script> {
        Arc::new(move |_, path| {
            if let Some(rest) = path.strip_prefix("/rest/v1/nodes?id=eq.") {
                let id = rest.split('&').next().unwrap_or_default();
                (200, format!(r#"[{{"id":"{id}","version":2}}]"#))
            } else if path.starts_with("/rest/v1/nodes") && path.contains("is_deleted=eq.true") {
                let rows: Vec<String> = deleted_nodes
                    .iter()
                    .map(|id| format!(r#"{{"id":"{id}"}}"#))
                    .collect();
                (200, format!("[{}]", rows.join(",")))
            } else if path.starts_with("/rest/v1/relationships") {
                (200, r#"[{"id":"x"}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    /// The edge ids named by the edge deletes a recording server saw, and how many
    /// requests carried them.
    fn edge_deletes(
        requests: &Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) -> (Vec<String>, usize) {
        let heads: Vec<String> = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.head.starts_with("DELETE /rest/v1/relationships?"))
            .map(|r| r.head.clone())
            .collect();
        let ids = heads
            .iter()
            .flat_map(|h| {
                h.replace("%22", " ")
                    .split(|c: char| !(c.is_ascii_hexdigit() || c == '-'))
                    .filter(|t| t.len() == 36)
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .collect();
        (ids, heads.len())
    }

    async fn state_in(dir: &std::path::Path) -> Arc<Mutex<SyncStateManager>> {
        Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("state.json")).unwrap(),
        ))
    }

    /// Deleting a note removes its edge rows locally with no edge event, so once the
    /// cloud has taken the note's delete the delete of the mention edges recorded for it
    /// (as source or as target) goes by id, in one request, and only those.
    #[tokio::test]
    async fn deleting_a_note_deletes_its_recorded_mention_edges_by_id() {
        let (base, _seen, requests) =
            crate::push::test_server::spawn_recording(node_and_edge_delete_script(&[])).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let out = edge_id("note-a", "note-b", "mentions");
        let inc = edge_id("note-c", "note-a", "mentions");
        let other = edge_id("note-d", "note-e", "mentions");
        let child = edge_id("note-a", "note-x", "has_child");
        {
            let mut st = state.lock().await;
            st.record_edge_endpoints(&out, "note-a", "note-b");
            st.record_edge_endpoints(&inc, "note-c", "note-a");
            st.record_edge_endpoints(&other, "note-d", "note-e");
            st.record_edge_endpoints(&child, "note-a", "note-x");
        }
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_node_delete("note-a".to_string(), "text", None)
            .await
            .unwrap();

        let (mut sent, n) = edge_deletes(&requests);
        sent.sort();
        let mut want = vec![out.clone(), inc.clone()];
        want.sort();
        assert_eq!(sent, want, "both mention edges of the note, by id");
        assert_eq!(n, 1, "in one request");
        let st = state.lock().await;
        assert!(st.edge_endpoints(&out).is_none() && st.edge_endpoints(&inc).is_none());
        assert!(st.edge_endpoints(&other).is_some(), "another note's edge");
        assert!(
            st.edge_endpoints(&child).is_some(),
            "a parent edge is not a mention"
        );
        let reqs = requests.lock().unwrap();
        let node_at = reqs
            .iter()
            .position(|r| r.head.starts_with("PATCH /rest/v1/nodes?id=eq.note-a"))
            .expect("the note's own delete");
        let edge_at = reqs
            .iter()
            .position(|r| r.head.starts_with("DELETE /rest/v1/relationships?"))
            .unwrap();
        assert!(node_at < edge_at, "the edges go after the note's delete");
    }

    /// The rig's clean-up: many linked notes deleted together. Every edge between them
    /// is deleted exactly once, whatever the number (no cap), and none is left recorded.
    #[tokio::test]
    async fn deleting_many_linked_notes_deletes_every_mention_edge_once() {
        let (base, _seen, requests) =
            crate::push::test_server::spawn_recording(node_and_edge_delete_script(&[])).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let notes: Vec<String> = (0..12).map(|i| format!("n{i:02}")).collect();
        let mut want = Vec::new();
        {
            let mut st = state.lock().await;
            for (i, a) in notes.iter().enumerate() {
                for b in notes.iter().skip(i + 1) {
                    let id = edge_id(a, b, "mentions");
                    st.record_edge_endpoints(&id, a, b);
                    want.push(id);
                }
            }
        }
        assert!(want.len() > 60, "more edges than any removal cap");
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        for n in &notes {
            consumer
                .handle_node_delete(n.clone(), "text", None)
                .await
                .unwrap();
        }

        let (mut sent, _) = edge_deletes(&requests);
        sent.sort();
        want.sort();
        assert_eq!(sent, want, "each edge deleted once");
        assert!(state.lock().await.edge_endpoints_snapshot().is_empty());
    }

    /// More edges than one request holds go in chunks of 100.
    #[tokio::test]
    async fn mention_edge_deletes_are_batched_at_a_hundred() {
        let (base, _seen, requests) =
            crate::push::test_server::spawn_recording(node_and_edge_delete_script(&[])).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        {
            let mut st = state.lock().await;
            for i in 0..250 {
                let t = format!("t{i:03}");
                st.record_edge_endpoints(&edge_id("hub", &t, "mentions"), "hub", &t);
            }
        }
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_node_delete("hub".to_string(), "text", None)
            .await
            .unwrap();

        let (ids, n) = edge_deletes(&requests);
        assert_eq!((ids.len(), n), (250, 3));
        assert!(state.lock().await.edge_endpoints_snapshot().is_empty());
    }

    /// An edge delete that fails leaves the edges recorded and asks for a sweep pass
    /// (the retry trigger); the first failed request stops the rest.
    #[tokio::test]
    async fn a_failed_mention_edge_delete_stays_recorded_and_arms_a_retry() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.") {
                (200, r#"[{"id":"note-a","version":2}]"#.to_string())
            } else {
                (503, "upstream unavailable".to_string())
            }
        });
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        {
            let mut st = state.lock().await;
            for i in 0..150 {
                let t = format!("t{i:03}");
                st.record_edge_endpoints(&edge_id("note-a", &t, "mentions"), "note-a", &t);
            }
        }
        let signal = Arc::new(Notify::new());
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.push_failed = Some(signal.clone());

        consumer
            .handle_node_delete("note-a".to_string(), "text", None)
            .await
            .unwrap();

        assert_eq!(state.lock().await.edge_endpoints_snapshot().len(), 150);
        tokio::time::timeout(std::time::Duration::from_secs(1), signal.notified())
            .await
            .expect("a sweep pass is asked for");
        assert_eq!(edge_deletes(&requests).1, 1, "stopped at the first failure");
    }

    /// A delete the database refuses (zero rows) while the cloud still holds the note
    /// live (it may be brought back) deletes none of its edges; a refusal that finds a
    /// tombstone does.
    #[tokio::test]
    async fn a_refused_node_delete_keeps_the_edges_unless_the_note_is_a_tombstone() {
        for (deleted_nodes, expect_delete) in [(&[][..], false), (&["note-a"][..], true)] {
            let script: Arc<crate::push::test_server::Script> = {
                let inner = node_and_edge_delete_script(deleted_nodes);
                Arc::new(move |n, path| {
                    if path.starts_with("/rest/v1/nodes?id=eq.note-a") {
                        (200, "[]".to_string())
                    } else {
                        inner(n, path)
                    }
                })
            };
            let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
            let dir = tempfile::tempdir().unwrap();
            let state = state_in(dir.path()).await;
            let id = edge_id("note-a", "note-b", "mentions");
            state
                .lock()
                .await
                .record_edge_endpoints(&id, "note-a", "note-b");
            let consumer = test_consumer_with_state(
                &base,
                no_fetch as fn(String) -> GateFut,
                Some(state.clone()),
            );

            consumer
                .handle_node_delete("note-a".to_string(), "text", None)
                .await
                .unwrap();

            assert_eq!(edge_deletes(&requests).1 == 1, expect_delete);
            assert_eq!(
                state.lock().await.edge_endpoints(&id).is_none(),
                expect_delete
            );
        }
    }

    /// A note delete that only reaches the outbox (offline, a 5xx) deletes no edge; when
    /// the drain finally gets the delete through, the edges go then.
    #[tokio::test]
    async fn queued_note_delete_sends_its_edge_deletes_when_the_retry_lands() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|nth, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.note-a") {
                if nth == 1 {
                    (503, "upstream unavailable".to_string())
                } else {
                    (200, r#"[{"id":"note-a","version":2}]"#.to_string())
                }
            } else if path.starts_with("/rest/v1/relationships") {
                (200, r#"[{"id":"x"}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let id = edge_id("note-a", "note-b", "mentions");
        state
            .lock()
            .await
            .record_edge_endpoints(&id, "note-a", "note-b");
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_node_delete("note-a".to_string(), "text", None)
            .await
            .unwrap();
        assert_eq!(edge_deletes(&requests).1, 0, "the delete is only queued");
        assert!(state.lock().await.edge_endpoints(&id).is_some());

        consumer.drain_pending_deletes().await;

        assert_eq!(edge_deletes(&requests).0, vec![id.clone()]);
        assert!(state.lock().await.edge_endpoints(&id).is_none());
    }

    /// A writer pointed at a recording server, as the free drain functions take it.
    fn writer_at(base: &str) -> PostgrestWriter {
        PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(base, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                    crate::typed_wire::REQUIRED_LEVEL,
                )),
            Arc::new(EchoGuard::new()),
        )
    }

    /// The queued delete lands in the drain, but the edge delete behind it fails: the
    /// drain reports `edges_failed` (the caller arms the sweep retry), the owed delete is
    /// settled, and the edges stay recorded for the sweep.
    #[tokio::test]
    async fn a_failing_edge_delete_after_a_queued_node_delete_lands_reports_edges_failed() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.note-a") {
                (200, r#"[{"id":"note-a","version":2}]"#.to_string())
            } else {
                (503, "upstream unavailable".to_string())
            }
        });
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let id = edge_id("note-a", "note-b", "mentions");
        {
            let mut st = state.lock().await;
            st.record_edge_endpoints(&id, "note-a", "note-b");
            st.mark_pending_delete("note-a");
        }

        let (cleared, edges_failed) = retry_pending_deletes_settling_edges(
            &writer_at(&base),
            "jwt",
            &state,
            None,
            &CloudTimeCache::new(),
        )
        .await;

        assert_eq!(cleared, 1, "the node delete landed");
        assert!(edges_failed, "the failed edge delete is reported");
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(
            state.lock().await.edge_endpoints(&id).is_some(),
            "the edge stays recorded"
        );
        assert_eq!(edge_deletes(&requests).1, 1);
    }

    /// The drain's batch read (which of the refused deletes are tombstones) failing is a
    /// failure too: nothing is sent and the edges stay recorded.
    #[tokio::test]
    async fn a_failed_tombstone_read_in_the_drain_reports_edges_failed() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.note-a") {
                (200, "[]".to_string())
            } else {
                (503, "upstream unavailable".to_string())
            }
        });
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let id = edge_id("note-a", "note-b", "mentions");
        {
            let mut st = state.lock().await;
            st.record_edge_endpoints(&id, "note-a", "note-b");
            st.mark_pending_delete("note-a");
        }

        let (_, edges_failed) = retry_pending_deletes_settling_edges(
            &writer_at(&base),
            "jwt",
            &state,
            None,
            &CloudTimeCache::new(),
        )
        .await;

        assert!(edges_failed);
        assert!(state.lock().await.edge_endpoints(&id).is_some());
        assert_eq!(edge_deletes(&requests).1, 0);
    }

    /// A refused node delete is confirmed against the cloud before its edges go. When the
    /// confirming read fails, nothing is deleted, the edges stay recorded and a sweep pass
    /// is asked for.
    #[tokio::test]
    async fn a_failed_confirm_probe_keeps_the_edges_recorded_and_arms_a_retry() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.note-a") {
                (200, "[]".to_string())
            } else {
                (503, "upstream unavailable".to_string())
            }
        });
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let id = edge_id("note-a", "note-b", "mentions");
        state
            .lock()
            .await
            .record_edge_endpoints(&id, "note-a", "note-b");
        let signal = Arc::new(Notify::new());
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.push_failed = Some(signal.clone());

        consumer
            .handle_node_delete("note-a".to_string(), "text", None)
            .await
            .unwrap();

        assert!(state.lock().await.edge_endpoints(&id).is_some());
        assert_eq!(edge_deletes(&requests).1, 0, "nothing was sent");
        tokio::time::timeout(std::time::Duration::from_secs(1), signal.notified())
            .await
            .expect("a sweep pass is asked for");
    }

    /// Every recorded edge of a deleted note is held by the gate (an admitted chat's edge
    /// while the workspace is not typed yet): nothing is sent, the edges stay recorded,
    /// and the call reports a failure so the caller arms a retry rather than relying on
    /// the next pass.
    #[tokio::test]
    async fn a_batch_wholly_held_by_the_gate_is_reported_so_a_retry_is_armed() {
        let (base, _seen, requests) =
            crate::push::test_server::spawn_recording(node_and_edge_delete_script(&[])).await;
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        setting.record_created_here("chat-1");
        setting.record_created_here("msg-1");
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(setting);
        gate.note_chat("chat-1");
        gate.note_chat("msg-1");
        let writer = writer_at(&base).with_chat_gate(gate);
        writer.typed_wire().set_level(0);
        assert!(!writer.typed_wire().is_upgraded());
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let id = edge_id("chat-1", "msg-1", "mentions");
        state
            .lock()
            .await
            .record_edge_endpoints(&id, "chat-1", "msg-1");

        let outcome = delete_recorded_mention_edges(&writer, "jwt", &state, "chat-1").await;

        assert!(outcome.is_err(), "the held edge is reported: {outcome:?}");
        assert!(state.lock().await.edge_endpoints(&id).is_some());
        assert_eq!(edge_deletes(&requests).1, 0, "nothing was sent");

        // Once the workspace is typed the same call sends it and forgets it.
        writer
            .typed_wire()
            .set_level(crate::typed_wire::REQUIRED_LEVEL);
        delete_recorded_mention_edges(&writer, "jwt", &state, "chat-1")
            .await
            .expect("no longer held");
        assert!(state.lock().await.edge_endpoints(&id).is_none());
    }

    /// A delete applied from the cloud (the sync origin tag) is not this device's to
    /// send: it deletes no edge here.
    #[tokio::test]
    async fn a_node_delete_from_the_cloud_sends_no_edge_delete() {
        let (base, _seen, requests) =
            crate::push::test_server::spawn_recording(node_and_edge_delete_script(&[])).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_in(dir.path()).await;
        let id = edge_id("note-a", "note-b", "mentions");
        state
            .lock()
            .await
            .record_edge_endpoints(&id, "note-a", "note-b");
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_event(EventEnvelope {
                event: DomainEvent::NodeDeleted {
                    id: "note-a".to_string(),
                    node_type: "text".to_string(),
                },
                metadata: nodespace_core::EventMetadata {
                    source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                    playbook_context: None,
                },
            })
            .await
            .unwrap();

        assert!(requests.lock().unwrap().is_empty());
        assert!(state.lock().await.edge_endpoints(&id).is_some());
    }

    /// A mention that reaches the push consumer with the Sync client's tag came from
    /// the cloud: it is never sent back.
    #[tokio::test]
    async fn an_applied_mention_is_not_echoed_back() {
        let (base, seen) =
            crate::push::test_server::spawn(Arc::new(|_, _| (201, String::new()))).await;
        let consumer = test_consumer(&base, no_fetch as fn(String) -> GateFut);
        let from_cloud = |event: DomainEvent| EventEnvelope {
            event,
            metadata: nodespace_core::EventMetadata {
                source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                playbook_context: None,
            },
        };
        consumer
            .handle_event(from_cloud(DomainEvent::RelationshipCreated {
                relationship: rel("m1", "node:a", "node:b", "mentions"),
            }))
            .await
            .unwrap();
        consumer
            .handle_event(from_cloud(DomainEvent::RelationshipDeleted {
                id: "m1".into(),
                from_id: "node:a".into(),
                to_id: "node:b".into(),
                relationship_type: "mentions".into(),
            }))
            .await
            .unwrap();
        assert!(seen.lock().unwrap().is_empty());
    }

    // ── Collection removals (#737) ────────────────────────────────────────────────

    fn typed_fetch(node_type: &'static str) -> impl Fn(String) -> GateFut + Send + Sync + 'static {
        typed_fetch_in(node_type, None)
    }

    /// Like [`typed_fetch`], for a node that names `collection`.
    fn typed_fetch_in(
        node_type: &'static str,
        collection: Option<&'static str>,
    ) -> impl Fn(String) -> GateFut + Send + Sync + 'static {
        move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": node_type, "content": "x", "version": 1 }),
                    expected_cloud_version: None,
                    collection_id: collection.map(str::to_string),
                    version: 1,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        }
    }

    fn delete_requests(requests: &[crate::push::test_server::Recorded]) -> Vec<String> {
        requests
            .iter()
            .filter(|r| r.head.starts_with("DELETE "))
            .map(|r| r.head.lines().next().unwrap_or_default().to_string())
            .collect()
    }

    /// A fetch that answers with a node of `node_type` sitting at `parent`.
    fn placed_fetch(
        node_type: &'static str,
        parent: LocalParent,
    ) -> impl Fn(String) -> GateFut + Send + Sync + 'static {
        move |id: String| {
            let parent = parent.clone();
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": node_type, "content": "x", "version": 1 }),
                    expected_cloud_version: None,
                    collection_id: None,
                    version: 1,
                    local_modified_at: Utc::now(),
                    local_parent_id: parent,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        }
    }

    /// Every request the recorded cloud saw, as `METHOD path` (first line) plus its body.
    fn request_lines(requests: &[crate::push::test_server::Recorded]) -> Vec<(String, String)> {
        requests
            .iter()
            .map(|r| {
                (
                    r.head.lines().next().unwrap_or_default().to_string(),
                    r.body.clone(),
                )
            })
            .collect()
    }

    fn cloud_for_membership_moves() -> Arc<crate::push::test_server::Script> {
        Arc::new(|_, path: &str| {
            if path == "/rest/v1/relationships" {
                (201, String::new())
            } else if path.starts_with("/rest/v1/relationships?") {
                (200, r#"[{"id":"e1"}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    /// Making a nested node a root needs no filing: an unfiled root is the normal state, so
    /// once the old parent edge is gone nothing is posted (no member_of edge, no seed).
    #[tokio::test]
    async fn promoting_a_nested_node_to_a_root_files_it_nowhere() {
        use crate::push::test_server;

        for (node_type, delete_rows) in [
            ("text", r#"[{"id":"e1"}]"#),
            ("text", "[]"),
            ("person", r#"[{"id":"e1"}]"#),
        ] {
            let script: Arc<test_server::Script> = Arc::new(move |_, path: &str| {
                if path == "/rest/v1/relationships" {
                    (201, String::new())
                } else {
                    (200, delete_rows.to_string())
                }
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = direct_writer(&base);

            let _ = repush_parent_move(
                &writer,
                || "jwt".to_string(),
                "n-1",
                Some("p-1"),
                Some(7),
                None,
                None,
            )
            .await;

            let lines = request_lines(&requests.lock().unwrap());
            assert!(
                lines.iter().all(|(h, _)| !h.starts_with("POST ")),
                "{node_type} {delete_rows}: nothing is filed: {lines:?}"
            );
        }
    }

    /// The live push needs no membership bookkeeping for the retired default collection: a
    /// new parent edge for a child sends the edge only (no membership delete, even when an
    /// older state recorded the retired default membership), and a has_child delete for a
    /// child that is a root now sends only the delete (an unfiled root is the normal state,
    /// nothing is filed). Nothing is posted to the cloud for the retired collection.
    #[tokio::test]
    async fn the_live_push_sends_only_the_edge_for_a_move() {
        use crate::push::test_server;

        let (base, _seen, requests) =
            test_server::spawn_recording(cloud_for_membership_moves()).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let held = crate::push::postgrest::member_of_edge_id(
            crate::push::LEGACY_DEFAULT_COLLECTION_ID,
            "n-1",
        );
        state.lock().await.record_edge_endpoints(
            &held,
            crate::push::LEGACY_DEFAULT_COLLECTION_ID,
            "n-1",
        );
        let consumer = test_consumer_with_state(
            &base,
            placed_fetch("text", LocalParent::Under("p-1".into())),
            Some(state.clone()),
        );
        consumer
            .handle_rel_upsert(rel("r1", "node:p-1", "node:n-1", "has_child"), None)
            .await
            .unwrap();
        let lines = request_lines(&requests.lock().unwrap());
        assert_eq!(lines.len(), 1, "only the edge goes out: {lines:?}");
        assert!(
            lines[0].0.starts_with("POST /rest/v1/relationships"),
            "{lines:?}"
        );

        // Root after the delete: only the delete, nothing filed.
        let (base, _seen, requests) =
            test_server::spawn_recording(cloud_for_membership_moves()).await;
        let consumer = test_consumer(&base, placed_fetch("text", LocalParent::Root));
        consumer
            .handle_rel_delete("node:p-1", "node:n-1", "has_child", None)
            .await
            .unwrap();
        let lines = request_lines(&requests.lock().unwrap());
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].0.starts_with("DELETE "), "{lines:?}");
    }

    /// A `member_of` edge into the retired default collection exists only in a device's local
    /// copy: it is never pushed (the cloud has no such row, and the old heal would re-create it).
    #[tokio::test]
    async fn a_member_of_into_the_retired_default_collection_is_never_pushed() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = test_server::spawn(script).await;
        let consumer = test_consumer(&base, typed_fetch("text"));

        consumer
            .handle_rel_upsert(
                rel(
                    "m1",
                    "node:note-1",
                    &format!("node:{}", crate::push::LEGACY_DEFAULT_COLLECTION_ID),
                    "member_of",
                ),
                None,
            )
            .await
            .unwrap();

        assert!(
            seen.lock().unwrap().is_empty(),
            "{:?}",
            seen.lock().unwrap()
        );
    }

    /// The retired default collection's local row is never pushed by the live path.
    #[tokio::test]
    async fn the_retired_default_collection_row_is_never_pushed() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = test_server::spawn(script).await;
        let consumer = test_consumer(&base, typed_fetch("collection"));

        consumer
            .handle_node_upsert(crate::push::LEGACY_DEFAULT_COLLECTION_ID.into(), None)
            .await
            .unwrap();

        assert!(
            seen.lock().unwrap().is_empty(),
            "{:?}",
            seen.lock().unwrap()
        );
    }

    /// The cloud's refusal of a membership edge for a node with a parent is final on the
    /// live path: no error, so nothing is retried.
    #[tokio::test]
    async fn a_root_only_membership_refusal_is_not_retried_on_the_live_path() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| {
            (
                400,
                r#"{"code":"23514","hint":"root_only_membership","message":"no"}"#.to_string(),
            )
        });
        let (base, _seen) = test_server::spawn(script).await;
        let consumer = test_consumer(&base, typed_fetch("text"));
        consumer
            .handle_rel_upsert(rel("m1", "node:note-1", "node:coll-a", "member_of"), None)
            .await
            .expect("a final refusal is not an error");
    }

    /// Taking a note out of a collection deletes its `member_of` edge in the cloud, and
    /// the edge stops being a base to judge later removals against.
    #[tokio::test]
    async fn removing_a_note_from_a_collection_deletes_the_cloud_edge() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> =
            Arc::new(|_, _| (200, r#"[{"id":"e1"}]"#.to_string()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let edge = crate::push::postgrest::member_of_edge_id("coll-a", "note-1");
        state
            .lock()
            .await
            .record_edge_endpoints(&edge, "coll-a", "note-1");
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        consumer
            .handle_rel_delete("node:note-1", "node:coll-a", "member_of", None)
            .await
            .unwrap();

        let deletes = delete_requests(&requests.lock().unwrap());
        assert_eq!(deletes.len(), 1, "{deletes:?}");
        assert!(deletes[0].contains("in_node=eq.coll-a"), "{deletes:?}");
        assert!(deletes[0].contains("out_node=eq.note-1"), "{deletes:?}");
        assert!(
            deletes[0].contains("relationship_type=eq.member_of"),
            "{deletes:?}"
        );
        assert!(
            state.lock().await.edge_endpoints(&edge).is_none(),
            "the removed edge is no longer a synced base"
        );
    }

    /// A cloud that answers a member_of DELETE with `delete_status`/`delete_body` and the
    /// presence read (a GET of the edge) with the edge standing or not.
    fn removal_cloud(
        delete: (u16, &'static str),
        edge_stands: bool,
    ) -> Arc<crate::push::test_server::HeaderScript> {
        Arc::new(move |_, path| {
            if path.starts_with("/rest/v1/relationships?") && path.contains("select=id") {
                // The read pages by key: the page after the edge holds nothing.
                let rows = if edge_stands && !path.contains("id=gt.") {
                    r#"[{"id":"00000000-0000-4000-8000-000000000001","in_node":"coll-a","out_node":"note-1"}]"#
                } else {
                    "[]"
                };
                (200, Vec::new(), rows.to_string())
            } else {
                (delete.0, Vec::new(), delete.1.to_string())
            }
        })
    }

    /// The database refuses to take a note out of a restricted collection and the edge
    /// stands: the person is told (a notice and a record in the local journal, with the
    /// note's text), instead of the membership silently coming back on the next pull. A
    /// delete that removed nothing because the edge is already gone tells nobody.
    #[tokio::test]
    async fn a_refused_removal_is_reported_and_an_already_gone_edge_is_not() {
        use crate::push::test_server;
        for (edge_stands, reported) in [(true, 1usize), (false, 0usize)] {
            let (base, _seen, _requests) =
                test_server::spawn_recording_with_headers(removal_cloud((200, "[]"), edge_stands))
                    .await;
            let (handling, _local, _dir) = handling(true);
            let consumer =
                test_consumer_full(&base, typed_fetch("text"), None, Some(handling.clone()));

            consumer
                .handle_rel_delete("node:note-1", "node:coll-a", "member_of", None)
                .await
                .unwrap();

            let records = handling.journal().read_all();
            assert_eq!(records.len(), reported, "edge stands: {edge_stands}");
            if reported == 1 {
                assert_eq!(records[0].node_id, "note-1");
                assert_eq!(records[0].cause, ConflictCause::Rls);
                assert_eq!(records[0].losing_content.as_deref(), Some("x"));
            }
        }
    }

    /// A 4xx from the database is its final answer too: the removal is refused, reported
    /// once, and no longer owed.
    #[tokio::test]
    async fn a_removal_refused_with_a_client_error_is_reported_and_settled() {
        use crate::push::test_server;
        let (base, _seen, _requests) = test_server::spawn_recording_with_headers(removal_cloud(
            (403, r#"{"code":"42501","message":"denied"}"#),
            true,
        ))
        .await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let (handling, _local, _jdir) = handling(true);
        let consumer = test_consumer_full(
            &base,
            typed_fetch("text"),
            Some(state.clone()),
            Some(handling.clone()),
        );

        consumer
            .handle_rel_delete("node:note-1", "node:coll-a", "member_of", None)
            .await
            .unwrap();

        assert_eq!(handling.journal().read_all().len(), 1);
        assert!(!state
            .lock()
            .await
            .has_pending_member_removal("coll-a", "note-1"));
    }

    /// A removal the cloud answers with 401 (the token expired) was never judged by the
    /// database: it is an error, the removal stays owed for the retry, and nobody is told
    /// of a refusal that did not happen.
    #[tokio::test]
    async fn a_removal_answered_with_an_expired_token_stays_owed() {
        use crate::push::test_server;
        let (base, _seen, _requests) = test_server::spawn_recording_with_headers(removal_cloud(
            (401, r#"{"code":"PGRST303","message":"JWT expired"}"#),
            true,
        ))
        .await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let (handling, _local, _jdir) = handling(true);
        let consumer = test_consumer_full(
            &base,
            typed_fetch("text"),
            Some(state.clone()),
            Some(handling.clone()),
        );

        let r = consumer
            .handle_rel_delete("node:note-1", "node:coll-a", "member_of", None)
            .await;

        assert!(r.is_err(), "the failed send is reported");
        assert!(state
            .lock()
            .await
            .has_pending_member_removal("coll-a", "note-1"));
        assert!(handling.journal().read_all().is_empty());
    }

    /// A removal from a collection of an AI chat stays on the device: nothing is sent and
    /// nothing is owed (the debt would never be payable).
    #[tokio::test]
    async fn a_removal_of_a_chats_note_is_not_owed() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));
        consumer.writer.chat_gate().note_chat("note-1");

        consumer
            .handle_member_of_delete("node:note-1", "node:coll-a")
            .await
            .unwrap();

        assert!(requests.lock().unwrap().is_empty());
        assert!(!state
            .lock()
            .await
            .has_pending_member_removal("coll-a", "note-1"));
    }

    /// Three removals never reach the cloud: out of the retired default collection (the
    /// cloud has no such row), a person's membership (the roster is
    /// changed through the people flows), and a node that is gone locally (its own
    /// delete carries the edge).
    #[tokio::test]
    async fn removals_that_must_stay_local_send_nothing() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (200, "[]".to_string()));

        let (base, _seen, requests) = test_server::spawn_recording(script.clone()).await;
        let consumer = test_consumer(&base, typed_fetch("text"));
        consumer
            .handle_rel_delete(
                "node:note-1",
                &format!("node:{}", crate::push::LEGACY_DEFAULT_COLLECTION_ID),
                "member_of",
                None,
            )
            .await
            .unwrap();
        assert!(
            requests.lock().unwrap().is_empty(),
            "retired default collection"
        );

        let (base, _seen, requests) = test_server::spawn_recording(script.clone()).await;
        let consumer = test_consumer(&base, typed_fetch("person"));
        consumer
            .handle_rel_delete("node:person-1", "node:coll-a", "member_of", None)
            .await
            .unwrap();
        assert!(requests.lock().unwrap().is_empty(), "a person");

        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let consumer = test_consumer(&base, no_fetch);
        consumer
            .handle_rel_delete("node:gone-1", "node:coll-a", "member_of", None)
            .await
            .unwrap();
        assert!(requests.lock().unwrap().is_empty(), "a node gone locally");
    }

    /// A removal the database refuses (nothing deleted) is not an error and is not owed
    /// any longer: the edge stays in the cloud and the pull may restore the membership.
    #[tokio::test]
    async fn a_refused_removal_is_no_longer_owed() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        consumer
            .handle_rel_delete("node:note-1", "node:coll-a", "member_of", None)
            .await
            .unwrap();
        assert!(!state
            .lock()
            .await
            .has_pending_member_removal("coll-a", "note-1"));
    }

    /// A removal whose member cannot be read locally (the store errored) is owed too: the
    /// event is the only trace of it, and the removal reconcile classifies it later.
    #[tokio::test]
    async fn a_removal_whose_local_read_failed_is_owed() {
        use crate::push::test_server;
        fn failing_fetch(_id: String) -> GateFut {
            Box::pin(async move { Err(anyhow::anyhow!("store busy")) })
        }
        let script: Arc<test_server::Script> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let consumer = test_consumer_with_state(&base, failing_fetch, Some(state.clone()));

        let r = consumer
            .handle_member_of_delete("node:note-1", "node:coll-a")
            .await;

        assert!(r.is_err());
        assert!(requests.lock().unwrap().is_empty(), "nothing could be sent");
        assert!(state
            .lock()
            .await
            .has_pending_member_removal("coll-a", "note-1"));
    }

    /// A removal that cannot be sent (the cloud is down) stays owed, durably, so the
    /// connect-time flush can send it and a pull cannot put the membership back first.
    /// Putting the note back into the collection withdraws it.
    #[tokio::test]
    async fn a_removal_that_cannot_be_sent_stays_owed_until_it_is_withdrawn() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (503, "down".to_string()));
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let state = Arc::new(Mutex::new(SyncStateManager::load(path.clone()).unwrap()));
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        let r = consumer
            .handle_rel_delete("node:note-1", "node:coll-a", "member_of", None)
            .await;
        assert!(r.is_err(), "the failed send is reported");
        assert!(state
            .lock()
            .await
            .has_pending_member_removal("coll-a", "note-1"));
        // It survives a restart.
        let reloaded = SyncStateManager::load(path).unwrap();
        assert!(reloaded.has_pending_member_removal("coll-a", "note-1"));

        // The note goes back into the collection before the delete was ever sent.
        let _ = consumer
            .handle_rel_upsert(rel("m1", "node:note-1", "node:coll-a", "member_of"), None)
            .await;
        assert!(!state
            .lock()
            .await
            .has_pending_member_removal("coll-a", "note-1"));
    }

    /// A synced child plus a state handle, for the parent-edge ledger tests.
    async fn state_with_synced_child(path: std::path::PathBuf) -> Arc<Mutex<SyncStateManager>> {
        let state = Arc::new(Mutex::new(SyncStateManager::load(path).unwrap()));
        state.lock().await.mark_synced("child-1", 3);
        state
    }

    /// A move whose new parent edge cannot be sent (the cloud is down) is owed, durably:
    /// the node row of a move can be acknowledged on its own, so the sweep's version
    /// comparison would never offer the note again.
    #[tokio::test]
    async fn a_parent_edge_that_cannot_be_sent_is_owed_durably() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (503, "down".to_string()));
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let state = state_with_synced_child(path.clone()).await;
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        let r = consumer
            .handle_rel_upsert(
                rel("e1", "node:parent-b", "node:child-1", "has_child"),
                None,
            )
            .await;
        assert!(r.is_err(), "the failed send is reported");
        assert!(state.lock().await.has_pending_move("child-1"));
        // It survives a restart.
        assert!(SyncStateManager::load(path)
            .unwrap()
            .has_pending_move("child-1"));
    }

    /// The old parent edge of a move that cannot be retired is owed too.
    #[tokio::test]
    async fn a_parent_edge_delete_that_cannot_be_sent_is_owed_durably() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (503, "down".to_string()));
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let state = state_with_synced_child(path.clone()).await;
        // The cloud edge this device holds, recorded in memory when it applied.
        let held = edge_id("parent-a", "child-1", "has_child");
        state
            .lock()
            .await
            .record_edge_endpoints(&held, "parent-a", "child-1");
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        let r = consumer
            .handle_rel_delete("node:parent-a", "node:child-1", "has_child", None)
            .await;
        assert!(r.is_err(), "the failed send is reported");
        assert!(state.lock().await.has_pending_move("child-1"));
        let reloaded = SyncStateManager::load(path).unwrap();
        assert!(reloaded.has_pending_move("child-1"));
        // A move to the top level is judged after a restart by whether the device knew
        // the cloud's edge; that record is written with the debt.
        assert!(reloaded.edge_endpoints(&held).is_some());
    }

    /// The live push records where the person put a note, so a later reorder of the same
    /// edge cannot pass for the move: a write under the same parent leaves the move's time
    /// alone, a write under another parent replaces it, and the removal of the edge the
    /// note sat under starts the record over.
    #[tokio::test]
    async fn the_live_push_records_the_move_but_not_a_reorder() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, _seen) = test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_with_synced_child(dir.path().join("state.json")).await;
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        consumer
            .handle_rel_upsert(
                rel("e1", "node:parent-b", "node:child-1", "has_child"),
                None,
            )
            .await
            .unwrap();
        let moved_at = state.lock().await.reparented_at("child-1", "parent-b");
        assert!(moved_at.is_some(), "the move is recorded");

        tokio::time::sleep(Duration::from_millis(20)).await;
        consumer
            .handle_rel_upsert(
                rel("e1", "node:parent-b", "node:child-1", "has_child"),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            state.lock().await.reparented_at("child-1", "parent-b"),
            moved_at,
            "a reorder under the same parent is no move"
        );

        consumer
            .handle_rel_delete("node:parent-b", "node:child-1", "has_child", None)
            .await
            .unwrap();
        assert_eq!(
            state.lock().await.reparented_at("child-1", "parent-b"),
            None,
            "taken out from under the parent"
        );
    }

    /// A parent edge is the cloud's own when it is in the durable edge table, unless the
    /// live push recorded that this device put the note there: the table also holds this
    /// device's own edges once they come back from the cloud.
    #[test]
    fn a_parent_edge_in_the_table_is_local_only_when_a_move_made_here_is_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("s.json")).unwrap();
        st.mark_synced("c", 1);
        let under = |p: &str| LocalParent::Under(p.to_string());

        assert!(
            local_parent_edge_is_local_only(&st, &under("p"), "c"),
            "not in the table"
        );

        st.record_edge_endpoints(&edge_id("p", "c", "has_child"), "p", "c");
        assert!(
            !local_parent_edge_is_local_only(&st, &under("p"), "c"),
            "the cloud's own"
        );

        st.note_local_parent_edge("c", "p", false, Utc::now());
        assert!(
            local_parent_edge_is_local_only(&st, &under("p"), "c"),
            "moved here, then came back"
        );

        // A move recorded under another parent says nothing about this edge.
        st.note_local_parent_edge("c", "q", false, Utc::now());
        assert!(!local_parent_edge_is_local_only(&st, &under("p"), "c"));

        assert!(local_parent_edge_is_local_only(
            &st,
            &LocalParent::Root,
            "c"
        ));
        assert!(local_parent_edge_is_local_only(
            &st,
            &LocalParent::Unknown,
            "c"
        ));
    }

    /// An echo of the cloud's own change (the pull applying it) is no move made here.
    #[tokio::test]
    async fn an_echoed_edge_is_not_recorded_as_a_move() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, _seen) = test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_with_synced_child(dir.path().join("state.json")).await;
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        let echo = EventEnvelope {
            event: DomainEvent::RelationshipUpdated {
                relationship: rel("e1", "node:parent-b", "node:child-1", "has_child"),
            },
            metadata: nodespace_core::EventMetadata {
                source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                playbook_context: None,
            },
        };
        consumer.handle_event(echo).await.unwrap();
        assert_eq!(
            state.lock().await.reparented_at("child-1", "parent-b"),
            None
        );
    }

    /// An edge the cloud took, or answered with a refusal, is not owed: nothing a retry
    /// could improve, and a note that merely gained a child must not turn up in every sweep.
    #[tokio::test]
    async fn a_parent_edge_the_cloud_answered_is_not_owed() {
        use crate::push::test_server;
        for (status, body) in [(201, ""), (403, r#"{"code":"42501","message":"denied"}"#)] {
            let script: Arc<test_server::Script> = Arc::new(move |_, _| (status, body.to_string()));
            let (base, _seen, _requests) = test_server::spawn_recording(script).await;
            let dir = tempfile::tempdir().unwrap();
            let state = state_with_synced_child(dir.path().join("state.json")).await;
            let consumer =
                test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

            let _ = consumer
                .handle_rel_upsert(
                    rel("e1", "node:parent-b", "node:child-1", "has_child"),
                    None,
                )
                .await;
            let _ = consumer
                .handle_rel_delete("node:parent-a", "node:child-1", "has_child", None)
                .await;
            assert!(
                !state.lock().await.has_pending_move("child-1"),
                "status {status}"
            );
        }
    }

    /// A membership the live push writes is recorded as a cloud edge, so a removal made
    /// while offline can be found later.
    #[tokio::test]
    async fn a_pushed_membership_is_recorded_as_a_cloud_edge() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, _seen) = test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let consumer = test_consumer_with_state(&base, typed_fetch("text"), Some(state.clone()));

        consumer
            .handle_rel_upsert(rel("m1", "node:note-1", "node:coll-a", "member_of"), None)
            .await
            .unwrap();

        let edge = crate::push::postgrest::member_of_edge_id("coll-a", "note-1");
        assert_eq!(
            state.lock().await.edge_endpoints(&edge),
            Some(("coll-a", "note-1"))
        );
    }

    /// A first-pushed root note filed into a named collection is recorded as a member of it;
    /// an unfiled root (no collection) and a contact (a person node, a plain row) are
    /// recorded as members of nothing, and nothing is recorded for the retired default id.
    #[tokio::test]
    async fn only_a_root_filed_into_a_named_collection_is_recorded_as_a_member() {
        use crate::push::test_server;
        for (case, recorded, rpc) in [
            ("named", true, true),
            ("unfiled", false, true),
            ("retired", false, true),
            ("person", false, false),
        ] {
            let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
            let (base, seen) = test_server::spawn(script).await;
            let dir = tempfile::tempdir().unwrap();
            let state = Arc::new(Mutex::new(
                SyncStateManager::load(dir.path().join("state.json")).unwrap(),
            ));
            let collection = match case {
                "named" => Some("c-own"),
                "retired" => Some(crate::push::LEGACY_DEFAULT_COLLECTION_ID),
                _ => None,
            };
            let node_type = if case == "person" { "person" } else { "text" };
            let consumer = test_consumer_with_state(
                &base,
                typed_fetch_in(node_type, collection),
                Some(state.clone()),
            );

            consumer.handle_event(env_upsert("n-1")).await.unwrap();

            let st = state.lock().await;
            let named = crate::push::postgrest::member_of_edge_id("c-own", "n-1");
            let retired = crate::push::postgrest::member_of_edge_id(
                crate::push::LEGACY_DEFAULT_COLLECTION_ID,
                "n-1",
            );
            assert_eq!(st.edge_endpoints(&named).is_some(), recorded, "{case}");
            assert!(st.edge_endpoints(&retired).is_none(), "{case}");
            let paths = seen.lock().unwrap().clone();
            assert_eq!(
                paths
                    .iter()
                    .any(|p| p.contains("rpc/insert_node_with_member_of")),
                rpc,
                "{case}: {paths:?}"
            );
        }
    }

    /// A person `member_of` edge carries its tier in `permission`. The push must
    /// send that tier (projected alone — `order` is local-only), because a row
    /// without it reads as the cloud default `modify`: a `readOnly` grant would
    /// land one tier too high. It must also be create-only (a plain INSERT, and nothing
    /// written over the row when the cloud already holds it), so a stale local copy of a
    /// membership never overwrites the tier the cloud holds — memberships are changed
    /// server-side (`set_member` and friends).
    #[tokio::test]
    async fn person_member_of_event_pushes_its_permission_create_only() {
        use crate::push::test_server;

        for tier in ["readOnly", "admin"] {
            // The cloud already holds the membership.
            let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
                "/rest/v1/relationships" => (409, PKEY_23505.to_string()),
                _ => (500, format!("unexpected request: {path}")),
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let fetch = move |_id: String| -> GateFut { Box::pin(async move { Ok(None) }) };
            let consumer = test_consumer(&base, fetch);

            let mut ev = rel("m1", "node:person-bob", "node:coll-team", "member_of");
            ev.properties = json!({ "permission": tier, "order": 1.5 });
            consumer.handle_rel_upsert(ev, None).await.unwrap();

            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1, "exactly one edge POST: {requests:?}");
            let body: Value = serde_json::from_str(&requests[0].body).expect("JSON body");
            assert_eq!(body["in_node"], "coll-team");
            assert_eq!(body["out_node"], "person-bob");
            assert_eq!(
                body["properties"],
                json!({ "sync": { "permission": tier } }),
                "the tier is carried at the Sync path only, and only the tier"
            );
            assert_eq!(
                requests[0].header("Prefer"),
                Some("return=minimal"),
                "a permission-bearing edge is create-only, never an overwrite"
            );
        }
    }

    /// The `23505` PostgREST returns for an edge already held under its id.
    const PKEY_23505: &str = r#"{"code":"23505","details":null,"hint":null,"message":"duplicate key value violates unique constraint \"relationships_pkey\""}"#;

    /// A local edge that carries its tier at the Sync path only is pushed with the tier at
    /// the Sync path only: the workspace refuses a top-level `permission`.
    #[tokio::test]
    async fn person_member_of_event_with_a_sync_path_tier_is_pushed_at_the_sync_path() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/relationships" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let fetch = move |_id: String| -> GateFut { Box::pin(async move { Ok(None) }) };
        let consumer = test_consumer(&base, fetch);

        let mut ev = rel("m1", "node:person-bob", "node:coll-team", "member_of");
        ev.properties = json!({ "sync": { "permission": "readOnly" }, "order": 1.5 });
        consumer.handle_rel_upsert(ev, None).await.unwrap();

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "exactly one edge POST: {requests:?}");
        let body: Value = serde_json::from_str(&requests[0].body).expect("JSON body");
        assert_eq!(
            body["properties"],
            json!({ "sync": { "permission": "readOnly" } })
        );
    }

    /// A tier the cloud does not know must not be pushed at all: sent verbatim it
    /// violates nothing the client can see, and dropped it lands as `modify`.
    #[tokio::test]
    async fn person_member_of_event_with_unknown_permission_is_not_pushed() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> =
            Arc::new(|_, path| (500, format!("unexpected request: {path}")));
        let (base, seen) = test_server::spawn(script).await;
        let fetch = move |_id: String| -> GateFut { Box::pin(async move { Ok(None) }) };
        let consumer = test_consumer(&base, fetch);

        for bad in [json!("owner"), json!(""), json!(true)] {
            let mut ev = rel("m1", "node:person-bob", "node:coll-team", "member_of");
            ev.properties = json!({ "permission": bad });
            assert!(
                consumer.handle_rel_upsert(ev, None).await.is_err(),
                "permission {bad} must be refused"
            );
        }
        assert!(
            seen.lock().unwrap().is_empty(),
            "nothing reaches the cloud for an unknown tier"
        );
    }

    /// A content membership has no tier: its push carries no `properties` (the
    /// local `order` never leaves the device) and is create-only, so a membership
    /// the cloud already holds is not rewritten (a rewrite fires the cloud's
    /// `touch_node_on_relationship_change` and moves the member node's
    /// `modified_at` and `sync_seq`, #764).
    #[tokio::test]
    async fn content_member_of_event_pushes_no_properties_create_only() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            // The cloud already holds the membership.
            "/rest/v1/relationships" => (409, PKEY_23505.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let fetch = move |_id: String| -> GateFut { Box::pin(async move { Ok(None) }) };
        let consumer = test_consumer(&base, fetch);

        let mut ev = rel("m1", "node:doc-1", "node:coll-team", "member_of");
        ev.properties = json!({ "order": 2.0 });
        consumer.handle_rel_upsert(ev, None).await.unwrap();

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_str(&requests[0].body).expect("JSON body");
        assert!(body.get("properties").is_none(), "no properties: {body}");
        assert_eq!(
            requests[0].header("Prefer"),
            Some("return=minimal"),
            "a content membership is create-only, never an upsert"
        );
    }

    /// When the FK-named endpoint can't be resolved locally (fetch → None), the
    /// consumer logs and gives up after the single failed insert — no retry, no
    /// surfaced error — leaving the reconciliation sweep as the backstop.
    #[tokio::test]
    async fn edge_fk_violation_with_unfetchable_endpoint_gives_up() {
        use crate::push::test_server;
        use std::sync::Mutex as StdMutex;

        let fk_body = r#"{"code":"23503","details":"Key (out_node)=(child-1) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/relationships" => (409, fk_body.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;

        let fetched: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let fetched_in_closure = fetched.clone();
        let fetch = move |id: String| -> GateFut {
            let fetched = fetched_in_closure.clone();
            Box::pin(async move {
                fetched.lock().expect("fetched lock").push(id);
                Ok(None)
            })
        };
        let consumer = test_consumer(&base, fetch);

        consumer
            .handle_rel_upsert(
                rel("r1", "node:parent-1", "node:child-1", "has_child"),
                None,
            )
            .await
            .unwrap();

        assert_eq!(*fetched.lock().unwrap(), vec!["child-1".to_string()]);
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/relationships".to_string()],
            "no endpoint push and no edge retry when the endpoint is unresolvable"
        );
    }

    /// A successful live push records `mark_synced`, so the connect-heal
    /// sweep's `find_unsynced_nodes` no longer treats the node as unsynced —
    /// which is what stops every reconnect from re-probing the whole graph.
    #[tokio::test]
    async fn record_pushed_marks_node_synced() {
        use crate::state::SyncStateManager;
        use std::collections::HashMap;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let opt = Some(state.clone());
        let local = HashMap::from([("n1".to_string(), 5u64)]);

        // Before any push, the live local node looks unsynced to the sweep.
        assert_eq!(state.lock().await.find_unsynced_nodes(&local), vec!["n1"]);

        // A successful push at the local version clears it.
        record_pushed(&opt, "n1", 5, 5, &Value::Null).await;
        assert!(state.lock().await.find_unsynced_nodes(&local).is_empty());

        // A later local edit (v6) makes it unsynced again until that push lands.
        let local_ahead = HashMap::from([("n1".to_string(), 6u64)]);
        assert_eq!(
            state.lock().await.find_unsynced_nodes(&local_ahead),
            vec!["n1"]
        );

        // Negative version and a None handle are both no-ops (no panic).
        record_pushed(&opt, "n1", -1, 1, &Value::Null).await;
        record_pushed(&None, "n1", 9, 9, &Value::Null).await;
    }

    /// An acknowledged push reaches the disk at once, not at some later state save:
    /// a daemon that dies right after the acknowledgement must still know the cloud
    /// holds the note (the removal journal reads this mark at the next start).
    #[tokio::test]
    async fn record_pushed_survives_a_restart_without_a_state_save() {
        use crate::state::SyncStateManager;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.json");
        let state = Arc::new(Mutex::new(SyncStateManager::load(path.clone()).unwrap()));
        record_pushed(&Some(state.clone()), "n1", 5, 5, &Value::Null).await;
        // No save(): the process "dies" here.
        drop(state);

        let reloaded = SyncStateManager::load(path).unwrap();
        let n = reloaded.get_node_state("n1").expect("the ack was lost");
        assert_eq!(n.last_synced_cloud_version, 5);
        assert_eq!(n.confirmed_local_version, 5);
    }

    /// The confirmed version is the LOCAL snapshot that was pushed, never the cloud's
    /// number: after a rebase the cloud counter can sit above (or below) the local one.
    /// The sweep mark is the lower of the two (so the next local edit reads unsynced),
    /// and the cloud's own number is kept beside the content.
    #[tokio::test]
    async fn record_pushed_confirms_the_local_version_not_the_cloud_one() {
        use crate::state::SyncStateManager;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        // Rebased onto a busy cloud row: cloud v8, local snapshot v3.
        let row = json!({ "id": "n1", "node_type": "text", "content": "t",
                          "properties": {}, "lifecycle_status": "active", "version": 3 });
        record_pushed(&Some(state.clone()), "n1", 8, 3, &row).await;
        let st = state.lock().await;
        let n = st.get_node_state("n1").unwrap();
        assert_eq!(n.last_synced_cloud_version, 3);
        assert_eq!(n.synced_cloud_version, 8);
        assert_eq!(n.confirmed_local_version, 3);
    }

    // ── Pending-delete outbox ────────────────────────────────────────────────

    /// A scripted stand-in plus a real sync-state handle on a temp path.
    async fn delete_harness(
        script: Arc<crate::push::test_server::Script>,
        dir: &std::path::Path,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        Arc<Mutex<SyncStateManager>>,
        std::path::PathBuf,
    ) {
        let path = dir.join("s.json");
        let (base, seen) = crate::push::test_server::spawn(script).await;
        let state = Arc::new(Mutex::new(SyncStateManager::load(path.clone()).unwrap()));
        (base, seen, state, path)
    }

    fn no_fetch(_id: String) -> GateFut {
        Box::pin(async move { Ok(None) })
    }

    type QueueConsumer = SupabasePushConsumer<fn(String) -> GateFut, GateFut>;

    fn consumer_with_queue(
        base: &str,
        state: Arc<Mutex<SyncStateManager>>,
        cancel: CancellationToken,
    ) -> (broadcast::Sender<EventEnvelope>, QueueConsumer) {
        let (event_tx, event_rx) = broadcast::channel::<EventEnvelope>(16);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(base, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                    crate::typed_wire::REQUIRED_LEVEL,
                )),
            Arc::new(EchoGuard::new()),
        );
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: event_rx,
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            writer,
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: no_fetch as fn(String) -> GateFut,
            cancel,
            sync_state: Some(state),
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::default(),
        });
        (event_tx, consumer)
    }

    /// A consumer cancelled while deletes are still queued for it parks them: the
    /// reconciliation sweep cannot see a node that is gone locally.
    #[tokio::test]
    async fn deletes_queued_when_the_consumer_is_cancelled_are_parked() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        tx.send(env_delete("gone-1")).unwrap();
        tx.send(env_delete("gone-2")).unwrap();
        cancel.cancel();
        consumer.run().await;

        let mut owed = state.lock().await.pending_deletes().to_vec();
        owed.sort();
        assert_eq!(owed, vec!["gone-1".to_string(), "gone-2".to_string()]);
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// Cancelled between two events of one burst: the delete not yet handled is parked.
    #[tokio::test]
    async fn deletes_left_in_a_burst_when_the_consumer_is_cancelled_are_parked() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = CancellationToken::new();
        let trip = cancel.clone();
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_, _| {
            trip.cancel();
            (200, r#"[{"id":"gone-1","version":1}]"#.to_string())
        });
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        tx.send(env_delete("gone-1")).unwrap();
        tx.send(env_delete("gone-2")).unwrap();
        tx.send(env_delete("gone-3")).unwrap();
        consumer.run().await;

        let owed = state.lock().await.pending_deletes().to_vec();
        assert!(
            owed.contains(&"gone-3".to_string()) && owed.contains(&"gone-2".to_string()),
            "the unhandled deletes are owed: {owed:?}"
        );
        assert!(
            !owed.contains(&"gone-1".to_string()),
            "the delete that went through is not owed: {owed:?}"
        );
    }

    /// A lag in the queue (the buffer overran) skips the events that were missed and goes
    /// on: the deletes queued after it are still parked.
    #[tokio::test]
    async fn a_lagged_queue_still_parks_the_deletes_after_the_gap() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        // The channel holds 16: the first four are overrun before the consumer reads.
        for i in 0..20 {
            tx.send(env_delete(&format!("gone-{i}"))).unwrap();
        }
        cancel.cancel();
        consumer.run().await;

        let owed = state.lock().await.pending_deletes().to_vec();
        assert!(
            owed.contains(&"gone-19".to_string()) && owed.contains(&"gone-4".to_string()),
            "the deletes after the gap are owed: {owed:?}"
        );
    }

    /// A push that is stuck while more events are emitted than the broadcast holds must
    /// not skip the deletes among them: every one is sent or owed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stuck_push_does_not_let_the_broadcast_overrun_and_skip_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gate = release.clone();
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |nth, _| {
            // The first request (the handler's) is held until the test lets it go.
            if nth == 1 {
                for _ in 0..400 {
                    if gate.load(std::sync::atomic::Ordering::SeqCst) {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
            (200, "[]".to_string())
        });
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        let task = tokio::spawn(consumer.run());
        tx.send(env_delete("first")).unwrap();
        // Let the consumer reach its (held) request, then emit far more than the 16 slots.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        for i in 0..60 {
            tx.send(env_delete(&format!("late-{i}"))).unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        release.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        cancel.cancel();
        task.await.unwrap();

        let owed = state.lock().await.pending_deletes().to_vec();
        let sent = seen.lock().unwrap().join("\n");
        for i in 0..60 {
            let id = format!("late-{i}");
            assert!(
                owed.contains(&id) || sent.contains(&id),
                "{id} was neither sent nor owed (owed {owed:?}, sent {sent})"
            );
        }
    }

    /// A delete of a built-in item or of the member's local seeded person is not parked
    /// on shutdown, as the live path would not send it; an ordinary delete beside them is.
    #[tokio::test]
    async fn built_in_and_seed_person_deletes_are_not_parked_on_cancel() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let built_in = put(&ns, "tool-native", "a seeded item", None, device_only()).await;
        let gate = BuiltInGate::new(ns.clone());
        // Classified while it exists, then deleted locally.
        assert!(gate.withholds_node(&built_in).await);
        let version = ns.get_node(&built_in).await.unwrap().unwrap().version;
        ns.delete_node(&built_in, version).await.unwrap();

        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        state
            .lock()
            .await
            .set_bind_record("Workspace", Some("seed-person"));
        let cancel = CancellationToken::new();
        let (tx, mut consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        consumer.built_in_gate = gate;
        tx.send(env_delete(&built_in)).unwrap();
        tx.send(env_delete("seed-person")).unwrap();
        tx.send(env_delete("ordinary")).unwrap();
        cancel.cancel();
        consumer.run().await;

        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["ordinary".to_string()]
        );
    }

    /// A gate built after a restart has never classified the roots it reads from the store;
    /// a seeded root (or its body) deleted locally must still never be parked or sent, since
    /// a delete the cloud accepts would remove it for the whole workspace. A plain node's
    /// delete beside them still goes.
    #[tokio::test]
    async fn a_fresh_gate_parks_no_delete_of_a_seeded_root_or_its_body_but_a_plain_nodes() {
        use crate::built_in_policy::test_support::{put, seed};
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let root = put(&ns, "text", "a seeded skill", None, seed()).await;
        let body = put(&ns, "text", "its procedure", Some(&root), json!({})).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        // Built from the store, with no event for any of them yet.
        let gate = BuiltInGate::primed(ns.clone()).await;
        for id in [&body, &root, &own] {
            let version = ns.get_node(id).await.unwrap().unwrap().version;
            ns.delete_node(id, version).await.unwrap();
        }

        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, mut consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        consumer.built_in_gate = gate;
        tx.send(env_delete(&root)).unwrap();
        tx.send(env_delete(&body)).unwrap();
        tx.send(env_delete(&own)).unwrap();
        cancel.cancel();
        consumer.run().await;

        assert_eq!(state.lock().await.pending_deletes().to_vec(), vec![own]);
    }

    /// The live push of a delete: nothing reaches the cloud for a seeded root or its body a
    /// fresh gate never classified, and the person's own node still goes.
    #[tokio::test]
    async fn the_live_consumer_sends_no_delete_of_a_seeded_root_a_fresh_gate_never_saw() {
        use crate::built_in_policy::test_support::{put, seed};
        use crate::chat_policy::test_support::local_store;
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "a seeded skill", None, seed()).await;
        let body = put(&ns, "text", "its procedure", Some(&root), json!({})).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let gate = BuiltInGate::primed(ns.clone()).await;
        for id in [&body, &root] {
            let version = ns.get_node(id).await.unwrap().unwrap().version;
            ns.delete_node(id, version).await.unwrap();
        }
        let (base, connections) = counting_cloud().await;
        let (tx, cancel, handle) =
            gated_consumer(&base, crate::chat_policy::ChatGate::by_type_only(), gate);
        tx.send(env_delete(&root)).unwrap();
        tx.send(env_delete(&body)).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no delete of a seeded root or its body leaves the device"
        );
        tx.send(env_upsert(&own)).unwrap();
        assert!(
            settle(&connections).await > 0,
            "the person's own node still syncs"
        );
        cancel.cancel();
        let _ = handle.await;
    }

    /// A node created again under the id of a queued delete is a new note: that delete
    /// is not parked on shutdown.
    #[tokio::test]
    async fn a_delete_followed_by_a_create_of_the_id_is_not_parked_on_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        tx.send(env_delete("again")).unwrap();
        tx.send(env_of(DomainEvent::NodeCreated {
            node_id: "again".into(),
            node_type: "text".into(),
        }))
        .unwrap();
        cancel.cancel();
        consumer.run().await;
        assert!(state.lock().await.pending_deletes().is_empty());
    }

    /// The delete of an admitted chat while the workspace has not reported the type family
    /// is owed, not dropped: it is queued, stays in the outbox through a drain at level 0
    /// (nothing sent), and goes once the workspace is typed.
    #[tokio::test]
    async fn the_delete_of_an_admitted_chat_waits_for_the_typed_workspace_and_is_not_dropped() {
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, r#"[{"id":"chat-del","version":4}]"#.to_string()));
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        setting.record_created_here("chat-del");
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(setting);
        gate.note_chat("chat-del");
        consumer.writer = consumer.writer.clone().with_chat_gate(gate);
        consumer.writer.typed_wire().set_level(0);
        assert!(!consumer.writer.typed_wire().is_upgraded());

        consumer
            .handle_node_delete("chat-del".to_string(), "text", None)
            .await
            .unwrap();
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["chat-del".to_string()],
            "the delete is owed"
        );
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            0
        );
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["chat-del".to_string()],
            "a drain at level 0 keeps it"
        );
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");

        consumer
            .writer
            .typed_wire()
            .set_level(crate::typed_wire::REQUIRED_LEVEL);
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            1
        );
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(!seen.lock().unwrap().is_empty(), "the delete went out");
    }

    /// A local delete the cloud never received must be parked durably and re-sent.
    ///
    /// The reconciliation sweep enumerates the LOCAL node snapshot, and a deleted
    /// node is not in it — so a delete dropped on a transient fault has no other
    /// backstop. Left dropped, the cloud row stays live for every peer and the next
    /// foreign edit to it re-creates the node on the very device that deleted it.
    #[tokio::test]
    async fn failed_delete_is_queued_durably_and_retried() {
        // The tombstone PATCH is `?id=eq.n-del`, so `nth` counts this node's own
        // attempts: the first 503s (offline / upstream fault), the retry lands.
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(
                |nth, path| match (path.starts_with("/rest/v1/nodes?id=eq.n-del"), nth) {
                    (true, 1) => (503, "upstream unavailable".to_string()),
                    (true, _) => (200, r#"[{"id":"n-del","version":4}]"#.to_string()),
                    _ => (500, format!("unexpected request: {path}")),
                },
            );
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, state_path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        // The user deletes a node while the network is down.
        consumer
            .handle_node_delete("n-del".to_string(), "text", None)
            .await
            .unwrap();
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["n-del".to_string()],
            "a delete the cloud never received stays owed"
        );

        // Durable across a restart — the offline-delete case usually ends with the
        // daemon stopping before it ever reconnects.
        assert_eq!(
            SyncStateManager::load(state_path)
                .unwrap()
                .pending_deletes()
                .to_vec(),
            vec!["n-del".to_string()],
            "the outbox survives the process that failed to send the delete"
        );

        // Network back: the drain re-issues the delete and empties the outbox.
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            1
        );
        assert!(state.lock().await.pending_deletes().is_empty());
        assert_eq!(
            seen.lock().unwrap().len(),
            2,
            "the delete is re-issued exactly once, not replayed forever"
        );
    }

    /// An AI chat's delete is never sent and never queued, and a chat id already in the
    /// outbox (queued by an older build) leaves it unsent without stalling the drain
    /// behind it.
    #[tokio::test]
    async fn a_chats_delete_is_never_sent_or_queued() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.n-del") {
                (200, r#"[{"id":"n-del","version":4}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.writer.chat_gate().note_chat("chat-1");

        // The direct handler: refused by the writer, not queued for a retry.
        consumer
            .handle_node_delete("chat-1".to_string(), "text", None)
            .await
            .unwrap();
        assert!(state.lock().await.pending_deletes().is_empty());

        // An outbox entry for the chat, ahead of an ordinary delete.
        {
            let mut st = state.lock().await;
            st.mark_pending_delete("chat-1");
            st.mark_pending_delete("n-del");
        }
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            2,
            "the chat entry leaves the outbox and the drain goes on to the next entry"
        );
        assert!(state.lock().await.pending_deletes().is_empty());
        let sent = seen.lock().unwrap().clone();
        assert!(
            sent.iter().all(|p| !p.contains("chat-1")),
            "no request names the chat: {sent:?}"
        );
        assert_eq!(sent.len(), 1, "only the ordinary delete was sent");
    }

    /// A delete the local store could not classify is neither sent nor queued: the node
    /// is gone locally, so a retry would read it as clear and could send a chat's
    /// delete. An outbox entry that is blind at drain time stays (nothing is sent), and
    /// one the store can answer for is sent; a known chat's entry leaves unsent.
    #[tokio::test]
    async fn an_unclassifiable_delete_is_not_sent_or_queued() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.") {
                (200, r#"[{"id":"x","version":4}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        let blind = crate::chat_policy::ChatGate::with_unreadable_store(
            crate::chat_policy::ChatSyncSetting::unknown(),
        );
        consumer.writer = consumer.writer.clone().with_chat_gate(blind.clone());

        consumer
            .handle_node_delete("n-blind".to_string(), "text", None)
            .await
            .unwrap();
        assert!(
            state.lock().await.pending_deletes().is_empty(),
            "not queued: a retry could not classify a node that is gone"
        );
        // A later drain on a store that answers must not send it.
        let sighted = consumer
            .writer
            .clone()
            .with_chat_gate(crate::chat_policy::ChatGate::by_type_only());
        assert_eq!(retry_pending_deletes(&sighted, "jwt", &state).await, 0);
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");

        // An entry already in the outbox: kept while the store is blind, behind a
        // known chat's entry that leaves unsent.
        blind.note_chat("chat-1");
        {
            let mut st = state.lock().await;
            st.mark_pending_delete("n-q");
            st.mark_pending_delete("chat-1");
        }
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            1
        );
        assert_eq!(state.lock().await.pending_deletes().to_vec(), ["n-q"]);
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(retry_pending_deletes(&sighted, "jwt", &state).await, 1);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    /// A delete that lands — or that comes back zero-row (already absent, or
    /// RLS-rejected and therefore never ours to remove) — is terminal. Neither may
    /// leave an entry behind: an outbox that never drains would re-PATCH the same
    /// rows on every drain for the life of the session.
    #[tokio::test]
    async fn settled_deletes_leave_nothing_queued() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_nth, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.n-ok") {
                // Applied — a tombstoned row comes back.
                (200, r#"[{"id":"n-ok","version":2}]"#.to_string())
            } else if path.starts_with("/rest/v1/nodes?id=eq.n-gone") {
                // Zero rows: already absent, or RLS-rejected.
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        consumer
            .handle_node_delete("n-ok".to_string(), "text", None)
            .await
            .unwrap();
        assert!(state.lock().await.pending_deletes().is_empty());

        consumer
            .handle_node_delete("n-gone".to_string(), "text", None)
            .await
            .unwrap();
        assert!(
            state.lock().await.pending_deletes().is_empty(),
            "an absent / RLS-rejected row is settled, not owed"
        );
    }

    /// The drain stops at the first transport fault instead of marching the rest of
    /// the queue into the same dead round-trip, and everything it did not reach
    /// stays queued for the next drain.
    #[tokio::test]
    async fn drain_stops_at_the_first_fault_and_keeps_the_rest_queued() {
        // `a` settles; everything after it hits the fault the drain must stop on.
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_nth, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.a") {
                (200, r#"[{"id":"a","version":2}]"#.to_string())
            } else {
                (503, "still down".to_string())
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(&base, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                    crate::typed_wire::REQUIRED_LEVEL,
                )),
            Arc::new(EchoGuard::new()),
        );
        {
            let mut st = state.lock().await;
            for id in ["a", "b", "c"] {
                st.mark_pending_delete(id);
            }
            // Re-parking an already-queued id must not duplicate it.
            st.mark_pending_delete("a");
        }

        assert_eq!(retry_pending_deletes(&writer, "jwt", &state).await, 1);
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["b".to_string(), "c".to_string()],
            "only the id that settled is dropped; the fault leaves the rest owed"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            2,
            "the drain gives up after the first fault rather than one timeout per entry"
        );
    }

    /// The push loop drains before every burst, so an outbox the cloud keeps
    /// refusing must not cost a dead round-trip (and its full timeout) per burst.
    /// The first drain goes out; a second one in the same window does not.
    #[tokio::test]
    async fn burst_drain_is_spaced_so_a_failing_outbox_costs_one_round_trip() {
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_nth, _path| (503, "still down".to_string()));
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );

        // An empty outbox never opens the window, so a delete queued afterwards is
        // still re-sent on the very next burst.
        consumer.drain_pending_deletes().await;
        assert!(
            seen.lock().unwrap().is_empty(),
            "nothing owed, nothing sent"
        );

        state.lock().await.mark_pending_delete("n-del");
        consumer.drain_pending_deletes().await;
        assert_eq!(seen.lock().unwrap().len(), 1, "the first drain goes out");

        consumer.drain_pending_deletes().await;
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "a second drain inside the window is skipped, not re-issued per burst"
        );
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["n-del".to_string()],
            "and the delete is still owed"
        );
    }

    fn ts(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).expect("valid ts")
    }

    /// The absent-cloud-row branch must tell a never-synced (create-race)
    /// node apart from one that landed a confirmed push and was later
    /// hard-deleted in the cloud — only the latter should skip the re-insert.
    #[test]
    fn node_has_prior_sync_distinguishes_create_race_from_hard_delete() {
        // No sync-state entry at all: never synced (create-race).
        assert!(!node_has_prior_sync(None));

        // A fresh entry (e.g. one created by `note_incoming` before the row
        // landed) still reads as never-synced — `last_synced_cloud_version`
        // stays at its `0` default until a push is actually confirmed.
        let fresh = NodeSyncState::new("n1");
        assert!(!node_has_prior_sync(Some(&fresh)));

        // A node with a confirmed synced version has synced before — an absent
        // cloud row now means hard-delete, not create-race.
        let mut synced = NodeSyncState::new("n1");
        synced.last_synced_cloud_version = 3;
        assert!(node_has_prior_sync(Some(&synced)));
    }

    /// `previously_synced` reads the same signal through the real
    /// `SyncStateManager`/`mark_synced` path (not just the constructed struct
    /// above), and a `None` state handle (tests / no-state session) degrades to
    /// "not previously synced" — the pre-existing re-insert behavior.
    #[tokio::test]
    async fn previously_synced_reads_through_sync_state_manager() {
        use crate::state::SyncStateManager;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));

        // Never synced: no entry yet.
        assert!(!node_has_prior_sync(
            state.lock().await.get_node_state("n1")
        ));

        // After a confirmed push, the node reads as previously synced.
        state.lock().await.mark_synced("n1", 5);
        assert!(node_has_prior_sync(state.lock().await.get_node_state("n1")));

        // A create-race node (never pushed) is unaffected by another node's state.
        assert!(!node_has_prior_sync(
            state.lock().await.get_node_state("n2")
        ));
    }

    /// The conflict-resolution decision the `NotApplied` UPDATE path runs:
    /// `conflict_info` + `ConflictResolver::detect_and_resolve` must classify the
    /// real push cases under true LWW. (The probe + re-push I/O is exercised live.)
    #[test]
    fn conflict_wiring_classifies_update_cases() {
        // Cloud advanced past base AND the local edit is newer → rebase + re-push
        // at the current cloud version (local wins, LWW).
        let local = conflict_info("n1", 2, ts(2000), false, None); // we tried to write v2
        let cloud = conflict_info("n1", 3, ts(1000), false, None); // cloud is already at v3
        match ConflictResolver::detect_and_resolve(&local, &cloud, 1) {
            ResolutionOutcome::PushMerged { target_version } => assert_eq!(target_version, 3),
            other => panic!("expected PushMerged{{3}}, got {other:?}"),
        }

        // Same divergence but the cloud edit is newer → cloud wins; the local edit
        // is journaled as the loser rather than clobbering the remote.
        let local_old = conflict_info("n1", 2, ts(1000), false, None);
        let cloud_new = conflict_info("n1", 3, ts(2000), false, None);
        assert!(matches!(
            ConflictResolver::detect_and_resolve(&local_old, &cloud_new, 1),
            ResolutionOutcome::CloudWins { .. }
        ));

        // Cloud unchanged at base → the UPDATE failed for a non-OCC reason (RLS);
        // nothing to rebase.
        let cloud_same = conflict_info("n1", 1, ts(1000), false, None);
        assert_eq!(
            ConflictResolver::detect_and_resolve(&local, &cloud_same, 1),
            ResolutionOutcome::NoConflict
        );

        // ADR-042 /: a soft-delete tombstone on cloud (is_deleted = true)
        // beats a concurrent local edit — DeleteConflict → cloud-delete wins, so
        // the local edit is NOT re-pushed (no resurrect), only preserved.
        let local_edit = conflict_info("n1", 2, ts(2000), false, None);
        let cloud_tombstone = conflict_info("n1", 2, ts(1000), true, None);
        assert!(matches!(
            ConflictResolver::detect_and_resolve(&local_edit, &cloud_tombstone, 1),
            ResolutionOutcome::CloudWins { .. }
        ));
    }

    /// A [`CloudTimeCache`] hit overrides the probed `modified_at` for the
    /// LWW comparison; a miss falls back to it unchanged.
    #[test]
    fn authoritative_cloud_time_prefers_cache_over_probed_value() {
        let cache = CloudTimeCache::new();
        let probed = ts(1000);

        // No Realtime event observed yet for this node → fall back to probed.
        assert_eq!(authoritative_cloud_time(&cache, "n1", 7, probed), probed);

        // A commit timestamp has been observed → it wins, even though it differs
        // from (and in this case predates) the probed replicated value.
        let commit_ts = ts(2000);
        cache.record("n1", Some(7), commit_ts);
        assert_eq!(authoritative_cloud_time(&cache, "n1", 7, probed), commit_ts);

        // An entry for another version is the commit time of a different write.
        assert_eq!(authoritative_cloud_time(&cache, "n1", 8, probed), probed);

        // A different node id is unaffected by n1's cache entry.
        assert_eq!(authoritative_cloud_time(&cache, "n2", 7, probed), probed);
    }

    /// Acceptance criterion: two writers with skewed wall clocks edit the
    /// same node. Device A's clock runs fast (its `modified_at` claims it wrote
    /// *after* B), but B's edit actually reached the server later, so the
    /// Postgres commit timestamp observed via Realtime for B's write is the newer
    /// one. Under the server-timestamp rule the genuinely later edit (B, the
    /// local side here) wins the tie-break, reversing what the raw
    /// `modified_at` comparison would have decided.
    #[test]
    fn skewed_writers_later_actual_edit_wins_under_server_timestamp_rule() {
        // A's replicated modified_at (fast clock): claims writer A edited at t=5000.
        let cloud_probed_modified_at = ts(5000);
        // B's local write: wall clock (slow) stamps this edit at only t=3000, even
        // though — per the server's own commit timestamp below — it landed AFTER
        // A's write.
        let local = conflict_info("n1", 3, ts(3000), false, None);
        // Raw modified_at comparison alone would pick cloud (5000 > 3000) — the bug.
        let cloud_naive = conflict_info("n1", 4, cloud_probed_modified_at, false, None);
        assert!(matches!(
            ConflictResolver::detect_and_resolve(&local, &cloud_naive, 2),
            ResolutionOutcome::CloudWins { .. }
        ));

        // The server's commit timestamp for A's write (t=2000) is authoritative
        // and, unlike the clients' clocks, is not skewed — it shows A's write
        // actually landed BEFORE B's (t=3000), so B's edit should win.
        let cache = CloudTimeCache::new();
        cache.record("n1", Some(4), ts(2000));
        let cloud_time = authoritative_cloud_time(&cache, "n1", 4, cloud_probed_modified_at);
        let cloud_corrected = conflict_info("n1", 4, cloud_time, false, None);
        assert_eq!(
            ConflictResolver::detect_and_resolve(&local, &cloud_corrected, 2),
            ResolutionOutcome::PushMerged { target_version: 4 }
        );
    }

    #[test]
    fn conflict_info_floors_negative_version() {
        // A corrupt negative version must not wrap to ~u64::MAX in the comparison.
        assert_eq!(conflict_info("n1", -5, ts(0), false, None).version, 0);
        assert_eq!(conflict_info("n1", 7, ts(0), false, None).version, 7);
    }

    #[test]
    fn has_child_maps_parent_in_child_out() {
        // UUID endpoints pass through unchanged (no symbolic translation).
        let p = "11111111-1111-4111-8111-111111111111";
        let c = "22222222-2222-4222-8222-222222222222";
        let edge = pushable_edge_row(&rel(
            "relationship:r1",
            &format!("node:{p}"),
            &format!("node:{c}"),
            "has_child",
        ))
        .expect("has_child is pushable");
        assert_eq!(edge["in_node"], p);
        assert_eq!(edge["out_node"], c);
        assert_eq!(edge["relationship_type"], "has_child");
        // The edge carries a deterministic id so re-pushes are idempotent.
        assert_eq!(edge["id"], edge_id(p, c, "has_child"));
        assert!(edge["properties"].as_object().unwrap().is_empty());
    }

    #[test]
    fn has_child_with_symbolic_parent_passes_through_as_text() {
        // A child typed on a date page: parent id `2026-06-08` (symbolic) now sits
        // in the TEXT `in_node` column verbatim — no mapping, no `__sym_*` markers
        // (ADR-037). The edge id is still a deterministic UUIDv5 of the
        // endpoints, so both daemons agree.
        let child = "22222222-2222-4222-8222-222222222222";
        let edge = pushable_edge_row(&rel(
            "relationship:r1",
            "node:2026-06-08",
            &format!("node:{child}"),
            "has_child",
        ))
        .expect("has_child is pushable");
        assert_eq!(edge["in_node"], "2026-06-08");
        assert_eq!(edge["out_node"], child);
        assert!(edge["properties"].as_object().unwrap().is_empty());
        assert_eq!(edge["id"], edge_id("2026-06-08", child, "has_child"));
    }

    #[test]
    fn edge_id_is_deterministic_and_distinct() {
        // Same (in, out, type) → same id (idempotent re-push); any change → a
        // different id.
        assert_eq!(
            edge_id("a", "b", "has_child"),
            edge_id("a", "b", "has_child")
        );
        assert_ne!(
            edge_id("a", "b", "has_child"),
            edge_id("b", "a", "has_child")
        );
        assert_ne!(
            edge_id("a", "b", "has_child"),
            edge_id("a", "c", "has_child")
        );
        // A valid UUID string.
        assert!(uuid::Uuid::parse_str(&edge_id("a", "b", "has_child")).is_ok());
    }

    #[test]
    fn pushable_edge_row_builds_has_child_and_mentions_only() {
        // `pushable_edge_row` builds the generic edge rows: has_child and mentions.
        // member_of is NOT built here — it is routed through `ensure_member_of` in
        // `handle_rel_upsert` (see `member_of_event_pushes_the_edge`) so its
        // deterministic id converges with the atomic insert. A custom type violates
        // the tenant schema CHECK.
        assert!(pushable_edge_row(&rel("r", "node:a", "node:b", "member_of")).is_none());
        assert!(pushable_edge_row(&rel("r", "node:a", "node:b", "custom_type")).is_none());
        assert!(pushable_edge_row(&rel("r", "node:a", "node:b", "mentions")).is_some());
    }

    #[test]
    fn a_mention_row_is_source_in_target_out_with_the_deterministic_id() {
        let src = "11111111-1111-4111-8111-111111111111";
        let tgt = "22222222-2222-4222-8222-222222222222";
        let mut event = rel(
            "r1",
            &format!("node:{src}"),
            &format!("node:{tgt}"),
            "mentions",
        );
        // Whatever the local edge carries, a mention travels with empty properties.
        event.properties = json!({ "order": 3.0, "note": "x" });
        let edge = pushable_edge_row(&event).expect("mentions is pushable");
        assert_eq!(edge["in_node"], src);
        assert_eq!(edge["out_node"], tgt);
        assert_eq!(edge["relationship_type"], "mentions");
        assert_eq!(edge["id"], edge_id(src, tgt, "mentions"));
        assert!(edge["properties"].as_object().unwrap().is_empty());
        // The reverse edge is a different edge.
        assert_ne!(edge_id(src, tgt, "mentions"), edge_id(tgt, src, "mentions"));
    }

    /// The L1/L2 gate semantics the consumer relies on — kept here so a
    /// regression in the shared [`EchoGuard`] surfaces against the push path's
    /// expectations (mirrors `event_consumer`'s gate tests).
    #[test]
    fn echo_gates_behave() {
        assert!(EchoGuard::is_own_event(Some(
            crate::echo::SYNC_SERVICE_CLIENT_ID
        )));
        assert!(!EchoGuard::is_own_event(Some("desktop-ui")));
        assert!(!EchoGuard::is_own_event(None));

        let guard = EchoGuard::new();
        guard.record_local_write("n1", 4);
        assert!(guard.is_local_echo("n1", 4));
        assert!(!guard.is_local_echo("n1", 5));
    }

    /// The debounce that breaks the lost-conflict churn loop: a just-lost node is
    /// suppressed, an unrelated node is not, a converged push clears it, and an
    /// elapsed window never permanently blocks a legitimate later edit.
    #[tokio::test]
    async fn lost_lww_debounce_suppresses_then_releases() {
        let d = LostLwwDebounce::new(Duration::from_secs(60));
        d.note_loss("loser").await;
        assert!(
            d.suppress_repush("loser").await,
            "a node that just lost LWW is not re-pushed in the same pass"
        );
        assert!(
            !d.suppress_repush("other").await,
            "an unrelated node pushes normally — the guard is node-scoped"
        );
        d.clear("loser").await;
        assert!(
            !d.suppress_repush("loser").await,
            "a converged (successful) push clears the debounce immediately"
        );

        // A zero window models an entry whose debounce has elapsed: the node is
        // released, so a genuine later edit is never permanently held.
        let expired = LostLwwDebounce::new(Duration::ZERO);
        expired.note_loss("loser").await;
        assert!(
            !expired.suppress_repush("loser").await,
            "an elapsed window releases the node — no permanent block"
        );
    }

    /// End-to-end on the push path: a node whose OCC-missed UPDATE loses LWW
    /// (cloud row strictly newer) is journaled and replaced, and its immediate
    /// re-push is then suppressed — so the resolution can't re-conflict and feed the
    /// churn loop. An unrelated node still pushes in the same pass.
    #[tokio::test]
    async fn lost_lww_suppresses_immediate_repush() {
        use crate::push::test_server;

        // Cloud holds a strictly-newer edit, so the OCC-missed UPDATE resolves to a
        // lost LWW → journaled and replaced.
        let probe =
            r#"[{"version":5,"modified_at":"2026-07-17T13:20:12+00:00","is_deleted":false}]"#;
        let script: Arc<test_server::Script> = Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") {
                if path.contains("select=") {
                    (200, probe.to_string()) // probe GET → newer cloud row
                } else {
                    (200, "[]".to_string()) // OCC UPDATE → 0 rows (NotApplied)
                }
            } else if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") {
                (201, String::new()) // an unrelated fresh node's atomic insert
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = test_server::spawn(script).await;

        // Local edit is older than the cloud row, so it loses the LWW tie-break.
        let older = DateTime::parse_from_rfc3339("2026-07-17T13:20:06+00:00")
            .unwrap()
            .with_timezone(&Utc);
        let fetch = move |id: String| -> GateFut {
            Box::pin(async move {
                if id == "loser" {
                    Ok(Some(PushNode {
                        row: json!({ "id": id, "node_type": "text", "content": "local", "version": 5 }),
                        expected_cloud_version: Some(1), // OCC base below both sides → real conflict
                        collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                        version: 5,
                        local_modified_at: older,
                        local_parent_id: LocalParent::Root,
                        local_parent_order: None,
                        local_parent_edge_modified_at: None,
                    }))
                } else {
                    Ok(Some(PushNode {
                        row: json!({ "id": id, "node_type": "text", "content": "fresh", "version": 1 }),
                        expected_cloud_version: None, // first push → atomic insert
                        collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                        version: 1,
                        local_modified_at: Utc::now(),
                        local_parent_id: LocalParent::Root,
                        local_parent_order: None,
                        local_parent_edge_modified_at: None,
                    }))
                }
            })
        };
        let consumer = test_consumer(&base, fetch);

        // First push loses LWW: UPDATE (0 rows) then the probe — two round-trips.
        consumer
            .handle_node_upsert("loser".into(), None)
            .await
            .unwrap();
        let after_loss = seen.lock().unwrap().len();
        assert!(
            after_loss >= 1,
            "the losing push reached the cloud (OCC update + probe)"
        );

        // Immediate re-push of the SAME node is suppressed — no new request leaves.
        consumer
            .handle_node_upsert("loser".into(), None)
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().len(),
            after_loss,
            "a just-recovered node is not re-pushed in the same pass — the conflict loop can't feed itself"
        );

        // An independent node still pushes normally (node-scoped suppression).
        consumer
            .handle_node_upsert("fresh".into(), None)
            .await
            .unwrap();
        assert!(
            seen.lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/rpc/insert_node_with_member_of")),
            "an unrelated node pushes normally in the same pass"
        );
    }

    /// #462 regression: a resolved structural win (the local parent differs from
    /// the cloud's, so `repush_parent_move` is warranted) must NOT touch the
    /// cloud's `has_child` edge when the local parent lookup itself FAILED.
    /// `LocalParent::Unknown` models exactly that — the orchestrator's
    /// `NodeService::get_parent` returned `Err`, not `Ok(None)` — and the old
    /// `.ok().flatten()` call site folded both into the same `None`, so a
    /// transient local read failure read as "this node moved to root" and
    /// deleted the node's real cloud parent edge, orphaning it for every peer.
    /// The fix must leave the edge alone and merely log.
    #[tokio::test]
    async fn structural_win_with_unreadable_local_parent_leaves_cloud_edge_alone() {
        use crate::push::test_server;

        // Cloud holds the node under "old-parent" at v5, written before the local
        // (winning) edit — an OCC-missed UPDATE (base=1) resolves to a local LWW
        // win. The comparison degrades `Unknown` to `None`, same ambiguity a
        // genuine root would produce, so this still classifies as a structural
        // win — the repair site is what must tell the two apart.
        let probe = r#"[{"version":5,"modified_at":"2026-07-17T13:20:00+00:00","is_deleted":false,"relationships":[{"in_node":"old-parent"}]}]"#;
        let script: Arc<test_server::Script> = Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") {
                if path.contains("select=") {
                    (200, probe.to_string()) // probe GET → cloud row under old-parent
                } else if path.contains("version=eq.1") {
                    (200, "[]".to_string()) // initial OCC UPDATE (base=1) → 0 rows
                } else {
                    (200, r#"[{"version":6}]"#.to_string()) // rebase UPDATE (base=5) → applied
                }
            } else {
                // Any relationships write — insert OR delete — would be the bug:
                // a failed local lookup must never touch the cloud edge. Answer
                // it anyway (rather than 500) so a regression surfaces as the
                // assertion below failing, not an unrelated request error.
                (200, r#"[{"id":"unexpected-edge-write"}]"#.to_string())
            }
        });
        let (base, seen) = test_server::spawn(script).await;

        // Local edit is newer than the cloud row, so it wins the LWW tie-break
        // and takes the PushMerged → repair path.
        let newer = DateTime::parse_from_rfc3339("2026-07-17T13:20:20+00:00")
            .unwrap()
            .with_timezone(&Utc);
        let fetch = move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "local", "version": 5 }),
                    expected_cloud_version: Some(1), // OCC base below both sides → real conflict
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 5,
                    local_modified_at: newer,
                    // The lookup FAILED (e.g. store contention) — this is NOT
                    // "the node has no parent."
                    local_parent_id: LocalParent::Unknown,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };
        let consumer = test_consumer(&base, fetch);

        consumer
            .handle_node_upsert("moved".into(), None)
            .await
            .unwrap();

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships")),
            "an unreadable local parent must not trigger ANY relationship write — \
             the cloud's has_child edge to old-parent must stand exactly as it was: {:?}",
            seen.lock().unwrap()
        );
    }

    /// A sync state in which this device already knows the cloud's `old-parent` edge of
    /// the note `moved` (it applied it before): a root move made here over it is this
    /// device's own.
    async fn state_knowing_the_old_parent_edge(
        dir: &std::path::Path,
    ) -> Option<Arc<Mutex<SyncStateManager>>> {
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("s.json")).unwrap(),
        ));
        state.lock().await.record_edge_endpoints(
            &edge_id("old-parent", "moved", "has_child"),
            "old-parent",
            "moved",
        );
        Some(state)
    }

    /// Companion to the regression above, pinning the case the fix must NOT
    /// suppress: when the local parent lookup SUCCEEDS and correctly reports no
    /// parent (a genuine offline move to root), the same structural win must
    /// still delete the stale cloud edge — existing behavior, unchanged.
    #[tokio::test]
    async fn structural_win_with_genuine_root_move_deletes_stale_cloud_edge() {
        use crate::push::test_server;

        let probe = r#"[{"version":5,"modified_at":"2026-07-17T13:20:00+00:00","is_deleted":false,"relationships":[{"in_node":"old-parent","sync_seq":42}]}]"#;
        let script: Arc<test_server::Script> = Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") {
                if path.contains("select=") {
                    (200, probe.to_string())
                } else if path.contains("version=eq.1") {
                    (200, "[]".to_string())
                } else {
                    (200, r#"[{"version":6}]"#.to_string())
                }
            } else if path.starts_with("/rest/v1/relationships") {
                // A move-to-root only ever DELETEs the stale edge — `new_parent`
                // is `None`, so `repush_parent_move`'s insert branch is skipped
                // entirely and this is the only relationship write expected.
                (200, r#"[{"id":"deleted"}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = test_server::spawn(script).await;

        let newer = DateTime::parse_from_rfc3339("2026-07-17T13:20:20+00:00")
            .unwrap()
            .with_timezone(&Utc);
        let fetch = move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "local", "version": 5 }),
                    expected_cloud_version: Some(1),
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 5,
                    local_modified_at: newer,
                    // The lookup SUCCEEDED and correctly found no local parent.
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };
        let dir = tempfile::tempdir().unwrap();
        let consumer = test_consumer_with_state(
            &base,
            fetch,
            state_knowing_the_old_parent_edge(dir.path()).await,
        );

        consumer
            .handle_node_upsert("moved".into(), None)
            .await
            .unwrap();

        let stale_edge = edge_id("old-parent", "moved", "has_child");
        assert!(
            seen.lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships") && p.contains(&stale_edge)),
            "a genuine move-to-root still deletes the stale cloud parent edge: {:?}",
            seen.lock().unwrap()
        );
        assert!(
            seen.lock().unwrap().iter().any(|p| p
                .starts_with("/rest/v1/relationships")
                && p.contains(&stale_edge)
                // The delete is a genuine compare-and-delete guarded on the
                // edge's own sync_seq (the repush_parent_move TOCTOU fix), not
                // a bare delete-by-id — see `repush_parent_move`'s doc comment for
                // why `created_at` is the wrong guard key here.
                && p.contains("sync_seq=eq.42")),
            "the stale-edge delete is guarded on the sync_seq value the probe \
             actually read: {:?}",
            seen.lock().unwrap()
        );
        let seen_now = seen.lock().unwrap().clone();
        assert_eq!(
            seen_now
                .iter()
                .filter(|p| *p == "/rest/v1/relationships")
                .count(),
            0,
            "new_parent is None, so no has_child INSERT, and a node that is a root now is not \
             filed anywhere (an unfiled root is normal): {seen_now:?}"
        );
    }

    /// `repush_parent_move` used to be a bare, unconditional
    /// `delete_relationship(id)` with no guard at all — reachable
    /// from this exact live-push structural-win path. Without a `sync_seq`
    /// snapshot to guard the delete with (modeled here by the probe's parent
    /// edge carrying no `sync_seq` at all — a defensive/parse-failure case, see
    /// `CloudNodeProbe::parent_edge_sync_seq`), the fix must decline to delete
    /// entirely rather than fall back to the old unguarded behavior: a stale
    /// edge left in place is recoverable next pass, an edge deleted on no
    /// evidence at all is not.
    #[tokio::test]
    async fn structural_win_with_no_sync_seq_snapshot_declines_the_delete() {
        use crate::push::test_server;

        // No `sync_seq` on the embedded parent edge at all.
        let probe = r#"[{"version":5,"modified_at":"2026-07-17T13:20:00+00:00","is_deleted":false,"relationships":[{"in_node":"old-parent","created_at":"2026-07-17T13:19:00+00:00"}]}]"#;
        let script: Arc<test_server::Script> = Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") {
                if path.contains("select=") {
                    (200, probe.to_string())
                } else if path.contains("version=eq.1") {
                    (200, "[]".to_string())
                } else {
                    (200, r#"[{"version":6}]"#.to_string())
                }
            } else {
                // ANY relationships write would be the bug: with no sync_seq
                // snapshot, the delete must never even be attempted.
                (200, r#"[{"id":"unexpected-edge-write"}]"#.to_string())
            }
        });
        let (base, seen) = test_server::spawn(script).await;

        let newer = DateTime::parse_from_rfc3339("2026-07-17T13:20:20+00:00")
            .unwrap()
            .with_timezone(&Utc);
        let fetch = move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "local", "version": 5 }),
                    expected_cloud_version: Some(1),
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 5,
                    local_modified_at: newer,
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };
        let consumer = test_consumer(&base, fetch);

        consumer
            .handle_node_upsert("moved".into(), None)
            .await
            .unwrap();

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships")),
            "no sync_seq snapshot means no relationship write at all — the stale \
             edge must be left for the next reconcile pass, not deleted blind: {:?}",
            seen.lock().unwrap()
        );
    }

    /// TOCTOU guard on `repush_parent_move` itself: the DELETE is a genuine
    /// compare-and-delete on `sync_seq`, so a race
    /// between the probe that read `old_parent` and this DELETE's HTTP call —
    /// modeled here by the mocked DELETE returning 0 affected rows, as if a peer
    /// had just re-affirmed the same edge (an ordinary UPSERT that bumps
    /// `sync_seq` without touching `created_at`) — must be handled as a declined
    /// delete, not an error, and must NOT be retried as an unconditional delete.
    #[tokio::test]
    async fn repush_parent_move_delete_guard_declines_on_a_raced_row() {
        use crate::push::test_server;

        let probe = r#"[{"version":5,"modified_at":"2026-07-17T13:20:00+00:00","is_deleted":false,"relationships":[{"in_node":"old-parent","created_at":"2026-07-17T13:19:00+00:00","sync_seq":7}]}]"#;
        let script: Arc<test_server::Script> = Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") {
                if path.contains("select=") {
                    (200, probe.to_string())
                } else if path.contains("version=eq.1") {
                    (200, "[]".to_string())
                } else {
                    (200, r#"[{"version":6}]"#.to_string())
                }
            } else if path.starts_with("/rest/v1/relationships") {
                // The guard fires: 0 rows matched, as if a peer's UPSERT had
                // already bumped sync_seq past the snapshot this delete carries.
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = test_server::spawn(script).await;

        let newer = DateTime::parse_from_rfc3339("2026-07-17T13:20:20+00:00")
            .unwrap()
            .with_timezone(&Utc);
        let fetch = move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "local", "version": 5 }),
                    expected_cloud_version: Some(1),
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 5,
                    local_modified_at: newer,
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };
        let dir = tempfile::tempdir().unwrap();
        let consumer = test_consumer_with_state(
            &base,
            fetch,
            state_knowing_the_old_parent_edge(dir.path()).await,
        );

        // Must complete without erroring — a declined delete is not a failure.
        consumer
            .handle_node_upsert("moved".into(), None)
            .await
            .unwrap();

        let stale_edge = edge_id("old-parent", "moved", "has_child");
        let delete_req = seen
            .lock()
            .unwrap()
            .iter()
            .find(|p| p.starts_with("/rest/v1/relationships") && p.contains(&stale_edge))
            .cloned();
        assert!(
            delete_req
                .as_deref()
                .is_some_and(|p| p.contains("sync_seq=eq.7")),
            "the sweep still attempts the guarded delete exactly once, carrying \
             the snapshot sync_seq: {:?}",
            seen.lock().unwrap()
        );
    }

    // ── #482: repush_parent_move's convergence signal ───────────────────────

    /// Build a bare writer against a scripted server, for exercising
    /// `repush_parent_move` directly without a whole consumer/event round-trip.
    fn direct_writer(base_url: &str) -> PostgrestWriter {
        PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(base_url, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                    crate::typed_wire::REQUIRED_LEVEL,
                )),
            Arc::new(EchoGuard::new()),
        )
    }

    /// The fully-converged case: the new-parent edge lands AND the stale
    /// old-parent edge is retired. No duplicate risk — `Converged`.
    #[tokio::test]
    async fn repush_parent_move_converges_when_insert_and_delete_both_land() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path == "/rest/v1/relationships" {
                (201, String::new()) // new-parent edge insert
            } else if path.starts_with("/rest/v1/relationships?") {
                (200, r#"[{"id":"deleted"}]"#.to_string()) // stale edge retired
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let writer = direct_writer(&base);

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            Some("new-parent"),
            None,
        )
        .await;
        assert_eq!(outcome, ParentMoveOutcome::Converged);
    }

    /// The literal #482 repro: the new-parent edge insert lands, but the
    /// stale-edge delete fails with a genuine transient error (a 5xx, not a
    /// raced-row decline). The child may now have two live `has_child` edges
    /// in the cloud, so the caller must be told this pass did NOT converge —
    /// returning `()` here (the pre-fix behavior) gave callers no way to tell
    /// this apart from a clean success.
    #[tokio::test]
    async fn repush_parent_move_reports_stale_edge_may_remain_when_delete_errors() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path == "/rest/v1/relationships" {
                (201, String::new())
            } else if path.starts_with("/rest/v1/relationships?") {
                (500, r#"{"message":"internal error"}"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let writer = direct_writer(&base);

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            Some("new-parent"),
            None,
        )
        .await;
        assert_eq!(
            outcome,
            ParentMoveOutcome::StaleEdgeMayRemain,
            "an insert that lands followed by a delete that errors must NOT be reported as converged"
        );
    }

    /// Same duplicate-edge hazard, reached via the sync_seq race guard
    /// declining the delete (0 rows) rather than an outright transport error —
    /// the child may still have two live edges (something else wrote the old
    /// edge id between the probe and this delete), so this must ALSO report
    /// `StaleEdgeMayRemain`, not `Converged`.
    #[tokio::test]
    async fn repush_parent_move_reports_stale_edge_may_remain_when_delete_guard_declines() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path == "/rest/v1/relationships" {
                (201, String::new())
            } else if path.starts_with("/rest/v1/relationships?") {
                (200, "[]".to_string()) // guard declines: 0 rows matched
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let writer = direct_writer(&base);

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            Some("new-parent"),
            None,
        )
        .await;
        assert_eq!(outcome, ParentMoveOutcome::StaleEdgeMayRemain);
    }

    /// A transport error or a 5xx on the new parent edge's insert is a fault that clears,
    /// not an answer: the move is still owed, and the old edge is not touched.
    #[tokio::test]
    async fn repush_parent_move_fails_when_the_new_edge_insert_errors() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path == "/rest/v1/relationships" {
                (503, "down".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = test_server::spawn(script).await;
        let writer = direct_writer(&base);

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            Some("new-parent"),
            None,
        )
        .await;

        assert_eq!(outcome, ParentMoveOutcome::Failed);
        assert_eq!(*seen.lock().unwrap(), vec!["/rest/v1/relationships"]);
    }

    /// A move to the top level is only the delete of the old edge: when that errors the
    /// move is owed.
    #[tokio::test]
    async fn repush_parent_move_to_the_top_level_fails_when_the_delete_errors() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path.starts_with("/rest/v1/relationships") {
                (503, "down".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let writer = direct_writer(&base);

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            None,
            None,
        )
        .await;

        assert_eq!(outcome, ParentMoveOutcome::Failed);
    }

    /// The new-parent insert being RLS-rejected is a pre-existing, unrelated
    /// decline (not #482's concern): the old edge is left exactly as it was,
    /// so there is no second edge to duplicate it. Unchanged by this fix —
    /// still `Converged`, and the old edge must never even be touched.
    #[tokio::test]
    async fn repush_parent_move_converges_when_the_new_edge_insert_is_declined() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path == "/rest/v1/relationships" {
                // RLS rejection on the insert (42501).
                (
                    403,
                    r#"{"code":"42501","message":"row-level security"}"#.to_string(),
                )
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = test_server::spawn(script).await;
        let writer = direct_writer(&base);

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            Some("new-parent"),
            None,
        )
        .await;
        assert_eq!(outcome, ParentMoveOutcome::Converged);
        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships?")),
            "the old edge must never be touched when the new one didn't land: {:?}",
            seen.lock().unwrap()
        );
    }

    /// #482 regression at the live-push call site: a `PushMerged` structural
    /// win whose edge insert lands but whose stale-edge delete errors must NOT
    /// mark the node synced. Marking it anyway would drop it from
    /// `find_unsynced_nodes` and leave a possible duplicate `has_child` edge
    /// with no connect-heal sweep left to ever revisit it.
    #[tokio::test]
    async fn push_merged_structural_win_withholds_the_sync_mark_when_the_stale_edge_delete_errors()
    {
        use crate::push::test_server;
        use crate::state::SyncStateManager;

        let probe = r#"[{"version":5,"modified_at":"2026-07-17T13:20:00+00:00","is_deleted":false,"relationships":[{"in_node":"old-parent","created_at":"2026-07-17T13:19:00+00:00","sync_seq":7}]}]"#;
        let script: Arc<test_server::Script> = Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") {
                if path.contains("select=") {
                    (200, probe.to_string())
                } else if path.contains("version=eq.1") {
                    (200, "[]".to_string()) // initial OCC UPDATE (base=1) → 0 rows
                } else {
                    (200, r#"[{"version":6}]"#.to_string()) // rebase UPDATE → applied at v6
                }
            } else if path == "/rest/v1/relationships" {
                (201, String::new()) // new-parent edge insert lands
            } else if path.starts_with("/rest/v1/relationships?") {
                // The stale-edge delete: a genuine transient failure, not a
                // raced-row decline — the exact #482 shape.
                (500, r#"{"message":"internal error"}"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = test_server::spawn(script).await;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));

        let newer = DateTime::parse_from_rfc3339("2026-07-17T13:20:20+00:00")
            .unwrap()
            .with_timezone(&Utc);
        let fetch = move |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "local", "version": 5 }),
                    expected_cloud_version: Some(1),
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 5,
                    local_modified_at: newer,
                    local_parent_id: LocalParent::Under("new-parent".into()),
                    local_parent_order: None,
                    // This device's move is the newer: after the cloud edge's creation.
                    local_parent_edge_modified_at: Some(newer),
                }))
            })
        };
        let consumer = test_consumer_with_state(&base, fetch, Some(state.clone()));

        // Must complete without erroring — the caller degrades to "not settled
        // this pass", not a hard failure.
        consumer
            .handle_node_upsert("moved".into(), None)
            .await
            .unwrap();

        // Both writes were genuinely attempted (the insert landed; the delete
        // was attempted, guarded on the snapshot sync_seq, and errored).
        let stale_edge = edge_id("old-parent", "moved", "has_child");
        assert!(
            seen.lock()
                .unwrap()
                .iter()
                .any(|p| p == "/rest/v1/relationships"),
            "the new-parent edge insert is attempted: {:?}",
            seen.lock().unwrap()
        );
        assert!(
            seen.lock()
                .unwrap()
                .iter()
                .any(|p| p.contains(&stale_edge) && p.contains("sync_seq=eq.7")),
            "the stale-edge delete is attempted with the snapshot sync_seq: {:?}",
            seen.lock().unwrap()
        );

        // The load-bearing assertion: the node must NOT be recorded as synced
        // at the new cloud version (6) — a `find_unsynced_nodes` check keyed on
        // a local version of 6 must still report it unsynced, so it stays
        // eligible for a later connect-heal sweep's `push_children_edges_limited`
        // backstop to retire the duplicate instead of it going permanently
        // unrepaired (this live-push path has no such backstop of its own —
        // see `ParentMoveOutcome`'s doc comment for why a later call here would
        // NOT itself retry the delete).
        let local = HashMap::from([("moved".to_string(), 6u64)]);
        assert_eq!(
            state.lock().await.find_unsynced_nodes(&local),
            vec!["moved"],
            "the sync mark must be withheld when the stale-edge delete failed, \
             so the node stays eligible for the push_children_edges_limited backstop"
        );
    }

    // ── Conflict journal wiring (ADR-026 as amended, ADR-068 §6, ADR-096 §7) ──────

    use crate::conflict_handling::test_support::handling;
    use crate::conflict_journal::SupersededEdit as Journaled;

    const COLLECTION: &str = "c0000000-0000-0000-0000-000000000001";

    /// A scripted PostgREST: the UPDATE/DELETE PATCH returns `patch`, the probe GET
    /// returns `probe`, the insert RPC returns `insert`.
    fn scripted(
        patch: &'static str,
        probe: &'static str,
        insert: (u16, &'static str),
    ) -> Arc<crate::push::test_server::Script> {
        Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") {
                (insert.0, insert.1.to_string())
            } else if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (200, probe.to_string())
            } else if path.starts_with("/rest/v1/nodes") {
                (200, patch.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    fn pushnode(
        id: &str,
        expected: Option<i64>,
        version: i64,
        modified_secs: i64,
    ) -> Option<PushNode> {
        Some(PushNode {
            row: json!({ "id": id, "node_type": "text", "content": "local text",
                         "properties": {"p": 1}, "version": version }),
            expected_cloud_version: expected,
            collection_id: Some(COLLECTION.into()),
            version,
            local_modified_at: ts(modified_secs),
            local_parent_id: LocalParent::Root,
            local_parent_order: None,
            local_parent_edge_modified_at: None,
        })
    }

    fn consumer_with(
        base: &str,
        push: Option<PushNode>,
        conflicts: Option<ConflictHandling>,
        sync_state: Option<Arc<Mutex<SyncStateManager>>>,
    ) -> SupabasePushConsumer<impl Fn(String) -> GateFut + Send + Sync + 'static, GateFut> {
        let fetch = move |_id: String| -> GateFut {
            let node = push.as_ref().map(|p| PushNode {
                row: p.row.clone(),
                expected_cloud_version: p.expected_cloud_version,
                collection_id: p.collection_id.clone(),
                version: p.version,
                local_modified_at: p.local_modified_at,
                local_parent_id: LocalParent::Root,
                local_parent_order: None,
                local_parent_edge_modified_at: None,
            });
            Box::pin(async move { Ok(node) })
        };
        test_consumer_full(base, fetch, sync_state, conflicts)
    }

    fn journaled(h: &ConflictHandling) -> Vec<Journaled> {
        h.journal().read_all()
    }

    // Probe bodies: the cloud row at version 5, modified at 1_800_000_010 s.
    const PROBE_V5: &str =
        r#"[{"version":5,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false}]"#;
    const PROBE_V5_AT_BASE: &str =
        r#"[{"version":1,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false}]"#;
    const PROBE_TOMBSTONE: &str =
        r#"[{"version":5,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":true}]"#;
    // 2027-01-15T08:00:10Z
    const CLOUD_T: i64 = 1_800_000_010;

    /// Cause `occ`: a later cloud write wins, the local edit is journaled with both
    /// timestamps and versions, and the cloud version replaces the local node.
    #[tokio::test]
    async fn occ_cloud_later_journals_the_local_loser_and_replaces_it() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5, (201, ""))).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T - 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "exactly one SupersededEdit: {rows:?}");
        let r = &rows[0];
        assert_eq!(r.cause, ConflictCause::Occ);
        assert_eq!(r.node_id, "n1");
        assert_eq!(r.losing_content.as_deref(), Some("local text"));
        assert_eq!(r.losing_properties, Some(json!({"p": 1})));
        assert_eq!(r.losing_modified_at, Some(ts(CLOUD_T - 10)));
        assert_eq!(r.winning_version, Some(5));
        assert_eq!(r.winning_modified_at, Some(ts(CLOUD_T)));
        assert_eq!(r.local_base_version, Some(1));
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
    }

    /// The winner rule's other side: a later LOCAL write wins, is re-pushed, and
    /// nothing is journaled (the other member's device records its own loser).
    #[tokio::test]
    async fn occ_local_later_wins_and_journals_nothing() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted(r#"[{"version":6}]"#, PROBE_V5, (201, "")))
                .await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T + 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// A PostgREST whose probe shows the row at version 5 until the second PATCH (the
    /// first is the push's own OCC write, the second the rebase), at 6 from then on
    /// when `moves_on`; every PATCH matches no row.
    fn script_patch_matches_no_row(moves_on: bool) -> Arc<crate::push::test_server::Script> {
        let patches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                let moved = moves_on && patches.load(std::sync::atomic::Ordering::SeqCst) >= 2;
                let version = if moved { 6 } else { 5 };
                (
                    200,
                    format!(
                        r#"[{{"version":{version},"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false}}]"#
                    ),
                )
            } else if path.starts_with("/rest/v1/nodes") {
                patches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    /// The local edit is the later one and is rebased onto the cloud row, but the
    /// database matches no row for it and the row has not moved: a refusal. The edit is
    /// journaled `rls` and the cloud version replaces the local node, instead of both
    /// devices keeping their own text for good.
    #[tokio::test]
    async fn a_refused_rebase_of_the_later_edit_is_journaled_and_replaced() {
        let (base, _seen) =
            crate::push::test_server::spawn(script_patch_matches_no_row(false)).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T + 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(rows[0].losing_content.as_deref(), Some("local text"));
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
    }

    /// The same zero-row result with the row at a newer version afterwards is a race,
    /// not a refusal: nothing is journaled or replaced.
    #[tokio::test]
    async fn a_rebase_that_missed_because_the_cloud_moved_is_not_a_refusal() {
        let (base, _seen) =
            crate::push::test_server::spawn(script_patch_matches_no_row(true)).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T + 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// A tie keeps the local edit (documented in `ConflictResolver::resolve`): the
    /// loser is never recorded for equal timestamps.
    #[tokio::test]
    async fn occ_exact_tie_keeps_the_local_edit() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted(r#"[{"version":6}]"#, PROBE_V5, (201, "")))
                .await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// Clock fallback, hit: a cached Postgres commit time that is EARLIER than the
    /// local edit beats the later replicated `modified_at` the probe returned, so the
    /// local edit wins even though the replicated clock would have made it lose.
    #[tokio::test]
    async fn occ_commit_time_cache_hit_overrides_the_replicated_clock() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted(r#"[{"version":6}]"#, PROBE_V5, (201, "")))
                .await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T - 5),
            Some(h.clone()),
            None,
        );
        c.cloud_time.record("n1", Some(5), ts(CLOUD_T - 100)); // server commit: earlier than local

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(
            journaled(&h).is_empty() && local.calls().is_empty(),
            "the authoritative commit time says local is later: local wins"
        );
    }

    /// A cached commit time for an OLDER version of the node (this device's own
    /// earlier push echoing back) is not the conflicting write's commit time, so it
    /// must not stand in for it: the replicated clock of the probed row decides, and
    /// the later cloud write wins.
    #[tokio::test]
    async fn occ_commit_time_of_an_older_version_is_not_used() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5, (201, ""))).await;
        let (h, _local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T - 5),
            Some(h.clone()),
            None,
        );
        c.cloud_time.record("n1", Some(4), ts(CLOUD_T - 100));

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(
            rows.len(),
            1,
            "the older cached time must not make local win"
        );
        assert_eq!(rows[0].cause, ConflictCause::Occ);
        assert_eq!(rows[0].winning_modified_at, Some(ts(CLOUD_T)));
    }

    /// Clock fallback, miss: with no cached commit time the resolver uses the
    /// replicated `modified_at` — the same local edit now loses.
    #[tokio::test]
    async fn occ_commit_time_cache_miss_falls_back_to_the_replicated_clock() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5, (201, ""))).await;
        let (h, _local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T - 5),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cause, ConflictCause::Occ);
        assert_eq!(rows[0].winning_modified_at, Some(ts(CLOUD_T)));
    }

    /// An EMPTY probe after a prior sync is not a confirmed delete (nothing is
    /// hard-deleted in the cloud; a row RLS cannot see reads as absent): the local
    /// node is kept and nothing is journaled or dropped.
    #[tokio::test]
    async fn cloud_row_not_visible_after_prior_sync_keeps_the_local_node() {
        let (base, _seen) = crate::push::test_server::spawn(scripted("[]", "[]", (201, ""))).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        state.lock().await.mark_synced("n1", 3);
        let (h, local, _jd) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(3), 4, CLOUD_T),
            Some(h.clone()),
            Some(state),
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty(), "no drop on a single empty probe");
    }

    /// A cloud TOMBSTONE seen by the push path is not journaled here: the pull apply
    /// removes the local node and records `delete_wins` with the content it still
    /// holds, so recording it twice would double-count one loss.
    #[tokio::test]
    async fn cloud_tombstone_on_push_is_left_to_the_pull_apply() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_TOMBSTONE, (201, ""))).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 5, CLOUD_T - 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// A local edit at the SAME cloud version as a tombstone (a soft delete does not bump
    /// `version`, so no OCC conflict is detected): the push re-probes, sees the tombstone
    /// and journals nothing (the pull apply records `delete_wins` with the text). Each
    /// sweep costs a bounded number of requests that does not grow, and nothing is
    /// recorded as pushed or dropped locally.
    #[tokio::test]
    async fn an_edit_at_the_version_of_a_tombstone_is_left_to_the_pull_and_does_not_grow() {
        const PROBE_TOMBSTONE_AT_BASE: &str =
            r#"[{"version":1,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":true}]"#;
        let (base, seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_TOMBSTONE_AT_BASE, (201, "")))
                .await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 2, CLOUD_T - 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();
        let first = seen.lock().unwrap().len();
        c.handle_node_upsert("n1".into(), None).await.unwrap();
        let per_sweep = seen.lock().unwrap().len() - first;

        assert!(journaled(&h).is_empty(), "the pull apply journals it");
        assert!(
            local.calls().is_empty(),
            "the local node is left for the pull"
        );
        assert!(first <= 8, "bounded work for one sweep: {first}");
        assert_eq!(per_sweep, first, "a sweep does not cost more each time");
    }

    // ── Field-wise merge of a move and a text edit made apart ─────────────────────

    const BASE_TEXT: &str = "base text";

    /// A sync state that last synced `n1` at cloud v1 with `BASE_TEXT`, the local row
    /// confirmed at local version `confirmed`.
    async fn state_synced_at_base(
        dir: &std::path::Path,
        confirmed: u64,
    ) -> Arc<Mutex<SyncStateManager>> {
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("s.json")).unwrap(),
        ));
        {
            let mut st = state.lock().await;
            st.mark_synced("n1", 1);
            st.confirm_local("n1", confirmed);
            st.record_synced_content(
                "n1",
                crate::merge::content_fingerprint("text", BASE_TEXT, &json!({}), "active"),
                1,
            );
        }
        state
    }

    /// The local side of the merge tests: `n1` at local v2 holding `content`, under
    /// `parent`, whose parent edge was last touched at `edge_at`.
    fn merge_push(content: &str, parent: &str, edge_at: &str) -> PushNode {
        PushNode {
            row: json!({ "id": "n1", "node_type": "text", "content": content,
                         "properties": {}, "lifecycle_status": "active", "version": 2 }),
            expected_cloud_version: Some(1),
            collection_id: Some(COLLECTION.into()),
            version: 2,
            local_modified_at: DateTime::parse_from_rfc3339("2027-01-20T00:00:00+00:00")
                .unwrap()
                .with_timezone(&Utc),
            local_parent_id: LocalParent::Under(parent.into()),
            local_parent_order: None,
            local_parent_edge_modified_at: Some(
                DateTime::parse_from_rfc3339(edge_at)
                    .unwrap()
                    .with_timezone(&Utc),
            ),
        }
    }

    /// The cloud row of `n1` at v5, written 2027-01-15, with `content`, under
    /// `parent` whose edge was created at 2027-01-15T08:00:05.
    fn merge_probe(content: &str, parent: &str) -> String {
        format!(
            r#"[{{"content":"{content}","properties":{{}},"node_type":"text","lifecycle_status":"active","version":5,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false,"relationships":[{{"in_node":"{parent}","created_at":"2027-01-15T08:00:05+00:00","sync_seq":9}}]}}]"#
        )
    }

    /// The cloud moved the note (its parent edge is `parent-b`, newer) and this device
    /// did not: the parent edge it holds is the one the cloud gave it (`parent-a`), whose
    /// local time was bumped later (a reorder, applying it). That time is no move made
    /// here: the other device's edge is neither retired nor replaced, and no lost move
    /// is journaled.
    #[tokio::test]
    async fn a_parent_edge_the_cloud_gave_this_device_never_overrides_another_devices_move() {
        let (seen, h, _local, _state, _dir) = run_merge_knowing(
            merge_push(BASE_TEXT, "parent-a", "2027-02-01T00:00:00+00:00"),
            merge_probe(BASE_TEXT, "parent-b"),
            1,
            Some("parent-a"),
        )
        .await;

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships")),
            "{:?}",
            seen.lock().unwrap()
        );
        assert!(journaled(&h).is_empty());
    }

    /// A cloud that serves `probe`, refuses the OCC PATCH made at the base (0 rows: the
    /// cloud moved past it) and accepts a rebased one.
    fn merge_cloud(probe: String) -> Arc<crate::push::test_server::Script> {
        Arc::new(move |_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (200, probe.clone())
            } else if path.starts_with("/rest/v1/nodes") {
                if path.contains("version=eq.1&") {
                    // The first OCC attempt, at the base: the cloud moved past it.
                    (200, "[]".to_string())
                } else {
                    (200, r#"[{"version":6}]"#.to_string())
                }
            } else if path == "/rest/v1/relationships" {
                (201, String::new())
            } else if path.starts_with("/rest/v1/relationships") {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    async fn run_merge(
        push: PushNode,
        probe: String,
        confirmed: u64,
    ) -> (
        Arc<std::sync::Mutex<Vec<String>>>,
        ConflictHandling,
        Arc<crate::conflict_handling::test_support::FakeLocal>,
        Arc<Mutex<SyncStateManager>>,
        (tempfile::TempDir, tempfile::TempDir),
    ) {
        run_merge_knowing(push, probe, confirmed, None).await
    }

    /// [`run_merge`] for a device that already knows the cloud's parent edge from
    /// `known_edge_parent` to the note (it applied that edge, or it is its own that came
    /// back): such an edge is the cloud's, not a move made here.
    async fn run_merge_knowing(
        push: PushNode,
        probe: String,
        confirmed: u64,
        known_edge_parent: Option<&str>,
    ) -> (
        Arc<std::sync::Mutex<Vec<String>>>,
        ConflictHandling,
        Arc<crate::conflict_handling::test_support::FakeLocal>,
        Arc<Mutex<SyncStateManager>>,
        (tempfile::TempDir, tempfile::TempDir),
    ) {
        let (base, seen) = crate::push::test_server::spawn(merge_cloud(probe)).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_synced_at_base(dir.path(), confirmed).await;
        if let Some(parent) = known_edge_parent {
            state.lock().await.record_edge_endpoints(
                &edge_id(parent, "n1", "has_child"),
                parent,
                "n1",
            );
        }
        let (h, local, journal_dir) = handling(true);
        let consumer = consumer_with_push(&base, push, Some(h.clone()), Some(state.clone()));
        consumer
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();
        (seen, h, local, state, (dir, journal_dir))
    }

    fn consumer_with_push(
        base: &str,
        push: PushNode,
        conflicts: Option<ConflictHandling>,
        sync_state: Option<Arc<Mutex<SyncStateManager>>>,
    ) -> SupabasePushConsumer<impl Fn(String) -> GateFut + Send + Sync + 'static, GateFut> {
        let fetch = move |_id: String| -> GateFut {
            let node = PushNode {
                row: push.row.clone(),
                expected_cloud_version: push.expected_cloud_version,
                collection_id: push.collection_id.clone(),
                version: push.version,
                local_modified_at: push.local_modified_at,
                local_parent_id: push.local_parent_id.clone(),
                local_parent_order: None,
                local_parent_edge_modified_at: push.local_parent_edge_modified_at,
            };
            Box::pin(async move { Ok(Some(node)) })
        };
        test_consumer_full(base, fetch, sync_state, conflicts)
    }

    fn node_patches(seen: &Arc<std::sync::Mutex<Vec<String>>>) -> usize {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/rest/v1/nodes") && !p.contains("select="))
            .count()
    }

    /// This device only MOVED the note (its text is still the last synced one) while
    /// another device edited the text: the cloud's text stands without a conflict, the
    /// move is pushed (insert the new parent edge, retire the old), no text is written
    /// over the cloud's and nothing is journaled.
    #[tokio::test]
    async fn a_move_here_and_a_text_edit_elsewhere_both_stand_move_first_in_time() {
        let (seen, h, local, _state, _dir) = run_merge(
            merge_push(BASE_TEXT, "parent-b", "2027-02-01T00:00:00+00:00"),
            merge_probe("cloud text", "parent-a"),
            1,
        )
        .await;

        let seen_paths = seen.lock().unwrap().clone();
        assert!(
            seen_paths.iter().any(|p| p == "/rest/v1/relationships"),
            "the move is pushed (new parent edge): {seen_paths:?}"
        );
        let stale = edge_id("parent-a", "n1", "has_child");
        assert!(
            seen_paths
                .iter()
                .any(|p| p.contains(&stale) && p.contains("sync_seq=eq.9")),
            "the old parent edge is retired under its sync_seq guard: {seen_paths:?}"
        );
        assert_eq!(
            node_patches(&seen),
            1,
            "only the first OCC attempt wrote to the node row; the cloud's text is not overwritten: {seen_paths:?}"
        );
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)],
            "the device adopts the cloud's text"
        );
        assert!(journaled(&h).is_empty(), "nothing was lost");
    }

    /// This device edited the text; another device only moved the note (the cloud still
    /// holds the last synced text under a newer parent edge): the text is pushed
    /// whatever the clocks say, and the other device's move is left alone.
    #[tokio::test]
    async fn a_text_edit_here_and_a_move_elsewhere_both_stand() {
        let (seen, h, local, state, _dir) = run_merge(
            merge_push("local edit", "parent-a", "2026-01-01T00:00:00+00:00"),
            // The cloud row is the LATER write here: the clock alone would have
            // chosen it, but it holds only the synced text, so the local edit wins.
            merge_probe(BASE_TEXT, "parent-b")
                .replace("2027-01-15T08:00:10", "2027-03-01T00:00:00"),
            1,
        )
        .await;

        let seen_paths = seen.lock().unwrap().clone();
        assert_eq!(
            node_patches(&seen),
            2,
            "the first OCC attempt missed, the text is rebased onto the cloud row: {seen_paths:?}"
        );
        assert!(
            seen_paths
                .iter()
                .any(|p| p.starts_with("/rest/v1/nodes") && p.contains("version=eq.5")),
            "the rebase is against the cloud's v5: {seen_paths:?}"
        );
        assert!(
            !seen_paths
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships")),
            "the other device's newer move is not touched: {seen_paths:?}"
        );
        assert!(local.calls().is_empty() && journaled(&h).is_empty());
        assert_eq!(
            state
                .lock()
                .await
                .get_node_state("n1")
                .map(|s| (s.last_synced_cloud_version, s.synced_cloud_version)),
            Some((2, 6)),
            "the push is recorded"
        );
    }

    /// A cloud that keeps one `n1` row: the probe reads it, an OCC PATCH keyed on the
    /// version it holds lands and moves it on by one, any other PATCH matches no row. Starts at v5 with another device's text, written before
    /// this device's edit (so this device's edit wins on the clocks).
    fn cloud_keeping_one_row() -> (
        Arc<crate::push::test_server::Script>,
        Arc<std::sync::atomic::AtomicI64>,
    ) {
        use std::sync::atomic::{AtomicI64, Ordering};
        let version = Arc::new(AtomicI64::new(5));
        let v = version.clone();
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_nth, path: &str| {
            let current = v.load(Ordering::SeqCst);
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (
                    200,
                    format!(
                        r#"[{{"content":"cloud edit","properties":{{}},"node_type":"text","lifecycle_status":"active","version":{current},"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false,"relationships":[{{"in_node":"parent-a","created_at":"2027-01-15T08:00:05+00:00","sync_seq":9}}]}}]"#
                    ),
                )
            } else if path.starts_with("/rest/v1/nodes") {
                if path.contains(&format!("version=eq.{current}&")) {
                    // The written version is checked on the request bodies; the row
                    // moves on by one either way.
                    v.store(current + 1, Ordering::SeqCst);
                    (200, format!(r#"[{{"version":{}}}]"#, current + 1))
                } else {
                    (200, "[]".to_string())
                }
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        (script, version)
    }

    /// This device's edit wins a conflict: the rebase moves the cloud row one past the
    /// other device's version while the local counter stays where it was. The device's
    /// NEXT edit must land with one write keyed on the cloud's version, not miss on the
    /// local counter and go round the conflict path (probe, merge, rebase) again.
    #[tokio::test]
    async fn after_winning_a_conflict_the_next_edit_pushes_without_a_conflict() {
        let (script, cloud_version) = cloud_keeping_one_row();
        let (base, seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_synced_at_base(dir.path(), 1).await;
        let (h, local, _journal_dir) = handling(true);

        // Local v2 (an edit over the synced v1), then local v3 (the next edit).
        let edit = Arc::new(std::sync::Mutex::new((2_i64, "local edit")));
        let current = edit.clone();
        let fetch = move |_id: String| -> GateFut {
            let (version, content) = *current.lock().unwrap();
            let mut push = merge_push(content, "parent-a", "2026-01-01T00:00:00+00:00");
            push.row["version"] = json!(version);
            push.version = version;
            push.expected_cloud_version = Some(version - 1);
            Box::pin(async move { Ok(Some(push)) })
        };
        let consumer = test_consumer_full(&base, fetch, Some(state.clone()), Some(h.clone()));

        // The conflict: the write keyed on v1 misses, the local edit is the later one,
        // the rebase lands at v6.
        consumer
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();
        assert_eq!(cloud_version.load(std::sync::atomic::Ordering::SeqCst), 6);
        assert!(
            local.calls().is_empty() && journaled(&h).is_empty(),
            "the local edit won"
        );
        assert_eq!(
            state
                .lock()
                .await
                .get_node_state("n1")
                .map(|s| (s.last_synced_cloud_version, s.synced_cloud_version)),
            Some((2, 6)),
            "after the win the sweep mark is the local version and the cloud's version is \
             kept beside the synced content"
        );

        // The next edit on this device.
        *edit.lock().unwrap() = (3, "local edit 2");
        let before = seen.lock().unwrap().len();
        consumer
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();

        let next: Vec<String> = seen.lock().unwrap()[before..].to_vec();
        assert_eq!(next.len(), 1, "one write, no probe and no rebase: {next:?}");
        assert!(
            next[0].starts_with("/rest/v1/nodes") && next[0].contains("version=eq.6&"),
            "the write is keyed on the cloud's v6: {next:?}"
        );
        let body = requests.lock().unwrap().last().unwrap().body.clone();
        let written: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            written["version"],
            json!(7),
            "the write moves the cloud row on: {body}"
        );
        assert_eq!(cloud_version.load(std::sync::atomic::Ordering::SeqCst), 7);
        assert_eq!(
            state
                .lock()
                .await
                .get_node_state("n1")
                .map(|s| (s.last_synced_cloud_version, s.synced_cloud_version)),
            Some((3, 7))
        );
        assert!(local.calls().is_empty() && journaled(&h).is_empty());
    }

    /// After a win the cloud sits ahead of the local counter; when the database then
    /// refuses the device's next edit (the row stays at the version the write was keyed
    /// on), that is still a refusal: journaled `rls` and replaced, not read as a
    /// snapshot "not ahead of the recorded sync" because the cloud's number is higher.
    #[tokio::test]
    async fn after_winning_a_conflict_a_refused_next_edit_is_journaled() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (
                    200,
                    r#"[{"version":6,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false}]"#
                        .to_string(),
                )
            } else if path.starts_with("/rest/v1/nodes") {
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = crate::push::test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        // The won conflict: the rebase landed at v6 for the local v2.
        let state = state_after_a_win(dir.path(), 2, 6).await;
        let (h, local, _journal_dir) = handling(true);
        let mut push = merge_push("local edit 2", "parent-a", "2026-01-01T00:00:00+00:00");
        push.row["version"] = json!(3);
        push.version = 3;
        push.expected_cloud_version = Some(2);
        let consumer = consumer_with_push(&base, push, Some(h.clone()), Some(state));

        consumer
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();

        let seen_paths = seen.lock().unwrap().clone();
        assert!(
            seen_paths
                .iter()
                .filter(|p| p.starts_with("/rest/v1/nodes") && !p.contains("select="))
                .all(|p| p.contains("version=eq.6&")),
            "every write is keyed on the cloud's v6: {seen_paths:?}"
        );
        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "the refused edit is journaled: {rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
    }

    /// The sync state as a push acknowledged at cloud version `cloud` for the local
    /// snapshot `confirmed` records it (the sweep mark at the lower of the two, the
    /// cloud's own number beside the content). With `cloud` above `confirmed`, the state
    /// right after this device's edit won a conflict.
    async fn state_after_a_win(
        dir: &std::path::Path,
        confirmed: u64,
        cloud: u64,
    ) -> Arc<Mutex<SyncStateManager>> {
        let state = state_synced_at_base(dir, 1).await;
        {
            let mut st = state.lock().await;
            st.mark_synced(
                "n1",
                crate::pull::supabase::synced_mark_version(confirmed, cloud),
            );
            st.record_synced_content(
                "n1",
                crate::merge::content_fingerprint("text", "local edit", &json!({}), "active"),
                cloud,
            );
            st.confirm_local("n1", confirmed);
        }
        state
    }

    /// `n1` at local `version`, an edit (`local edit 2`) whose local counter implies
    /// the base `version - 1`.
    fn next_edit(version: i64) -> PushNode {
        let mut push = merge_push("local edit 2", "parent-a", "2026-01-01T00:00:00+00:00");
        push.row["version"] = json!(version);
        push.version = version;
        push.expected_cloud_version = Some(version - 1);
        push
    }

    /// The version each node PATCH sent wrote, in order.
    fn written_versions(
        requests: &Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) -> Vec<i64> {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.head.starts_with("PATCH /rest/v1/nodes"))
            .filter_map(|r| serde_json::from_str::<Value>(&r.body).ok()?["version"].as_i64())
            .collect()
    }

    /// The query path of each node PATCH sent, in order.
    fn patch_paths(seen: &Arc<std::sync::Mutex<Vec<String>>>) -> Vec<String> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/rest/v1/nodes") && !p.contains("select="))
            .cloned()
            .collect()
    }

    /// The edit made right after a won conflict, whose live push fails (the cloud is
    /// unreachable), is still offered by the sweep: the win leaves the sweep mark at the
    /// local version, so the next local version reads unsynced. A mark at the cloud's
    /// number would hide it until the local counter caught up.
    #[tokio::test]
    async fn an_edit_right_after_a_won_conflict_whose_push_fails_is_left_to_the_sweep() {
        let (script, cloud_version) = cloud_keeping_one_row();
        let (base, _seen) = crate::push::test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_synced_at_base(dir.path(), 1).await;
        let (h, _local, _journal_dir) = handling(true);

        // The conflict, won through the live push: the rebase lands at v6.
        let winner = merge_push("local edit", "parent-a", "2026-01-01T00:00:00+00:00");
        consumer_with_push(&base, winner, Some(h.clone()), Some(state.clone()))
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();
        assert_eq!(cloud_version.load(std::sync::atomic::Ordering::SeqCst), 6);

        // The next edit, made while the cloud cannot be reached.
        let unreachable: Arc<crate::push::test_server::Script> =
            Arc::new(|_nth, _path: &str| (503, "unavailable".to_string()));
        let (down, _seen_down) = crate::push::test_server::spawn(unreachable).await;
        let _ = consumer_with_push(&down, next_edit(3), Some(h), Some(state.clone()))
            .handle_node_upsert("n1".into(), None)
            .await;

        assert_eq!(
            state
                .lock()
                .await
                .find_unsynced_nodes(&HashMap::from([("n1".to_string(), 3)])),
            vec!["n1".to_string()],
            "the sweep offers the edit the live push could not send"
        );
    }

    /// After a win, the retry of a zero-row write (the row did not move: our own write
    /// may have raced it) writes past the cloud's version, never the lower local one.
    #[tokio::test]
    async fn after_a_win_the_retry_write_moves_the_cloud_version_on() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (
                    200,
                    r#"[{"version":6,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false}]"#
                        .to_string(),
                )
            } else if path.starts_with("/rest/v1/nodes") && nth == 1 {
                (200, "[]".to_string())
            } else if path.starts_with("/rest/v1/nodes") {
                (200, r#"[{"version":7}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_after_a_win(dir.path(), 2, 6).await;
        let (h, local, _journal_dir) = handling(true);
        consumer_with_push(&base, next_edit(3), Some(h.clone()), Some(state))
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();

        let paths = patch_paths(&seen);
        assert_eq!(paths.len(), 2, "the write and its retry: {paths:?}");
        assert!(
            paths.iter().all(|p| p.contains("version=eq.6&")),
            "{paths:?}"
        );
        assert_eq!(written_versions(&requests), vec![7, 7]);
        assert!(local.calls().is_empty() && journaled(&h).is_empty());
    }

    /// After a win, the catch-up write onto a cloud row found BELOW the recorded version
    /// writes past that row's version, never the lower local one.
    #[tokio::test]
    async fn after_a_win_the_catch_up_write_moves_the_cloud_version_on() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (
                    200,
                    r#"[{"version":4,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false}]"#
                        .to_string(),
                )
            } else if path.starts_with("/rest/v1/nodes") && path.contains("version=eq.4&") {
                (200, r#"[{"version":5}]"#.to_string())
            } else if path.starts_with("/rest/v1/nodes") {
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_after_a_win(dir.path(), 2, 6).await;
        let (h, _local, _journal_dir) = handling(true);
        consumer_with_push(&base, next_edit(3), Some(h), Some(state))
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();

        let paths = patch_paths(&seen);
        assert_eq!(paths.len(), 2, "the write and the catch-up: {paths:?}");
        assert!(paths[0].contains("version=eq.6&"), "{paths:?}");
        assert!(paths[1].contains("version=eq.4&"), "{paths:?}");
        assert_eq!(written_versions(&requests), vec![7, 5]);
    }

    /// After a win, another device edits the note before this device's next edit is
    /// pushed: the write keyed on the recorded version misses, and the probe finds the
    /// other device's later edit. That is a conflict (the later write wins and the
    /// loser is journaled `occ`), not a refusal by the database.
    #[tokio::test]
    async fn after_a_win_a_newer_edit_elsewhere_is_a_conflict_not_a_refusal() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (
                    200,
                    r#"[{"content":"other device","properties":{},"node_type":"text","lifecycle_status":"active","version":7,"modified_at":"2027-03-01T00:00:00+00:00","is_deleted":false,"relationships":[{"in_node":"parent-a","created_at":"2025-01-15T08:00:05+00:00","sync_seq":9}]}]"#
                        .to_string(),
                )
            } else if path.starts_with("/rest/v1/nodes") {
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen) = crate::push::test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state_after_a_win(dir.path(), 2, 6).await;
        let (h, local, _journal_dir) = handling(true);
        consumer_with_push(&base, next_edit(3), Some(h.clone()), Some(state))
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();

        assert_eq!(patch_paths(&seen).len(), 1, "the later cloud edit stands");
        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Occ);
        assert_eq!(rows[0].losing_content.as_deref(), Some("local edit 2"));
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
    }

    /// The first write of an edit under `state`, as `(query path, written version)`, the
    /// cloud accepting it.
    async fn first_write(state: Arc<Mutex<SyncStateManager>>, push: PushNode) -> (String, i64) {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && !path.contains("select=") {
                (200, r#"[{"version":3}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, seen, requests) = crate::push::test_server::spawn_recording(script).await;
        consumer_with_push(&base, push, None, Some(state))
            .handle_node_upsert("n1".into(), None)
            .await
            .unwrap();
        (
            patch_paths(&seen)[0].clone(),
            written_versions(&requests)[0],
        )
    }

    /// The cloud's recorded version is only the base for an EDIT made since the content
    /// it holds: a snapshot at the confirmed version itself (nothing edited since) keeps
    /// the local counter's base.
    #[tokio::test]
    async fn the_recorded_cloud_version_is_no_base_for_a_snapshot_not_edited_since() {
        let dir = tempfile::tempdir().unwrap();
        let state = state_after_a_win(dir.path(), 3, 6).await;
        let (path, written) = first_write(state, next_edit(3)).await;
        assert!(path.contains("version=eq.2&"), "{path}");
        assert_eq!(written, 3);
    }

    /// Nothing confirmed on this device: the cloud's version beside the content is not
    /// one this device's row is known to have held, so the local counter is the base.
    #[tokio::test]
    async fn the_recorded_cloud_version_is_no_base_with_nothing_confirmed() {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        {
            let mut st = state.lock().await;
            st.mark_synced("n1", 1);
            st.record_synced_content(
                "n1",
                crate::merge::content_fingerprint("text", BASE_TEXT, &json!({}), "active"),
                6,
            );
        }
        let (path, written) = first_write(state, next_edit(3)).await;
        assert!(path.contains("version=eq.2&"), "{path}");
        assert_eq!(written, 3);
    }

    /// Both devices edited the text: the merge has nothing to decide, last-writer-wins
    /// by time does, and the loser is journaled — as before.
    #[tokio::test]
    async fn both_edited_the_text_so_the_later_write_wins_and_the_loser_is_journaled() {
        let (seen, h, _local, _state, _dir) = run_merge(
            merge_push("local edit", "parent-a", "2026-01-01T00:00:00+00:00"),
            // The cloud row is the later write (the local node is dated 2027-01-20).
            merge_probe("cloud edit", "parent-a")
                .replace("2027-01-15T08:00:10", "2027-03-01T00:00:00"),
            1,
        )
        .await;

        assert_eq!(node_patches(&seen), 1, "the cloud's later text stands");
        let rows = journaled(&h);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cause, ConflictCause::Occ);
        assert_eq!(rows[0].losing_content.as_deref(), Some("local edit"));
    }

    /// Both devices moved the note and the text is the same: the cloud's parent edge is
    /// the newer one, so it stands; the move made here that lost is journaled with
    /// where it put the note and where it ended, and nothing is written.
    #[tokio::test]
    async fn a_move_that_lost_to_a_newer_move_is_journaled() {
        let (seen, h, local, _state, _dir) = run_merge(
            merge_push(BASE_TEXT, "parent-b", "2027-01-01T00:00:00+00:00"),
            merge_probe(BASE_TEXT, "parent-a"),
            1,
        )
        .await;

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships")),
            "the newer cloud move stands: nothing is pushed over it"
        );
        assert_eq!(node_patches(&seen), 1);
        assert!(local.calls().is_empty());
        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].losing_parent_id.as_deref(), Some("parent-b"));
        assert_eq!(rows[0].winning_parent_id.as_deref(), Some("parent-a"));
        assert_eq!(rows[0].cause, ConflictCause::Occ);
    }

    /// This device only moved the note to the root (no parent edge is left to time) and
    /// the parent edge the cloud still holds is one this device already knew: the cloud
    /// has not changed since this device last saw it, so the difference is this device's
    /// own move and it stands, whatever the node times say (the cloud's text edit is the
    /// later write).
    #[tokio::test]
    async fn a_move_to_the_root_made_here_stands_over_a_cloud_edge_this_device_knew() {
        let mut push = merge_push(BASE_TEXT, "unused", "2027-02-01T00:00:00+00:00");
        push.local_parent_id = LocalParent::Root;
        push.local_parent_edge_modified_at = None;
        let (seen, h, local, _state, _dir) = run_merge_knowing(
            push,
            merge_probe("cloud text", "parent-a")
                .replace("2027-01-15T08:00:10", "2027-03-01T00:00:00"),
            1,
            Some("parent-a"),
        )
        .await;

        let seen_paths = seen.lock().unwrap().clone();
        let stale = edge_id("parent-a", "n1", "has_child");
        assert!(
            seen_paths
                .iter()
                .any(|p| p.contains(&stale) && p.contains("sync_seq=eq.9")),
            "the cloud's old parent edge is retired: {seen_paths:?}"
        );
        assert_eq!(
            node_patches(&seen),
            1,
            "the cloud's text is not overwritten"
        );
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
        assert!(journaled(&h).is_empty());
    }

    /// The same root move, but the cloud's parent edge is one this device never saw:
    /// another device moved the note since. That move stands; nothing is deleted.
    #[tokio::test]
    async fn a_move_to_the_root_made_here_gives_way_to_a_cloud_edge_it_never_saw() {
        let mut push = merge_push(BASE_TEXT, "unused", "2027-02-01T00:00:00+00:00");
        push.local_parent_id = LocalParent::Root;
        push.local_parent_edge_modified_at = None;
        let (seen, _h, _local, _state, _dir) =
            run_merge(push, merge_probe("cloud text", "parent-a"), 1).await;

        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/rest/v1/relationships")),
            "the other device's edge is left alone: {:?}",
            seen.lock().unwrap()
        );
    }

    /// The cloud edge was pushed LATER than this device made its move (the other device
    /// was offline and arrived after), but says when ITS move was made, which is earlier:
    /// this device's move is the newer and wins. The arrival time must not decide.
    #[tokio::test]
    async fn a_later_move_made_here_beats_an_earlier_one_that_arrived_after_it() {
        let probe = merge_probe(BASE_TEXT, "parent-a").replace(
            r#""sync_seq":9"#,
            r#""sync_seq":9,"properties":{"moved_at":"2026-12-31T00:00:00+00:00"}"#,
        );
        let (seen, h, _local, _state, _dir) = run_merge(
            // This device's edge (2027-01-01) is after the other's move (2026-12-31) and
            // before the cloud's `created_at` (2027-01-15).
            merge_push(BASE_TEXT, "parent-b", "2027-01-01T00:00:00+00:00"),
            probe,
            1,
        )
        .await;

        let seen_paths = seen.lock().unwrap().clone();
        assert!(
            seen_paths.iter().any(|p| p == "/rest/v1/relationships"),
            "this device's later move is pushed: {seen_paths:?}"
        );
        assert!(
            journaled(&h).is_empty(),
            "nothing of this device's was lost"
        );
    }

    /// Retiring a parent edge in the cloud clears the device's record of holding it: only
    /// the realtime delete would otherwise, and a missed one would leave an entry that
    /// makes a later move back under that parent look like the cloud's own edge.
    #[tokio::test]
    async fn retiring_a_parent_edge_makes_the_device_forget_it_holds_it() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path == "/rest/v1/relationships" {
                (201, String::new())
            } else {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let old = edge_id("old-parent", "moved", "has_child");
        let kept = edge_id("other-parent", "moved", "has_child");
        {
            let mut st = state.lock().await;
            st.record_edge_endpoints(&old, "old-parent", "moved");
            st.record_edge_endpoints(&kept, "other-parent", "moved");
        }
        let writer = direct_writer(&base).with_known_edges(state.clone());

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            Some("new-parent"),
            None,
        )
        .await;

        assert_eq!(outcome, ParentMoveOutcome::Converged);
        let st = state.lock().await;
        assert!(
            st.edge_endpoints(&old).is_none(),
            "the retired edge is forgotten"
        );
        assert!(
            st.edge_endpoints(&kept).is_some(),
            "another entry is untouched"
        );
    }

    /// The edge a move writes says when the move was made.
    #[tokio::test]
    async fn the_edge_a_move_writes_carries_the_time_of_the_move() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_nth, path: &str| {
            if path == "/rest/v1/relationships" {
                (201, String::new())
            } else {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = direct_writer(&base);
        let at = DateTime::parse_from_rfc3339("2027-01-01T00:00:00+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let outcome = repush_parent_move(
            &writer,
            || "jwt".to_string(),
            "moved",
            Some("old-parent"),
            Some(7),
            Some("new-parent"),
            Some(at),
        )
        .await;
        assert_eq!(outcome, ParentMoveOutcome::Converged);

        let bodies: Vec<String> = requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.body.clone())
            .collect();
        assert!(
            bodies
                .iter()
                .any(|b| b.contains("\"moved_at\":\"2027-01-01T00:00:00+00:00\"")),
            "{bodies:?}"
        );
    }

    /// Both devices hold the same text and this device's move is the newer: only the
    /// parent edge is moved in the cloud, no text is written, and the note is recorded
    /// as synced at the cloud's own version.
    #[tokio::test]
    async fn a_newer_move_here_over_the_same_text_is_pushed_without_a_text_write() {
        let (seen, h, local, state, _dir) = run_merge(
            merge_push(BASE_TEXT, "parent-b", "2027-02-01T00:00:00+00:00"),
            merge_probe(BASE_TEXT, "parent-a"),
            1,
        )
        .await;

        let seen_paths = seen.lock().unwrap().clone();
        assert!(
            seen_paths.iter().any(|p| p == "/rest/v1/relationships"),
            "the move is pushed: {seen_paths:?}"
        );
        assert_eq!(node_patches(&seen), 1, "no text is written: {seen_paths:?}");
        assert!(local.calls().is_empty() && journaled(&h).is_empty());
        assert_eq!(
            state
                .lock()
                .await
                .get_node_state("n1")
                .map(|s| (s.last_synced_cloud_version, s.synced_cloud_version)),
            Some((2, 5)),
            "the sweep mark is the local version, the cloud's own version is kept beside the content"
        );
    }

    /// The parent only differs because ANOTHER device moved the note: this device never
    /// moved it since its last sync, so nothing of its own was lost and nothing is
    /// journaled.
    #[tokio::test]
    async fn a_move_this_device_never_made_is_not_journaled() {
        let (_seen, h, _local, _state, _dir) = run_merge(
            merge_push(BASE_TEXT, "parent-a", "2026-01-01T00:00:00+00:00"),
            merge_probe(BASE_TEXT, "parent-b"),
            // Confirmed at the version the row is at: it was last synced as it is, so
            // this device did not move it.
            2,
        )
        .await;

        assert!(journaled(&h).is_empty());
    }

    /// An acknowledged push also records the content it left in the cloud, the base of
    /// every later merge, together with the cloud's own version of that row.
    #[tokio::test]
    async fn record_pushed_records_the_merge_base() {
        use crate::state::SyncStateManager;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let row = json!({ "id": "n1", "node_type": "text", "content": "pushed",
                          "properties": {"a": 1}, "lifecycle_status": "active" });
        record_pushed(&Some(state.clone()), "n1", 8, 3, &row).await;

        let st = state.lock().await;
        let n = st.get_node_state("n1").unwrap();
        assert_eq!(
            n.synced_content.as_deref(),
            Some(
                crate::merge::content_fingerprint("text", "pushed", &json!({"a": 1}), "active")
                    .as_str()
            )
        );
        assert_eq!(n.synced_cloud_version, 8);
    }

    /// The text of an EDIT pushed to a note the cloud already held is kept on this
    /// device (the latest per note); the first push of a note and a push that left the
    /// note empty keep nothing (#793).
    #[tokio::test]
    async fn record_pushed_keeps_the_text_of_an_edit_not_of_a_creation() {
        use crate::state::SyncStateManager;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let row = |text: &str| {
            json!({ "id": "n1", "node_type": "text", "content": text,
                    "properties": {}, "lifecycle_status": "active" })
        };
        let opt = Some(state.clone());

        // Creation: the cloud did not hold the note before.
        record_pushed(&opt, "n1", 1, 1, &row("created")).await;
        assert!(!state.lock().await.has_pushed_edit("n1"));

        // Edit: kept, with the cloud version and the fingerprint of the pushed row.
        record_pushed(&opt, "n1", 2, 2, &row("edit one")).await;
        let got = state.lock().await.pushed_edits_of(&["n1".to_string()]);
        assert_eq!(got["n1"].content, "edit one");
        assert_eq!(got["n1"].cloud_version, 2);
        assert_eq!(
            got["n1"].fingerprint,
            crate::merge::fingerprint_of_row(&row("edit one")).unwrap()
        );

        // A later edit replaces it: one record per note.
        record_pushed(&opt, "n1", 3, 3, &row("edit two")).await;
        let got = state.lock().await.pushed_edits_of(&["n1".to_string()]);
        assert_eq!(got["n1"].content, "edit two");
        assert_eq!(got["n1"].cloud_version, 3);

        // Emptied and pushed: nothing is left to lose.
        record_pushed(&opt, "n1", 4, 4, &row("")).await;
        assert!(!state.lock().await.has_pushed_edit("n1"));
    }

    /// A push that changed only properties or lifecycle (a checkbox, an archive) records
    /// nothing, and leaves an earlier record of the text standing at the new version.
    #[tokio::test]
    async fn a_push_that_did_not_change_the_text_keeps_nothing() {
        use crate::state::SyncStateManager;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let row = |text: &str, props: Value, life: &str| {
            json!({ "id": "n1", "node_type": "text", "content": text,
                    "properties": props, "lifecycle_status": life })
        };
        let opt = Some(state.clone());
        record_pushed(&opt, "n1", 1, 1, &row("same", json!({}), "active")).await;
        // Checkbox toggle and archive, text untouched.
        record_pushed(
            &opt,
            "n1",
            2,
            2,
            &row("same", json!({"done": true}), "active"),
        )
        .await;
        record_pushed(
            &opt,
            "n1",
            3,
            3,
            &row("same", json!({"done": true}), "archived"),
        )
        .await;
        assert!(!state.lock().await.has_pushed_edit("n1"));

        // A text edit records; a later property-only push leaves it, version advanced.
        record_pushed(
            &opt,
            "n1",
            4,
            4,
            &row("edited", json!({"done": true}), "archived"),
        )
        .await;
        record_pushed(&opt, "n1", 5, 5, &row("edited", json!({}), "archived")).await;
        let got = state.lock().await.pushed_edits_of(&["n1".to_string()]);
        assert_eq!(got["n1"].content, "edited");
        assert_eq!(got["n1"].cloud_version, 5);
    }

    /// The person deleting a note here drops the text this device pushed for it; the
    /// delete the sync service itself applies from the cloud (its own origin tag) does
    /// not, because the apply path still has to decide whether to save it.
    #[tokio::test]
    async fn a_local_delete_drops_the_pushed_text_a_pulled_one_does_not() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.n-del") {
                (200, r#"[{"id":"n-del","version":4}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        state
            .lock()
            .await
            .record_pushed_edit("n-del", "pushed", "fp", 4);

        let pulled = EventEnvelope {
            event: DomainEvent::NodeDeleted {
                id: "n-del".to_string(),
                node_type: "text".to_string(),
            },
            metadata: nodespace_core::EventMetadata {
                source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                playbook_context: None,
            },
        };
        consumer.handle_event(pulled).await.unwrap();
        assert!(
            state.lock().await.has_pushed_edit("n-del"),
            "a delete applied from the cloud is not the person's"
        );

        consumer
            .handle_node_delete("n-del".to_string(), "text", None)
            .await
            .unwrap();
        assert!(!state.lock().await.has_pushed_edit("n-del"));
    }

    /// A PostgREST whose probe shows the row at our OCC base and whose PATCH
    /// answers `first` the first time and `then` after that.
    fn patch_script(
        first: (u16, &'static str),
        then: (u16, &'static str),
    ) -> Arc<crate::push::test_server::Script> {
        Arc::new(move |nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (200, PROBE_V5_AT_BASE.to_string())
            } else if path.starts_with("/rest/v1/nodes") {
                let r = if nth == 1 { first } else { then };
                (r.0, r.1.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    /// The first PATCH matched no row only because our own earlier write landed in
    /// between: the retry applies, nothing is journaled, the local node stays, the
    /// node is marked pushed, and the retry is an OCC write at the probed version.
    #[tokio::test]
    async fn a_zero_row_update_that_applies_on_retry_is_not_a_refusal() {
        use crate::state::SyncStateManager;
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(patch_script(
            (200, "[]"),
            (200, r#"[{"version":2}]"#),
        ))
        .await;
        let (h, local, dir) = handling(true);
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 2, CLOUD_T),
            Some(h.clone()),
            Some(state.clone()),
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty(), "{:?}", journaled(&h));
        assert!(local.calls().is_empty(), "the local node is kept");
        assert!(
            node_has_prior_sync(state.lock().await.get_node_state("n1")),
            "the applied retry is recorded as pushed"
        );
        let patches: Vec<_> = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.head.starts_with("PATCH"))
            .cloned()
            .collect();
        assert_eq!(patches.len(), 2, "one retry, no more");
        assert!(
            patches[1].head.contains("version=eq.1"),
            "retry is OCC at the probed version: {}",
            patches[1].head
        );
        assert!(patches[1].body.contains("\"version\":2"));
    }

    /// Zero rows twice, but the row moved after the first probe (a foreign edit, or
    /// our next in-flight PATCH): not a refusal. It is decided again against the row as
    /// it is now; here the cloud's write is the later one, so it is journaled `occ`
    /// and replaces the local node.
    #[tokio::test]
    async fn a_row_that_moved_during_the_retry_is_decided_again_not_called_a_refusal() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                // 1st probe: at base; 2nd probe (after the retry): moved on.
                (
                    200,
                    if nth == 1 { PROBE_V5_AT_BASE } else { PROBE_V5 }.to_string(),
                )
            } else if path.starts_with("/rest/v1/nodes") {
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = crate::push::test_server::spawn(script).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 2, CLOUD_T - 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Occ);
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
    }

    /// The database refuses the write while a peer's write lands, so the first look
    /// finds the row at the base and the next one past it. The row is decided again; this
    /// device's edit is the later one, is refused again, and is journaled `rls` instead of
    /// both devices keeping their own text.
    #[tokio::test]
    async fn a_refusal_that_a_peers_write_overlapped_is_decided_again() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|nth, path: &str| {
            if path.starts_with("/rest/v1/nodes") && path.contains("select=") {
                (
                    200,
                    if nth == 1 { PROBE_V5_AT_BASE } else { PROBE_V5 }.to_string(),
                )
            } else if path.starts_with("/rest/v1/nodes") {
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = crate::push::test_server::spawn(script).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 2, CLOUD_T + 10),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
    }

    /// A transport failure on the retry says nothing about RLS: nothing journaled,
    /// local node untouched.
    #[tokio::test]
    async fn an_errored_retry_is_not_treated_as_a_refusal() {
        let (base, seen) =
            crate::push::test_server::spawn(patch_script((200, "[]"), (500, "boom"))).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 2, CLOUD_T),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
        let patches = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/rest/v1/nodes") && !p.contains("select="))
            .count();
        assert_eq!(patches, 2, "the retry itself is what errored");
    }

    /// Cause `rls`, UPDATE: the cloud row sits at exactly our OCC base, so the
    /// version check cannot have missed — the database refused the write. The cloud
    /// version replaces the local node.
    #[tokio::test]
    async fn rls_rejected_update_replaces_local_and_journals_rls() {
        let (base, seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5_AT_BASE, (201, ""))).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 2, CLOUD_T),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        // Only the SECOND zero-row result is a refusal: the PATCH was tried twice.
        let patches = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/rest/v1/nodes") && !p.contains("select="))
            .count();
        assert_eq!(patches, 2);
        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(rows[0].losing_content.as_deref(), Some("local text"));
        assert_eq!(rows[0].local_base_version, Some(1));
        assert_eq!(rows[0].winning_version, Some(1));
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
    }

    /// Cause `rls`, INSERT (`42501`): nothing to replace the node with, so it is
    /// dropped like a lost-access subtree and the edit journaled.
    #[tokio::test]
    async fn rls_rejected_insert_drops_local_and_journals_rls() {
        let (base, _seen) = crate::push::test_server::spawn(scripted(
            "[]",
            "[]",
            (403, r#"{"code":"42501","message":"row-level security"}"#),
        ))
        .await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", None, 1, CLOUD_T),
            Some(h.clone()),
            None,
        );

        // First refusal: the node stays (membership may not have propagated).
        c.handle_node_upsert("n1".into(), None).await.unwrap();
        assert!(journaled(&h).is_empty() && local.calls().is_empty());
        // The repeat drops it.
        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(rows[0].winning_version, None, "no cloud row won");
        assert_eq!(rows[0].losing_content.as_deref(), Some("local text"));
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::DropLocal)]
        );
    }

    /// The refusal a removed or suspended member actually gets from
    /// `insert_node_with_member_of` is its own `42501` carrying the tenant database's
    /// access-refusal marker, not the row-level-security text: it must take the same rls
    /// path (not the deployment-fault "retry" branch), which is what hands the write to the
    /// workspace status check.
    #[tokio::test]
    async fn rpc_not_authorized_insert_takes_the_rls_path() {
        let (base, _seen) = crate::push::test_server::spawn(scripted(
            "[]",
            "[]",
            (
                403,
                r#"{"code":"42501","message":"not authorized to add nodes to collection c0000000-0000-0000-0000-000000000001","hint":"access_refused"}"#,
            ),
        ))
        .await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", None, 1, CLOUD_T),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();
        c.handle_node_upsert("n1".into(), None).await.unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::DropLocal)]
        );
    }

    /// A removed or suspended identity short-circuits the rls path: nothing is
    /// dropped, replaced or journaled.
    #[tokio::test]
    async fn rls_path_short_circuits_for_an_inactive_identity() {
        let (base, _seen) = crate::push::test_server::spawn(scripted(
            "[]",
            PROBE_V5_AT_BASE,
            (403, r#"{"code":"42501"}"#),
        ))
        .await;
        let (h, local, _dir) = handling(false);

        let insert = consumer_with(
            &base,
            pushnode("n1", None, 1, CLOUD_T),
            Some(h.clone()),
            None,
        );
        insert.handle_node_upsert("n1".into(), None).await.unwrap();
        let update = consumer_with(
            &base,
            pushnode("n2", Some(1), 2, CLOUD_T),
            Some(h.clone()),
            None,
        );
        update.handle_node_upsert("n2".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// Cause `rls`, DELETE: the PATCH matched no row but the cloud row is live and
    /// readable, so the database refused the delete — the cloud version replaces
    /// (restores) the local node.
    #[tokio::test]
    async fn rls_rejected_delete_restores_the_cloud_version_and_journals_rls() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5, (201, ""))).await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(&base, None, Some(h.clone()), None);

        c.handle_node_delete("n1".into(), "text", None)
            .await
            .unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(
            rows[0].losing_content, None,
            "the node was already gone locally"
        );
        assert_eq!(rows[0].winning_version, Some(5));
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
        assert_eq!(
            local.versions.lock().unwrap().clone(),
            vec![Some(0)],
            "the restore is guarded: a row re-created locally since the delete stays"
        );
    }

    /// A zero-row DELETE where the cloud row is absent or already tombstoned is not
    /// a refusal: nothing to restore, nothing journaled.
    #[tokio::test]
    async fn delete_of_an_absent_or_tombstoned_row_journals_nothing() {
        for probe in ["[]", PROBE_TOMBSTONE] {
            let (base, _seen) =
                crate::push::test_server::spawn(scripted("[]", probe, (201, ""))).await;
            let (h, local, _dir) = handling(true);
            let c = consumer_with(&base, None, Some(h.clone()), None);
            c.handle_node_delete("n1".into(), "text", None)
                .await
                .unwrap();
            assert!(journaled(&h).is_empty(), "probe {probe}");
            assert!(local.calls().is_empty(), "probe {probe}");
        }
    }

    // ── A thread's deletes reach the workspace parent first ──────────────────────

    const THREAD_NOTE: &str = "c-note";
    const THREAD_COMMENT: &str = "b-comment";
    const THREAD_REPLY: &str = "a-reply";

    /// A scripted workspace holding a note, a comment on it and a reply to the comment, that
    /// takes the delete of the comment only once the note is deleted and of the reply only
    /// once the comment is (as it does for a person who may not edit them). Each tombstone
    /// it took is listed in order.
    #[derive(Default)]
    struct ThreadCloud {
        tombstoned: std::sync::Mutex<Vec<String>>,
        /// How many more times the note's delete fails with a 503.
        note_failures: std::sync::atomic::AtomicUsize,
        /// The comment's delete is refused whatever is deleted (a genuine refusal).
        refuse_comment: bool,
        /// Every tombstone request, in order, with whether it landed.
        attempts: std::sync::Mutex<Vec<(String, bool)>>,
    }

    impl ThreadCloud {
        fn parent_of(id: &str) -> Option<&'static str> {
            match id {
                THREAD_COMMENT => Some(THREAD_NOTE),
                THREAD_REPLY => Some(THREAD_COMMENT),
                _ => None,
            }
        }

        fn is_deleted(&self, id: &str) -> bool {
            self.tombstoned.lock().unwrap().iter().any(|t| t == id)
        }

        fn tombstoned(&self) -> Vec<String> {
            self.tombstoned.lock().unwrap().clone()
        }

        /// The ids whose tombstone request was sent, in order, landed or not.
        fn sent(&self) -> Vec<String> {
            self.attempts
                .lock()
                .unwrap()
                .iter()
                .map(|(id, _)| id.clone())
                .collect()
        }

        fn answer(&self, path: &str) -> (u16, String) {
            let ids = [THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY];
            let named: Vec<&str> = ids.into_iter().filter(|id| path.contains(id)).collect();
            if path.starts_with("/rest/v1/relationships") {
                let links: Vec<Value> = named
                    .iter()
                    .filter(|id| path.contains(&format!("in_node=eq.{id}")))
                    .filter_map(|id| Self::parent_of(id))
                    .map(|parent| json!({ "out_node": parent }))
                    .collect();
                return (200, Value::Array(links).to_string());
            }
            if !path.starts_with("/rest/v1/nodes") {
                return (500, format!("unexpected request: {path}"));
            }
            if path.contains("is_deleted=eq.true") {
                let rows: Vec<Value> = named
                    .iter()
                    .filter(|id| self.is_deleted(id))
                    .map(|id| json!({ "id": id }))
                    .collect();
                return (200, Value::Array(rows).to_string());
            }
            let Some(id) = named.first().copied() else {
                return (200, "[]".to_string());
            };
            if path.contains("select=") {
                let node_type = if id == THREAD_NOTE { "text" } else { "comment" };
                let row = json!([{ "version": 5, "modified_at": "2027-01-15T08:00:10+00:00",
                                   "is_deleted": self.is_deleted(id), "content": "x",
                                   "properties": {}, "node_type": node_type,
                                   "lifecycle_status": "active" }]);
                return (200, row.to_string());
            }
            // The tombstone PATCH.
            if id == THREAD_NOTE
                && self
                    .note_failures
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_ok()
            {
                self.attempts.lock().unwrap().push((id.to_string(), false));
                return (503, "upstream unavailable".to_string());
            }
            let takes = !(id == THREAD_COMMENT && self.refuse_comment)
                && Self::parent_of(id).is_none_or(|parent| self.is_deleted(parent))
                && !self.is_deleted(id);
            self.attempts.lock().unwrap().push((id.to_string(), takes));
            if takes {
                self.tombstoned.lock().unwrap().push(id.to_string());
                (200, json!([{ "id": id, "version": 5 }]).to_string())
            } else {
                (200, "[]".to_string())
            }
        }
    }

    async fn spawn_thread_cloud(cloud: Arc<ThreadCloud>) -> String {
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(move |_, path| cloud.answer(path));
        crate::push::test_server::spawn(script).await.0
    }

    fn thread_state(dir: &std::path::Path) -> Arc<Mutex<SyncStateManager>> {
        Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("s.json")).unwrap(),
        ))
    }

    /// Record the thread's links as this device pushed them.
    async fn record_thread_links(state: &Arc<Mutex<SyncStateManager>>) {
        let mut st = state.lock().await;
        st.set_typed_edge(&TypedEdge::new(
            THREAD_COMMENT,
            THREAD_NOTE,
            nodespace_core::models::COMMENT_ON,
            TypedEdgeState::Synced,
        ));
        st.set_typed_edge(&TypedEdge::new(
            THREAD_REPLY,
            THREAD_COMMENT,
            nodespace_core::models::REPLY_TO,
            TypedEdgeState::Synced,
        ));
    }

    /// The note's delete fails for a while (a 503) and goes to the outbox; the comment's
    /// and the reply's deletes from the same burst are refused, because the note is not
    /// deleted in the workspace yet. They are not refusals: neither comes back on the
    /// device, both wait behind the note, and the drain lands all three, parent first.
    #[tokio::test]
    async fn a_child_delete_refused_while_its_parents_delete_is_owed_waits_and_lands_after_it() {
        let cloud = Arc::new(ThreadCloud::default());
        cloud
            .note_failures
            .store(1, std::sync::atomic::Ordering::SeqCst);
        let base = spawn_thread_cloud(cloud.clone()).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = thread_state(sdir.path());
        let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));

        // Core announces a cascade parent first.
        c.handle_node_delete(THREAD_NOTE.into(), "text", None)
            .await
            .unwrap();
        c.handle_node_delete(THREAD_COMMENT.into(), "comment", None)
            .await
            .unwrap();
        c.handle_node_delete(THREAD_REPLY.into(), "comment", None)
            .await
            .unwrap();

        assert!(
            cloud.tombstoned().is_empty(),
            "the workspace took nothing yet"
        );
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec![THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY],
            "the refused children wait in the outbox, behind the note"
        );
        assert!(journaled(&h).is_empty(), "{:?}", journaled(&h));
        assert!(local.calls().is_empty(), "nothing is brought back");

        c.drain_pending_deletes().await;

        assert_eq!(
            cloud.tombstoned(),
            vec![THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY],
            "parent first"
        );
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(journaled(&h).is_empty(), "{:?}", journaled(&h));
        assert!(local.calls().is_empty(), "nothing is brought back");
    }

    /// With the thread's links recorded, a comment and a reply whose parent's delete is
    /// queued are not sent before it at all: they go straight behind it in the outbox.
    #[tokio::test]
    async fn a_child_delete_whose_recorded_parent_is_queued_is_not_sent_before_it() {
        let cloud = Arc::new(ThreadCloud::default());
        cloud
            .note_failures
            .store(1, std::sync::atomic::Ordering::SeqCst);
        let base = spawn_thread_cloud(cloud.clone()).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = thread_state(sdir.path());
        record_thread_links(&state).await;
        let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));

        for (id, kind) in [
            (THREAD_NOTE, "text"),
            (THREAD_COMMENT, "comment"),
            (THREAD_REPLY, "comment"),
        ] {
            c.handle_node_delete(id.into(), kind, None).await.unwrap();
        }
        c.drain_pending_deletes().await;

        assert_eq!(
            cloud.sent(),
            vec![THREAD_NOTE, THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY],
            "the failed note, then the drain parent first; no child is sent early"
        );
        assert_eq!(
            cloud.tombstoned(),
            vec![THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY]
        );
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(journaled(&h).is_empty() && local.calls().is_empty());
    }

    /// Deletes lost while Sync was not running are found at reconnect from the record of
    /// what the workspace holds, which lists them in id order: here the reply first and
    /// the note last. With the links recorded they are parked parent first and the drain
    /// sends them so; with none recorded the drain sends a refused child again once its
    /// parent's delete lands. Either way all three land and nothing comes back.
    #[tokio::test]
    async fn lost_deletes_in_hostile_id_order_land_parent_first_and_nothing_is_restored() {
        for links_recorded in [true, false] {
            let cloud = Arc::new(ThreadCloud::default());
            let base = spawn_thread_cloud(cloud.clone()).await;
            let (h, local, _dir) = handling(true);
            let sdir = tempfile::tempdir().unwrap();
            let state = thread_state(sdir.path());
            {
                let mut st = state.lock().await;
                for id in [THREAD_REPLY, THREAD_COMMENT, THREAD_NOTE] {
                    st.record_synced_id(id);
                }
                st.begin_db_stamp(None, "stamp-1");
                st.commit_db_stamp();
                st.set_lost_delete_confirm_after(std::time::Duration::ZERO);
            }
            if links_recorded {
                record_thread_links(&state).await;
            }

            let present = HashSet::new();
            let t0 = std::time::Instant::now();
            let writer = writer_at(&base);
            park_lost_deletes(&writer, &state, &present, t0).await;
            let parked = park_lost_deletes(&writer, &state, &present, t0).await;
            assert_eq!(parked.parked, 3, "links recorded: {links_recorded}");
            if links_recorded {
                assert_eq!(
                    state.lock().await.pending_deletes().to_vec(),
                    vec![THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY],
                    "parked parent first"
                );
            }

            retry_pending_deletes_restoring(
                &writer_at(&base),
                "jwt",
                &state,
                Some(&h),
                &CloudTimeCache::new(),
            )
            .await;

            assert_eq!(
                cloud.tombstoned(),
                vec![THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY],
                "links recorded: {links_recorded}"
            );
            if links_recorded {
                assert_eq!(
                    cloud.sent(),
                    vec![THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY],
                    "no child is sent before its parent"
                );
            }
            assert!(
                state.lock().await.pending_deletes().is_empty(),
                "links recorded: {links_recorded}"
            );
            assert!(journaled(&h).is_empty(), "{:?}", journaled(&h));
            assert!(local.calls().is_empty(), "nothing is brought back");
        }
    }

    /// An outbox that holds a thread's deletes child first (each failed at another time)
    /// is drained parent first when the links are recorded: no child is sent before its
    /// parent.
    #[tokio::test]
    async fn an_outbox_queued_child_first_is_drained_parent_first() {
        let cloud = Arc::new(ThreadCloud::default());
        let base = spawn_thread_cloud(cloud.clone()).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = thread_state(sdir.path());
        record_thread_links(&state).await;
        {
            let mut st = state.lock().await;
            for id in [THREAD_REPLY, THREAD_COMMENT, THREAD_NOTE] {
                st.mark_pending_delete(id);
            }
        }

        retry_pending_deletes_restoring(
            &writer_at(&base),
            "jwt",
            &state,
            Some(&h),
            &CloudTimeCache::new(),
        )
        .await;

        assert_eq!(
            cloud.sent(),
            vec![THREAD_NOTE, THREAD_COMMENT, THREAD_REPLY]
        );
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(journaled(&h).is_empty() && local.calls().is_empty());
    }

    /// A comment delete the workspace refuses for another reason (its note is deleted, or
    /// not being deleted at all) is a refusal as before: the comment comes back on the
    /// device with a record of cause `rls`, live path and drain alike.
    #[tokio::test]
    async fn a_comment_delete_refused_for_another_reason_is_restored_as_before() {
        // The note is deleted first and the comment is still refused.
        let cloud = Arc::new(ThreadCloud {
            refuse_comment: true,
            ..ThreadCloud::default()
        });
        let base = spawn_thread_cloud(cloud.clone()).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = thread_state(sdir.path());
        let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));
        c.handle_node_delete(THREAD_NOTE.into(), "text", None)
            .await
            .unwrap();
        c.handle_node_delete(THREAD_COMMENT.into(), "comment", None)
            .await
            .unwrap();
        assert_eq!(cloud.tombstoned(), vec![THREAD_NOTE]);
        assert!(state.lock().await.pending_deletes().is_empty());
        assert_eq!(
            local.calls(),
            vec![(THREAD_COMMENT.to_string(), LocalAction::ReplaceWithCloud)]
        );
        assert_eq!(journaled(&h)[0].cause, ConflictCause::Rls);

        // The note is not deleted and owes nothing: the comment's delete from the outbox
        // is refused and the comment comes back.
        let cloud = Arc::new(ThreadCloud::default());
        let base = spawn_thread_cloud(cloud.clone()).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = thread_state(sdir.path());
        state.lock().await.mark_pending_delete(THREAD_COMMENT);
        retry_pending_deletes_restoring(
            &writer_at(&base),
            "jwt",
            &state,
            Some(&h),
            &CloudTimeCache::new(),
        )
        .await;
        assert!(cloud.tombstoned().is_empty());
        assert!(state.lock().await.pending_deletes().is_empty());
        assert_eq!(
            local.calls(),
            vec![(THREAD_COMMENT.to_string(), LocalAction::ReplaceWithCloud)]
        );
        assert_eq!(journaled(&h)[0].cause, ConflictCause::Rls);
    }

    /// A note in the outbox with many comments whose deletes the workspace refuses even
    /// once the note is deleted: each comment is sent at most twice (once more after the
    /// note landed), so the drain's requests grow with the number of comments, not with
    /// its square.
    #[tokio::test]
    async fn genuinely_refused_comments_cost_a_bounded_number_of_requests_in_one_drain() {
        const COMMENTS: usize = 20;
        let note = "note-0";
        let comments: Vec<String> = (0..COMMENTS).map(|i| format!("comment-{i:02}")).collect();
        let note_deleted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (deleted, sent) = (note_deleted.clone(), sends.clone());
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_, path| {
            use std::sync::atomic::Ordering::SeqCst;
            if path.starts_with("/rest/v1/relationships") {
                return (200, json!([{ "out_node": note }]).to_string());
            }
            if path.contains("is_deleted=eq.true") {
                let rows = if deleted.load(SeqCst) {
                    json!([{ "id": note }])
                } else {
                    json!([])
                };
                return (200, rows.to_string());
            }
            if path.contains("select=") {
                let row = json!([{ "version": 5, "modified_at": "2027-01-15T08:00:10+00:00",
                                   "is_deleted": false, "content": "x", "properties": {},
                                   "node_type": "comment", "lifecycle_status": "active" }]);
                return (200, row.to_string());
            }
            sent.fetch_add(1, SeqCst);
            if path.contains(&format!("id=eq.{note}")) {
                deleted.store(true, SeqCst);
                return (200, json!([{ "id": note, "version": 5 }]).to_string());
            }
            (200, "[]".to_string())
        });
        let (base, seen) = crate::push::test_server::spawn(script).await;
        let sdir = tempfile::tempdir().unwrap();
        let state = thread_state(sdir.path());
        {
            let mut st = state.lock().await;
            // Child first, the hardest order.
            for c in &comments {
                st.mark_pending_delete(c);
            }
            st.mark_pending_delete(note);
        }

        retry_pending_deletes(&writer_at(&base), "jwt", &state).await;

        assert!(note_deleted.load(std::sync::atomic::Ordering::SeqCst));
        assert!(state.lock().await.pending_deletes().is_empty());
        let sends = sends.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            sends <= 1 + 2 * COMMENTS,
            "{sends} tombstones sent for one note and {COMMENTS} comments"
        );
        let requests = seen.lock().unwrap().len();
        assert!(
            requests <= 1 + 12 * COMMENTS,
            "{requests} requests for one note and {COMMENTS} comments"
        );
    }

    /// The order the drain sends the outbox in: each id after its recorded parents (a
    /// `has_child` parent, the node a comment is on, the comment a reply answers), the
    /// rest as queued, and a cycle in the records does not loop.
    #[tokio::test]
    async fn the_outbox_is_ordered_parent_first_by_the_recorded_hierarchy() {
        let sdir = tempfile::tempdir().unwrap();
        let state = thread_state(sdir.path());
        record_thread_links(&state).await;
        let mut st = state.lock().await;
        st.record_edge_endpoints(&edge_id("page", "block", "has_child"), "page", "block");
        st.record_edge_endpoints(&edge_id("x", "y", "has_child"), "x", "y");
        st.record_edge_endpoints(&edge_id("y", "x", "has_child"), "y", "x");
        let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            st.parent_first(&ids(&[
                "other",
                THREAD_REPLY,
                "block",
                THREAD_COMMENT,
                "page",
                THREAD_NOTE
            ])),
            ids(&[
                "other",
                THREAD_NOTE,
                THREAD_COMMENT,
                THREAD_REPLY,
                "page",
                "block"
            ])
        );
        let cycle = st.parent_first(&ids(&["x", "y"]));
        assert_eq!(cycle.len(), 2, "{cycle:?}");
    }

    /// A delete parked in the outbox is later refused by the database (zero rows, the
    /// cloud row live): while it was owed every pull of that row was skipped, so the
    /// drain brings the note back like the live delete push does, journaled `rls`.
    #[tokio::test]
    async fn drained_delete_the_database_refuses_restores_the_cloud_version() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5, (201, ""))).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(sdir.path().join("s.json")).unwrap(),
        ));
        state.lock().await.mark_pending_delete("n1");
        let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));

        c.drain_pending_deletes().await;

        assert!(
            state.lock().await.pending_deletes().is_empty(),
            "the refusal is final: the entry leaves the outbox"
        );
        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Rls);
        assert_eq!(
            local.calls(),
            vec![("n1".to_string(), LocalAction::ReplaceWithCloud)]
        );
        assert_eq!(local.versions.lock().unwrap().clone(), vec![Some(0)]);
    }

    /// The restore cannot be decided (the cloud row cannot be read): the delete goes
    /// back in the outbox so the next drain asks again, instead of the note staying
    /// missing with nothing left to fetch it.
    #[tokio::test]
    async fn drained_delete_whose_restore_cannot_be_decided_stays_owed() {
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_nth, path| {
            if path.contains("select=") {
                (503, "still down".to_string())
            } else {
                (200, "[]".to_string())
            }
        });
        let (base, _seen) = crate::push::test_server::spawn(script).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(sdir.path().join("s.json")).unwrap(),
        ));
        state.lock().await.mark_pending_delete("n1");
        let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));

        c.drain_pending_deletes().await;

        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["n1".to_string()],
            "the undecided restore keeps the delete owed"
        );
        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// The local restore fails after the record was journaled (the cloud row could not be
    /// fetched): the delete goes back in the outbox too.
    #[tokio::test]
    async fn drained_delete_whose_local_restore_fails_stays_owed() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5, (201, ""))).await;
        let (h, local, _dir) = handling(true);
        local
            .replace_errors
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let sdir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(sdir.path().join("s.json")).unwrap(),
        ));
        state.lock().await.mark_pending_delete("n1");
        let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));

        c.drain_pending_deletes().await;

        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["n1".to_string()]
        );
    }

    /// A drained delete whose cloud row is already gone or tombstoned has nothing to
    /// bring back.
    #[tokio::test]
    async fn drained_delete_of_an_absent_or_tombstoned_row_restores_nothing() {
        for probe in ["[]", PROBE_TOMBSTONE] {
            let (base, _seen) =
                crate::push::test_server::spawn(scripted("[]", probe, (201, ""))).await;
            let (h, local, _dir) = handling(true);
            let sdir = tempfile::tempdir().unwrap();
            let state = Arc::new(Mutex::new(
                SyncStateManager::load(sdir.path().join("s.json")).unwrap(),
            ));
            state.lock().await.mark_pending_delete("n1");
            let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));
            c.drain_pending_deletes().await;
            assert!(
                state.lock().await.pending_deletes().is_empty(),
                "probe {probe}"
            );
            assert!(journaled(&h).is_empty(), "probe {probe}");
            assert!(local.calls().is_empty(), "probe {probe}");
        }
    }

    // ── A delete over an edit this device never saw (#793) ────────────────────

    /// What the tombstone PATCH returns: the cloud row after the soft delete.
    fn tombstoned_row(version: i64, content: &str) -> &'static str {
        Box::leak(
            format!(
                r#"[{{"id":"n1","node_type":"text","content":"{content}","properties":{{}},"lifecycle_status":"active","version":{version},"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":true}}]"#
            )
            .into_boxed_str(),
        )
    }

    /// A sync state whose base for `n1` is "synced" text at cloud version 3 (`None`:
    /// no base at all).
    async fn state_with_base(
        dir: &std::path::Path,
        base: Option<&str>,
    ) -> Arc<Mutex<SyncStateManager>> {
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("s.json")).unwrap(),
        ));
        if let Some(text) = base {
            state.lock().await.record_synced_content(
                "n1",
                crate::merge::content_fingerprint("text", text, &json!({}), "active"),
                3,
            );
        }
        state
    }

    /// Another device pushed an edit (cloud version 4) that this device never saw, and
    /// this device deletes the note: the tombstone keeps the edit's text only inside
    /// the cloud row, so a copy of it is saved here (cause `delete_wins`).
    #[tokio::test]
    async fn delete_over_an_unseen_edit_saves_its_text() {
        let (base, _seen) = crate::push::test_server::spawn(scripted(
            tombstoned_row(4, "edited elsewhere"),
            "[]",
            (201, ""),
        ))
        .await;
        let (h, _local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = state_with_base(sdir.path(), Some("as synced")).await;
        let c = consumer_with(&base, None, Some(h.clone()), Some(state));

        c.handle_node_delete("n1".into(), "text", None)
            .await
            .unwrap();

        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::DeleteWins);
        assert_eq!(rows[0].losing_content.as_deref(), Some("edited elsewhere"));
        assert_eq!(rows[0].winning_version, Some(4));
        assert_eq!(rows[0].local_base_version, Some(3));
    }

    /// A cloud person row an earlier build wrote still holds the retired bare status
    /// `bound`. It is the same person this device last synced (without that state), so
    /// deleting it saves no copy.
    #[tokio::test]
    async fn delete_of_a_person_row_with_a_retired_status_saves_nothing() {
        let tombstone: &'static str = r#"[{"id":"n1","node_type":"person","content":"","properties":{"person":{"first_name":"Ada","auth_status":"bound"}},"lifecycle_status":"active","version":4,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":true}]"#;
        let (base, _seen) =
            crate::push::test_server::spawn(scripted(tombstone, "[]", (201, ""))).await;
        let (h, _local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(sdir.path().join("s.json")).unwrap(),
        ));
        state.lock().await.record_synced_content(
            "n1",
            crate::merge::content_fingerprint(
                "person",
                "",
                &json!({"person": {"first_name": "Ada"}}),
                "active",
            ),
            3,
        );
        let c = consumer_with(&base, None, Some(h.clone()), Some(state));

        c.handle_node_delete("n1".into(), "text", None)
            .await
            .unwrap();

        assert!(journaled(&h).is_empty(), "{:?}", journaled(&h));
    }

    /// The content verdict reads a cloud person row holding the retired bare status as
    /// the person this device holds: `Same`, not a take-cloud or a conflict.
    #[tokio::test]
    async fn content_merge_reads_a_person_row_with_a_retired_status_as_the_same_person() {
        let probe = r#"[{"content":"","properties":{"person":{"first_name":"Ada","auth_status":"bound"}},"node_type":"person","lifecycle_status":"active","version":5,"modified_at":"2027-01-15T08:00:10+00:00","is_deleted":false,"relationships":[]}]"#;
        let (base, _seen) = crate::push::test_server::spawn(merge_cloud(probe.to_string())).await;
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let local_props = json!({"person": {"first_name": "Ada"}});
        state.lock().await.record_synced_content(
            "n1",
            crate::merge::content_fingerprint("person", "", &local_props, "active"),
            1,
        );
        let person_push = || {
            let mut push = merge_push("", "parent-a", "2027-02-01T00:00:00+00:00");
            push.row = json!({ "id": "n1", "node_type": "person", "content": "",
                               "properties": {"person": {"first_name": "Ada"}},
                               "lifecycle_status": "active", "version": 2 });
            push
        };
        let push = person_push();
        let c = consumer_with_push(&base, person_push(), None, Some(state));
        let cloud = CloudNodeProbe {
            body: None,
            version: 5,
            modified_at: ts(CLOUD_T),
            is_deleted: false,
            parent_id: None,
            parent_edge_created_at: None,
            parent_edge_moved_at: None,
            parent_edge_sync_seq: None,
        };

        let verdict = c.content_merge("n1", &push, &cloud).await;

        assert_eq!(verdict, Some(ContentMerge::Same));
    }

    /// The same, through the outbox drain (a delete made offline, sent later).
    #[tokio::test]
    async fn drained_delete_over_an_unseen_edit_saves_its_text() {
        let (base, _seen) = crate::push::test_server::spawn(scripted(
            tombstoned_row(4, "edited elsewhere"),
            "[]",
            (201, ""),
        ))
        .await;
        let (h, _local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = state_with_base(sdir.path(), Some("as synced")).await;
        state.lock().await.mark_pending_delete("n1");
        let c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));

        c.drain_pending_deletes().await;

        assert!(state.lock().await.pending_deletes().is_empty());
        let rows = journaled(&h);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].losing_content.as_deref(), Some("edited elsewhere"));
    }

    /// Nothing is saved when the delete removed nothing this device lacked: the row is
    /// held as synced at the synced version (a plain delete, or a delete after seeing
    /// the edit), the version moved without the text changing (a peer's move), or there
    /// is no base to compare with.
    #[tokio::test]
    async fn delete_of_a_row_held_as_synced_saves_nothing() {
        for (label, patch, base_text) in [
            (
                "plain delete",
                tombstoned_row(3, "as synced"),
                Some("as synced"),
            ),
            (
                "seen edit",
                tombstoned_row(3, "edited elsewhere"),
                Some("edited elsewhere"),
            ),
            (
                "not past the synced version",
                tombstoned_row(3, "other text"),
                Some("as synced"),
            ),
            (
                "peer move",
                tombstoned_row(4, "as synced"),
                Some("as synced"),
            ),
            ("never synced", tombstoned_row(4, "edited elsewhere"), None),
        ] {
            let (base, _seen) =
                crate::push::test_server::spawn(scripted(patch, "[]", (201, ""))).await;
            let (h, _local, _dir) = handling(true);
            let sdir = tempfile::tempdir().unwrap();
            let state = state_with_base(sdir.path(), base_text).await;
            let c = consumer_with(&base, None, Some(h.clone()), Some(state));
            c.handle_node_delete("n1".into(), "text", None)
                .await
                .unwrap();
            assert!(journaled(&h).is_empty(), "{label}: {:?}", journaled(&h));
        }
    }

    /// The RLS branch needs a real local edit past the OCC base: a snapshot that is
    /// not ahead of the recorded sync has nothing to lose, so nothing is journaled
    /// and the local node is left alone.
    #[tokio::test]
    async fn zero_row_update_without_a_local_edit_past_base_is_not_a_refusal() {
        let (base, _seen) =
            crate::push::test_server::spawn(scripted("[]", PROBE_V5_AT_BASE, (201, ""))).await;
        let (h, local, _dir) = handling(true);
        // version 1 == base 1: the snapshot carries no edit past the sync point.
        let c = consumer_with(
            &base,
            pushnode("n1", Some(1), 1, CLOUD_T),
            Some(h.clone()),
            None,
        );

        c.handle_node_upsert("n1".into(), None).await.unwrap();

        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// `42501` without a row-level-security message ("permission denied for ...": a
    /// missed GRANT, a schema not exposed yet) is a deployment fault, never a reason
    /// to drop the local node, however often it repeats.
    #[tokio::test]
    async fn plain_permission_denied_never_drops_the_node() {
        let (base, _seen) = crate::push::test_server::spawn(scripted(
            "[]",
            "[]",
            (
                403,
                r#"{"code":"42501","message":"permission denied for function insert_node_with_member_of"}"#,
            ),
        ))
        .await;
        let (h, local, _dir) = handling(true);
        let c = consumer_with(
            &base,
            pushnode("n1", None, 1, CLOUD_T),
            Some(h.clone()),
            None,
        );
        for _ in 0..3 {
            c.handle_node_upsert("n1".into(), None).await.unwrap();
        }
        assert!(journaled(&h).is_empty());
        assert!(local.calls().is_empty());
    }

    /// A write the database refuses raises the signal the session owner answers with a
    /// workspace status check; an accepted write raises nothing.
    #[tokio::test]
    async fn a_refused_insert_raises_the_status_signal_and_an_accepted_one_does_not() {
        use crate::push::test_server;

        let fetch = |id: String| -> GateFut {
            Box::pin(async move {
                Ok(Some(PushNode {
                    row: json!({ "id": id, "node_type": "text", "content": "x", "version": 1 }),
                    expected_cloud_version: None,
                    collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                    version: 1,
                    local_modified_at: Utc::now(),
                    local_parent_id: LocalParent::Root,
                    local_parent_order: None,
                    local_parent_edge_modified_at: None,
                }))
            })
        };

        // Refused: row-level security rejects the insert.
        let refused: Arc<test_server::Script> = Arc::new(|_nth, _path: &str| {
            (
                403,
                r#"{"code":"42501","message":"row-level security"}"#.to_string(),
            )
        });
        let (base, _seen) = test_server::spawn(refused).await;
        let signal = Arc::new(Notify::new());
        let consumer = test_consumer_with_signal(&base, fetch, None, None, Some(signal.clone()));
        consumer
            .handle_node_upsert("n-refused".into(), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), signal.notified())
            .await
            .expect("a refused insert must raise the signal");

        // Accepted: nothing is raised.
        let accepted: Arc<test_server::Script> =
            Arc::new(|_nth, _path: &str| (201, r#"[{"version":1}]"#.to_string()));
        let (base, _seen) = test_server::spawn(accepted).await;
        let signal = Arc::new(Notify::new());
        let consumer = test_consumer_with_signal(&base, fetch, None, None, Some(signal.clone()));
        consumer
            .handle_node_upsert("n-ok".into(), None)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), signal.notified())
                .await
                .is_err(),
            "an accepted write raises nothing"
        );
    }

    // ── A change the live push could not send tells the sweep to retry (#741) ─────

    /// A delete the cloud did not take is parked in the outbox; nothing else would drain it
    /// without a create, so the failure asks the sweep for a retry pass.
    #[tokio::test]
    async fn a_failed_live_delete_raises_the_push_failed_signal() {
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_nth, _path| (503, "upstream unavailable".to_string()));
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let signal = Arc::new(Notify::new());
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.push_failed = Some(signal.clone());
        consumer
            .handle_node_delete("n-del".to_string(), "text", None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), signal.notified())
            .await
            .expect("a parked delete must ask for a retry pass");
    }

    /// An edit withheld by the lost-conflict debounce asks the sweep for a retry pass, so
    /// it is not left unsent once the window closes.
    #[tokio::test]
    async fn a_debounced_edit_raises_the_push_failed_signal() {
        let signal = Arc::new(Notify::new());
        let mut consumer = test_consumer_with_state(
            "http://127.0.0.1:1",
            no_fetch as fn(String) -> GateFut,
            None,
        );
        consumer.push_failed = Some(signal.clone());
        consumer.lost_lww_debounce.note_loss("lost-note").await;
        consumer
            .handle_node_upsert("lost-note".to_string(), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), signal.notified())
            .await
            .expect("a debounced edit must ask for a retry pass");
    }

    fn fetch_new_node(id: String) -> GateFut {
        Box::pin(async move {
            Ok(Some(PushNode {
                row: json!({ "id": id, "node_type": "text", "content": "x", "version": 1 }),
                expected_cloud_version: None,
                collection_id: Some("c0000000-0000-0000-0000-000000000001".into()),
                version: 1,
                local_modified_at: Utc::now(),
                local_parent_id: LocalParent::Root,
                local_parent_order: None,
                local_parent_edge_modified_at: None,
            }))
        })
    }

    /// Run the consumer's real loop over one event against a scripted cloud and report
    /// whether it raised the push-failed signal within a short window.
    async fn run_loop_raises_push_failed(status: u16, body: &'static str) -> bool {
        use crate::push::test_server;
        let script: Arc<test_server::Script> =
            Arc::new(move |_nth, _path: &str| (status, body.to_string()));
        let (base, _seen) = test_server::spawn(script).await;
        let (event_tx, event_rx) = broadcast::channel::<EventEnvelope>(8);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let signal = Arc::new(Notify::new());
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: event_rx,
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            writer: PostgrestWriter::new(
                crate::push::postgrest::PostgrestConfig::new(&base, "anon", "tenant_test")
                    .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                        crate::typed_wire::REQUIRED_LEVEL,
                    )),
                Arc::new(EchoGuard::new()),
            ),
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: fetch_new_node as fn(String) -> GateFut,
            cancel: cancel.clone(),
            sync_state: None,
            conflicts: None,
            rls_rejection: None,
            push_failed: Some(signal.clone()),
            built_in_gate: BuiltInGate::default(),
        });
        let handle = tokio::spawn(consumer.run());
        event_tx.send(env_upsert("n-fail")).unwrap();
        let raised = tokio::time::timeout(Duration::from_millis(700), signal.notified())
            .await
            .is_ok();
        cancel.cancel();
        let _ = handle.await;
        raised
    }

    #[tokio::test]
    async fn a_5xx_on_a_live_push_raises_the_push_failed_signal() {
        assert!(run_loop_raises_push_failed(503, "{}").await);
    }

    #[tokio::test]
    async fn an_access_refusal_on_a_live_push_does_not_raise_the_push_failed_signal() {
        assert!(
            !run_loop_raises_push_failed(
                403,
                r#"{"code":"42501","message":"not authorized","hint":"access_refused"}"#
            )
            .await
        );
    }

    #[tokio::test]
    async fn an_insert_deferred_to_the_sweep_raises_the_push_failed_signal() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_nth, _path: &str| {
            (
                409,
                r#"{"code":"23505","message":"duplicate key value violates unique constraint"}"#
                    .to_string(),
            )
        });
        let (base, _seen) = test_server::spawn(script).await;
        let signal = Arc::new(Notify::new());
        let mut consumer = test_consumer(&base, fetch_new_node as fn(String) -> GateFut);
        consumer.push_failed = Some(signal.clone());
        consumer
            .handle_node_upsert("n-dup".into(), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), signal.notified())
            .await
            .expect("only the sweep reconciles an already-present row, so it is asked to run");
    }

    // ── AI chats never leave the device unless chat sync is on (ADR-085 §3) ──────

    /// A stand-in cloud that counts connections, so "no bytes left" is observable.
    async fn counting_cloud() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let counter = connections.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                drop(socket);
            }
        });
        (format!("http://{addr}"), connections)
    }

    /// A running live consumer over `gate`, and the bus to drive it with.
    fn chat_consumer(
        base_url: &str,
        gate: crate::chat_policy::ChatGate,
    ) -> (
        broadcast::Sender<EventEnvelope>,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ) {
        gated_consumer(base_url, gate, BuiltInGate::default())
    }

    /// A running live consumer over both gates, and the bus to drive it with.
    fn gated_consumer(
        base_url: &str,
        gate: crate::chat_policy::ChatGate,
        built_in_gate: BuiltInGate,
    ) -> (
        broadcast::Sender<EventEnvelope>,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ) {
        let (event_tx, event_rx) = broadcast::channel::<EventEnvelope>(32);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(base_url, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                    crate::typed_wire::REQUIRED_LEVEL,
                )),
            Arc::new(EchoGuard::new()),
        )
        .with_chat_gate(gate);
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: event_rx,
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            writer,
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: gate_fetch as fn(String) -> GateFut,
            cancel: cancel.clone(),
            sync_state: None,
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate,
        });
        (event_tx, cancel, tokio::spawn(consumer.run()))
    }

    fn chat_events() -> Vec<EventEnvelope> {
        use nodespace_core::Node;
        let chat = Node::new_with_id(
            "chat-1".into(),
            "ai-chat-pty".into(),
            "Private".into(),
            json!({}),
        );
        vec![
            env_of(DomainEvent::NodeCreated {
                node_id: "chat-1".into(),
                node_type: "ai-chat-native".into(),
            }),
            env_of(DomainEvent::NodeUpdated {
                node_id: "chat-1".into(),
                node_type: "ai-chat-pty".into(),
                node: chat,
                changed_properties: vec![],
            }),
            env_of(DomainEvent::NodeCreated {
                node_id: "msg-1".into(),
                node_type: "ai-chat-message".into(),
            }),
            env_of(DomainEvent::NodeDeleted {
                id: "chat-1".into(),
                node_type: "ai-chat-native".into(),
            }),
            // An edge from an ordinary page to the chat, and from the chat to its message.
            env_of(DomainEvent::RelationshipCreated {
                relationship: rel("e1", "page-1", "chat-1", "has_child"),
            }),
            env_of(DomainEvent::RelationshipUpdated {
                relationship: rel("e2", "chat-1", "msg-1", "has_child"),
            }),
            // The chat's membership of a collection.
            env_of(DomainEvent::RelationshipCreated {
                relationship: rel("e3", "chat-1", "collection-1", "member_of"),
            }),
            env_of(DomainEvent::RelationshipDeleted {
                id: "e1".into(),
                from_id: "page-1".into(),
                to_id: "chat-1".into(),
                relationship_type: "has_child".into(),
            }),
        ]
    }

    async fn settle(connections: &std::sync::atomic::AtomicUsize) -> usize {
        for _ in 0..200 {
            if connections.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        connections.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The consumer's own event filter, asked directly: every chat event is withheld
    /// (the writer behind it is not what this shows), an edge with a chat at either end
    /// too, and an ordinary node or edge is not.
    #[tokio::test]
    async fn the_live_event_filter_withholds_chat_events_and_passes_the_rest() {
        let consumer = test_consumer("http://127.0.0.1:1", gate_fetch as fn(String) -> GateFut);
        let events = chat_events();
        assert!(events.len() >= 8);
        for env in &events {
            assert!(
                consumer.withheld_by_chat_policy(&env.event).await,
                "a chat event must be withheld: {:?}",
                env.event
            );
        }
        for ordinary in [
            env_upsert("n-1"),
            env_delete("n-1"),
            env_of(DomainEvent::RelationshipCreated {
                relationship: rel("e", "n-1", "n-2", "has_child"),
            }),
            env_of(DomainEvent::RelationshipDeleted {
                id: "e".into(),
                from_id: "n-1".into(),
                to_id: "n-2".into(),
                relationship_type: "has_child".into(),
            }),
        ] {
            assert!(
                !consumer.withheld_by_chat_policy(&ordinary.event).await,
                "an ordinary event passes: {:?}",
                ordinary.event
            );
        }
    }

    /// With chat sync off, the live consumer sends nothing for a chat, its message, or
    /// any edge touching either: not on create, update, delete, or an edge change. The
    /// next ordinary event still goes out, so the silence is the policy's, not a
    /// stalled consumer's.
    #[tokio::test]
    async fn the_live_consumer_sends_nothing_for_a_chat_by_default() {
        let (base, connections) = counting_cloud().await;
        // The setting was never read: the fail-closed state.
        let (tx, cancel, handle) =
            chat_consumer(&base, crate::chat_policy::ChatGate::by_type_only());
        for ev in chat_events() {
            tx.send(ev).unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no bytes leave the device for a chat"
        );
        tx.send(env_upsert("n-ordinary")).unwrap();
        assert!(
            settle(&connections).await > 0,
            "an ordinary node is still pushed"
        );
        cancel.cancel();
        let _ = handle.await;
    }

    /// The same events, with chat sync switched on, are published: the setting is the
    /// only thing that held them back.
    #[tokio::test]
    async fn the_live_consumer_sends_a_chat_once_chat_sync_is_on() {
        let (base, connections) = counting_cloud().await;
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(setting.clone());
        let (tx, cancel, handle) = chat_consumer(&base, gate);
        // A local creation event: the consumer records the chat as created here and
        // admits it.
        tx.send(chat_events().remove(0)).unwrap();
        assert!(settle(&connections).await > 0, "the chat is pushed");
        assert!(setting.is_created_here("chat-1"), "recorded on creation");
        cancel.cancel();
        let _ = handle.await;
    }

    /// A chat's creation folded into its later update by the burst coalescing is still
    /// recorded as created here, so the chat is admitted to the wire.
    #[tokio::test]
    async fn a_coalesced_chat_creation_is_still_recorded_as_created_here() {
        let (base, connections) = counting_cloud().await;
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(setting.clone());
        let (tx, cancel, handle) = chat_consumer(&base, gate);
        // Both events are queued before the consumer first runs, so they drain as one
        // burst and only the update survives the coalescing.
        let mut events = chat_events();
        tx.send(events.remove(0)).unwrap();
        tx.send(events.remove(0)).unwrap();
        assert!(settle(&connections).await > 0, "the chat is pushed");
        assert!(setting.is_created_here("chat-1"), "recorded on creation");
        cancel.cancel();
        let _ = handle.await;
    }

    /// With chat sync on, a chat this database did not create stays on the device: an
    /// edit to a chat that came from the cloud is not pushed, and neither is a creation
    /// the sync service itself made (the pull applying the chat). A chat created by a
    /// local writer right after is still pushed, so the silence is the rule's.
    #[tokio::test]
    async fn on_does_not_push_a_chat_the_cloud_sent() {
        use nodespace_core::EventMetadata;
        let (base, connections) = counting_cloud().await;
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(setting.clone());
        let (tx, cancel, handle) = chat_consumer(&base, gate);
        // The pull creating a chat: the sync service's own origin tag.
        tx.send(EventEnvelope {
            event: DomainEvent::NodeCreated {
                node_id: "from-cloud".into(),
                node_type: "ai-chat-native".into(),
            },
            metadata: EventMetadata {
                source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                playbook_context: None,
            },
        })
        .unwrap();
        // A local edit of that chat afterwards.
        tx.send(env_of(DomainEvent::NodeUpdated {
            node_id: "from-cloud".into(),
            node_type: "ai-chat-native".into(),
            node: nodespace_core::Node::new_with_id(
                "from-cloud".into(),
                "ai-chat-native".into(),
                "edited".into(),
                json!({}),
            ),
            changed_properties: vec![],
        }))
        .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no bytes leave the device for a chat the cloud sent"
        );
        assert!(!setting.is_created_here("from-cloud"));
        // A chat created locally is admitted and pushed.
        tx.send(chat_events().remove(0)).unwrap();
        assert!(settle(&connections).await > 0, "a local chat is pushed");
        cancel.cancel();
        let _ = handle.await;
    }

    /// An explicit "off" and an unreadable value both hold a chat back, and a setting
    /// that is read as on and then off again stops the very next chat event.
    #[tokio::test]
    async fn off_and_unreadable_both_hold_a_chat_back() {
        let (base, connections) = counting_cloud().await;
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(false));
        let gate = crate::chat_policy::ChatGate::by_type_only().with_setting(setting.clone());
        let (tx, cancel, handle) = chat_consumer(&base, gate);
        tx.send(chat_events().remove(0)).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "off"
        );
        setting.set_unreadable();
        tx.send(chat_events().remove(0)).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "unreadable"
        );
        cancel.cancel();
        let _ = handle.await;
    }

    /// A node filed under a chat follows it: its own create, update and delete events,
    /// and an edge between it and the chat's other content, stay on the device.
    #[tokio::test]
    async fn a_node_under_a_chat_is_held_back_with_it() {
        use crate::chat_policy::test_support::{
            local_store, put, CHAT, CHAT_NOTE, PAGE, PAGE_NOTE,
        };
        let (_dir, ns) = local_store().await;
        put(&ns, CHAT, "ai-chat-native", "Private plans", None).await;
        put(&ns, CHAT_NOTE, "text", "filed under the chat", Some(CHAT)).await;
        put(&ns, PAGE, "text", "A page", None).await;
        put(&ns, PAGE_NOTE, "text", "under a page", Some(PAGE)).await;
        let (base, connections) = counting_cloud().await;
        let gate =
            crate::chat_policy::ChatGate::new(crate::chat_policy::ChatSyncSetting::unknown(), ns);
        let (tx, cancel, handle) = chat_consumer(&base, gate);
        tx.send(env_upsert(CHAT_NOTE)).unwrap();
        tx.send(env_of(DomainEvent::RelationshipCreated {
            relationship: rel("e9", CHAT, CHAT_NOTE, "has_child"),
        }))
        .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a node under a chat stays on the device"
        );
        // The same shape under an ordinary page goes out.
        tx.send(env_upsert(PAGE_NOTE)).unwrap();
        assert!(
            settle(&connections).await > 0,
            "a note under a page still syncs"
        );
        cancel.cancel();
        let _ = handle.await;
    }
    // ── Core's built-in items never leave the device (ADR-037) ───────────────────

    /// Editing a seeded item, the text filed under it, deleting it, or relating a
    /// person's own node to it raises live events that send nothing; the person's own
    /// node still goes out right after, so the silence is the policy's.
    #[tokio::test]
    async fn the_live_consumer_sends_nothing_for_a_built_in_item() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::chat_policy::test_support::local_store;
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "tool-native", "a native tool", None, device_only()).await;
        let child = put(&ns, "text", "unrelated", None, json!({})).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let (base, connections) = counting_cloud().await;
        let (tx, cancel, handle) = gated_consumer(
            &base,
            crate::chat_policy::ChatGate::by_type_only(),
            BuiltInGate::new(ns),
        );
        for ev in [
            env_upsert(&root),
            env_upsert(&format!("node:{root}")),
            env_of(DomainEvent::RelationshipCreated {
                relationship: rel("e1", &own, &root, "extends"),
            }),
            env_of(DomainEvent::RelationshipUpdated {
                relationship: rel("e2", &root, &child, "has_child"),
            }),
            env_of(DomainEvent::RelationshipDeleted {
                id: "e1".into(),
                from_id: own.clone(),
                to_id: root.clone(),
                relationship_type: "extends".into(),
            }),
            env_delete(&root),
        ] {
            tx.send(ev).unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no bytes leave the device for a built-in item"
        );
        tx.send(env_upsert(&own)).unwrap();
        assert!(
            settle(&connections).await > 0,
            "the person's own node still syncs"
        );
        cancel.cancel();
        let _ = handle.await;
    }

    // ── A delete withheld because the store was unreadable is queued and retried ──

    /// A delete the cloud itself raised (an echo) is never queued, whatever the store says.
    #[tokio::test]
    async fn an_echoed_delete_is_not_queued_when_the_store_is_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(tombstone_script("n-1"), dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.built_in_gate = BuiltInGate::with_unreadable_store();
        let mut ev = env_delete("n-1");
        ev.metadata.source_client_id = Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string());
        consumer.handle_event(ev).await.unwrap();
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(seen.lock().unwrap().is_empty());
    }

    /// A delete the chat policy cannot classify is the chat design's call (never queued: a
    /// retry could not tell a chat from an ordinary node), whatever the built-in gate says.
    #[tokio::test]
    async fn an_unclassifiable_chat_delete_is_not_queued_by_the_built_in_path() {
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(tombstone_script("n-1"), dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.built_in_gate = BuiltInGate::with_unreadable_store();
        consumer.writer = consumer.writer.clone().with_chat_gate(
            crate::chat_policy::ChatGate::with_unreadable_store(
                crate::chat_policy::ChatSyncSetting::unknown(),
            ),
        );
        consumer.handle_event(env_delete("n-1")).await.unwrap();
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(seen.lock().unwrap().is_empty());
    }

    /// A script that tombstones `id` and refuses everything else.
    fn tombstone_script(id: &str) -> Arc<crate::push::test_server::Script> {
        let prefix = format!("/rest/v1/nodes?id=eq.{id}");
        Arc::new(move |_, path| {
            if path.starts_with(&prefix) {
                (200, r#"[{"id":"x","version":4}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    /// The person's own node is deleted while the local store cannot be read: nothing
    /// is sent then, the delete is parked in the outbox, and once the store answers the
    /// drain sends it exactly once.
    #[tokio::test]
    async fn an_own_nodes_delete_withheld_for_an_unreadable_store_is_queued_and_sent_later() {
        use crate::built_in_policy::test_support::put;
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        // The person deleted it: the delete event is what the consumer sees next.
        let version = ns.get_node(&own).await.unwrap().unwrap().version;
        ns.delete_node(&own, version).await.unwrap();
        let (gate, readable) = BuiltInGate::with_switchable_store(ns);
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(tombstone_script(&own), dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.built_in_gate = gate.clone();
        consumer.writer = consumer.writer.clone().with_built_in_gate(gate);

        readable.store(false, std::sync::atomic::Ordering::SeqCst);
        consumer.handle_event(env_delete(&own)).await.unwrap();
        assert!(seen.lock().unwrap().is_empty(), "nothing is sent blind");
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            std::slice::from_ref(&own)
        );
        // Still unreadable: the drain keeps it and sends nothing.
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            0
        );
        assert_eq!(state.lock().await.pending_deletes().len(), 1);

        readable.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            1
        );
        assert!(state.lock().await.pending_deletes().is_empty());
        assert_eq!(seen.lock().unwrap().len(), 1, "sent exactly once");
    }

    /// The same queued delete, when the node is still there and turns out to be built in,
    /// leaves the outbox unsent. (If the node is already gone locally and was never seen
    /// as built in, the delete is sent; the cloud holds no such row, so it is a no-op.)
    #[tokio::test]
    async fn a_queued_delete_of_a_built_in_item_is_dropped_unsent() {
        use crate::built_in_policy::test_support::{put, seed};
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded", None, seed()).await;
        let (gate, readable) = BuiltInGate::with_switchable_store(ns);
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(tombstone_script(&root), dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.built_in_gate = gate.clone();
        consumer.writer = consumer.writer.clone().with_built_in_gate(gate);

        readable.store(false, std::sync::atomic::Ordering::SeqCst);
        consumer.handle_event(env_delete(&root)).await.unwrap();
        assert_eq!(state.lock().await.pending_deletes().len(), 1);
        readable.store(true, std::sync::atomic::Ordering::SeqCst);
        retry_pending_deletes(&consumer.writer, "jwt", &state).await;
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(
            seen.lock().unwrap().is_empty(),
            "a built-in delete is never sent"
        );
    }

    /// A local store that cannot be read withholds rather than guesses.
    #[tokio::test]
    async fn the_live_consumer_withholds_when_the_store_cannot_be_read() {
        let (base, connections) = counting_cloud().await;
        let (tx, cancel, handle) = gated_consumer(
            &base,
            crate::chat_policy::ChatGate::by_type_only(),
            BuiltInGate::with_unreadable_store(),
        );
        tx.send(env_upsert("n-1")).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 0);
        cancel.cancel();
        let _ = handle.await;
    }

    // ── A note re-created under the id of an owed delete ─────────────────────────

    /// A cloud that answers every node delete with a tombstone, and records the requests.
    fn any_delete_script() -> Arc<crate::push::test_server::Script> {
        Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.") {
                (200, r#"[{"id":"x","version":4}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        })
    }

    /// The drain leaves an owed delete unsent for a note that exists locally again, and
    /// still sends the one for a note that is gone.
    #[tokio::test]
    async fn the_drain_drops_an_owed_delete_for_a_note_that_exists_again() {
        use crate::built_in_policy::test_support::put;
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let back = put(&ns, "text", "new note", None, json!({})).await;
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(any_delete_script(), dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.writer = consumer
            .writer
            .clone()
            .with_built_in_gate(BuiltInGate::new(ns));
        {
            let mut st = state.lock().await;
            st.mark_pending_delete(&back);
            st.mark_pending_delete("gone-1");
        }

        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            2
        );

        assert!(state.lock().await.pending_deletes().is_empty());
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen.len(),
            1,
            "only the gone note's delete is sent: {seen:?}"
        );
        assert!(seen[0].contains("gone-1"), "{seen:?}");
    }

    /// The record of what the cloud holds loses a note when the cloud has settled its
    /// delete, and keeps the one whose owed delete was dropped because the note is back.
    #[tokio::test]
    async fn the_drain_forgets_a_settled_delete_but_keeps_a_note_that_exists_again() {
        use crate::built_in_policy::test_support::put;
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let back = put(&ns, "text", "new note", None, json!({})).await;
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen, state, _path) = delete_harness(any_delete_script(), dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.writer = consumer
            .writer
            .clone()
            .with_built_in_gate(BuiltInGate::new(ns));
        {
            let mut st = state.lock().await;
            st.record_synced_id(&back);
            st.record_synced_id("gone-1");
            st.mark_pending_delete(&back);
            st.mark_pending_delete("gone-1");
        }

        retry_pending_deletes(&consumer.writer, "jwt", &state).await;

        let st = state.lock().await;
        assert!(
            !st.has_synced_id("gone-1"),
            "the settled delete leaves the record"
        );
        assert!(
            st.has_synced_id(&back),
            "a note that exists again stays recorded"
        );
    }

    /// A delete the push consumer sends, and a removal the pull made, both take the note
    /// out of the record: its absence is not a delete this device lost. A delete that could
    /// not be sent is owed through the outbox and keeps its record.
    #[tokio::test]
    async fn a_delete_settled_or_made_by_the_pull_leaves_the_record_and_a_failed_one_keeps_it() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            if path.contains("down-1") {
                (503, "{}".to_string())
            } else {
                (200, r#"[{"id":"x","version":4}]"#.to_string())
            }
        });
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        {
            let mut st = state.lock().await;
            for id in ["sent-1", "pulled-1", "down-1"] {
                st.record_synced_id(id);
            }
        }

        consumer.handle_event(env_delete("sent-1")).await.unwrap();
        consumer
            .handle_event(EventEnvelope {
                event: DomainEvent::NodeDeleted {
                    id: "pulled-1".to_string(),
                    node_type: "text".to_string(),
                },
                metadata: nodespace_core::EventMetadata {
                    source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                    playbook_context: None,
                },
            })
            .await
            .unwrap();
        consumer.handle_event(env_delete("down-1")).await.unwrap();

        let st = state.lock().await;
        assert!(!st.has_synced_id("sent-1"), "a delete the cloud took");
        assert!(!st.has_synced_id("pulled-1"), "a removal the pull made");
        assert!(
            st.has_synced_id("down-1"),
            "a delete that could not be sent"
        );
        assert_eq!(st.pending_deletes(), ["down-1"]);
    }

    /// A delete the cloud answered with no row (already absent, or refused) is settled too:
    /// the note leaves the record. A cloud that takes none of them is the "absent" case.
    #[tokio::test]
    async fn a_delete_that_found_no_row_leaves_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        state.lock().await.record_synced_id("absent-1");

        consumer
            .handle_node_delete("absent-1".to_string(), "text", None)
            .await
            .unwrap();

        assert!(!state.lock().await.has_synced_id("absent-1"));
    }

    /// A chat's delete is never sent while chat sync is off, and a built-in item's never
    /// is: both are settled without a request, so neither stays in the record.
    #[tokio::test]
    async fn a_withheld_delete_leaves_the_record() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let built_in = put(&ns, "tool-native", "seeded", None, device_only()).await;
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, path| (500, format!("unexpected request: {path}")));
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.writer = consumer
            .writer
            .clone()
            .with_built_in_gate(BuiltInGate::new(ns));
        consumer.writer.chat_gate().note_chat("chat-1");
        {
            let mut st = state.lock().await;
            st.record_synced_id("chat-1");
            st.record_synced_id(&built_in);
        }

        consumer
            .handle_node_delete("chat-1".to_string(), "text", None)
            .await
            .unwrap();
        consumer
            .handle_node_delete(built_in.clone(), "text", None)
            .await
            .unwrap();

        let st = state.lock().await;
        assert!(!st.has_synced_id("chat-1"), "a chat's withheld delete");
        assert!(
            !st.has_synced_id(&built_in),
            "a built-in item's withheld delete"
        );
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// The outbox drain settles a chat entry it never sends like any other: the chat
    /// leaves the record along with the outbox. A built-in item still in the store is not
    /// a settled delete (the entry is dropped because the note is here), so it stays recorded.
    #[tokio::test]
    async fn the_drain_forgets_a_chat_entry_it_never_sends_and_keeps_a_note_that_is_here() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let built_in = put(&ns, "tool-native", "seeded", None, device_only()).await;
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, path| (500, format!("unexpected request: {path}")));
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.writer = consumer
            .writer
            .clone()
            .with_built_in_gate(BuiltInGate::new(ns));
        consumer.writer.chat_gate().note_chat("chat-1");
        {
            let mut st = state.lock().await;
            for id in ["chat-1", built_in.as_str()] {
                st.record_synced_id(id);
                st.mark_pending_delete(id);
            }
        }

        retry_pending_deletes(&consumer.writer, "jwt", &state).await;

        let st = state.lock().await;
        assert!(st.pending_deletes().is_empty());
        assert!(!st.has_synced_id("chat-1"), "a chat's entry, never sent");
        assert!(st.has_synced_id(&built_in), "a note that is still here");
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// A chat the state pinned is still withheld after a restart, when the note is gone and
    /// chat sync is off: its entry (parked by the recovery) is never sent, and it leaves the
    /// record. This is what keeps a recorded chat from being read as a delete owed.
    #[tokio::test]
    async fn a_pinned_chat_that_is_gone_is_never_sent_by_the_recovery_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.json");
        {
            let mut st = SyncStateManager::load(path.clone()).unwrap();
            let gate =
                crate::chat_policy::ChatGate::by_type_only().with_setting(st.chat_sync_setting());
            gate.note_chat("chat-1");
            st.record_synced_id("chat-1");
            st.save().unwrap();
        }
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, path| (500, format!("unexpected request: {path}")));
        let (base, seen) = crate::push::test_server::spawn(script).await;
        let state = Arc::new(Mutex::new(SyncStateManager::load(path).unwrap()));
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        let gate = crate::chat_policy::ChatGate::by_type_only()
            .with_setting(state.lock().await.chat_sync_setting());
        consumer.writer = consumer.writer.clone().with_chat_gate(gate);
        {
            let mut st = state.lock().await;
            st.begin_db_stamp(None, "stamp-1");
            st.commit_db_stamp();
            st.set_lost_delete_confirm_after(std::time::Duration::ZERO);
        }

        let present = HashSet::new();
        let t0 = std::time::Instant::now();
        park_lost_deletes(&consumer.writer, &state, &present, t0).await;
        let parked = park_lost_deletes(&consumer.writer, &state, &present, t0).await;
        assert_eq!(parked.parked, 1, "the recovery parks it for the drain");
        retry_pending_deletes(&consumer.writer, "jwt", &state).await;

        let st = state.lock().await;
        assert!(st.pending_deletes().is_empty());
        assert!(!st.has_synced_id("chat-1"));
        assert!(
            seen.lock().unwrap().is_empty(),
            "a chat's delete is never sent"
        );
    }

    /// The lost-delete recovery and the drain read the local store the same way. Core's
    /// listing leaves out a comment and a date container (a date exists whether or not its
    /// row was written), while the drain's per-note check finds both: a recovery that took
    /// the listing for every note the store holds parked their deletes on every pass, the
    /// drain dropped them unsent as existing, and the next pass parked them again, so the
    /// sweep never settled. Neither is parked now, the pass asks for no retry, and the
    /// delete of a note really deleted here is still parked and sent.
    #[tokio::test]
    async fn notes_the_listing_leaves_out_are_never_parked_as_lost_and_a_real_delete_still_goes() {
        use crate::built_in_policy::test_support::put;
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let target = put(&ns, "text", "a note", None, json!({})).await;
        let comment = ns.create_comment(&target, "a comment", None).await.unwrap();
        let date = "2026-12-15".to_string();
        let deleted = put(&ns, "text", "deleted here", None, json!({})).await;
        let version = ns.get_node(&deleted).await.unwrap().unwrap().version;
        ns.delete_node(&deleted, version).await.unwrap();

        let deleted_path = format!("/rest/v1/nodes?id=eq.{deleted}");
        let reply = format!(r#"[{{"id":"{deleted}","version":2}}]"#);
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_, path| {
            if path.starts_with(&deleted_path) {
                (200, reply.clone())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(script, dir.path()).await;
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(&base, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                    crate::typed_wire::REQUIRED_LEVEL,
                )),
            Arc::new(EchoGuard::new()),
        )
        .with_built_in_gate(BuiltInGate::new(ns.clone()));
        {
            let mut st = state.lock().await;
            for id in [&target, &comment, &date, &deleted] {
                st.record_synced_id(id);
            }
            st.begin_db_stamp(None, "stamp-1");
            st.commit_db_stamp();
            st.set_lost_delete_confirm_after(std::time::Duration::ZERO);
        }
        let listed: HashSet<String> = ns
            .query_nodes(crate::built_in_policy::every_local_node())
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert!(listed.contains(&target));
        assert!(
            !listed.contains(&comment) && !listed.contains(&date),
            "the listing leaves both out, as core's does"
        );

        let t0 = std::time::Instant::now();
        park_lost_deletes(&writer, &state, &listed, t0).await;
        let parked = park_lost_deletes(&writer, &state, &listed, t0).await;
        assert_eq!(parked.parked, 1, "only the note deleted here is owed");
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec![deleted.clone()]
        );
        retry_pending_deletes(&writer, "jwt", &state).await;
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "the real delete is sent, nothing else: {:?}",
            seen.lock().unwrap()
        );

        // Settled: the next passes park nothing and want no retry.
        for _ in 0..2 {
            let again = park_lost_deletes(&writer, &state, &listed, t0).await;
            assert_eq!(again, LostDeletesParked::default());
        }
        let st = state.lock().await;
        assert!(st.pending_deletes().is_empty());
        assert!(
            !st.has_synced_id(&deleted),
            "the delivered delete leaves the record"
        );
        for id in [&target, &comment, &date] {
            assert!(st.has_synced_id(id), "{id} is still a note the cloud holds");
        }
    }

    /// A store that cannot be read parks nothing: a note it could not look up is not
    /// guessed to be deleted. The pass asks to run again.
    #[tokio::test]
    async fn an_unreadable_store_parks_no_lost_delete() {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        {
            let mut st = state.lock().await;
            st.record_synced_id("gone-or-not");
            st.begin_db_stamp(None, "stamp-1");
            st.commit_db_stamp();
            st.set_lost_delete_confirm_after(std::time::Duration::ZERO);
        }
        let writer = writer_at("http://127.0.0.1:9")
            .with_built_in_gate(BuiltInGate::with_unreadable_store());
        let t0 = std::time::Instant::now();
        for _ in 0..2 {
            let pass = park_lost_deletes(&writer, &state, &HashSet::new(), t0).await;
            assert_eq!(
                pass,
                LostDeletesParked {
                    parked: 0,
                    again: true
                }
            );
        }
        assert!(state.lock().await.pending_deletes().is_empty());
    }

    /// A delete event may carry the `node:` form of the id; the record holds bare ids.
    #[tokio::test]
    async fn a_prefixed_id_on_a_delete_event_forgets_the_bare_recorded_id() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        state.lock().await.record_synced_id("pulled-9");

        consumer
            .handle_event(EventEnvelope {
                event: DomainEvent::NodeDeleted {
                    id: "node:pulled-9".to_string(),
                    node_type: "text".to_string(),
                },
                metadata: nodespace_core::EventMetadata {
                    source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                    playbook_context: None,
                },
            })
            .await
            .unwrap();

        assert!(!state.lock().await.has_synced_id("pulled-9"));
    }

    /// The consumer counts an event as pending until it has finished handling it, in the
    /// count the lost-delete recovery reads: while a push is stuck on the network, the
    /// events behind it, and the one being handled, are all still pending.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_consumer_reports_events_pending_until_they_are_handled() {
        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Whatever happens below, the stand-in cloud's blocked thread is released when the
        // test ends, so a failed assertion fails the test instead of hanging it.
        struct Release(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Release {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let _release_on_exit = Release(release.clone());
        let gate = release.clone();
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_, _| {
            let _ = entered_tx.send(());
            while !gate.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            (200, r#"[{"id":"x","version":4}]"#.to_string())
        });
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        let pending = state.lock().await.intake_pending_handle();
        let handle = tokio::spawn(consumer.run());
        tx.send(env_delete("d-1")).unwrap();
        tx.send(env_delete("d-2")).unwrap();
        // The first delete is in flight at the cloud: both events are still pending.
        tokio::task::spawn_blocking(move || {
            entered_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        })
        .await
        .unwrap();
        assert!(
            pending.load(std::sync::atomic::Ordering::SeqCst) >= 1,
            "an event being handled is pending"
        );
        release.store(true, std::sync::atomic::Ordering::SeqCst);
        for _ in 0..200 {
            if pending.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(pending.load(std::sync::atomic::Ordering::SeqCst), 0);
        cancel.cancel();
        let _ = handle.await;
    }

    /// A consumer cancelled in the middle of a burst counts that burst out together with
    /// the events it hands over: the count the lost-delete recovery waits on must not stay
    /// above zero once the consumer has stopped, or the recovery reads it as busy until
    /// the next consumer starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_consumer_cancelled_mid_burst_leaves_no_event_counted_as_pending() {
        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<&'static str>();
        let first_gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let second_gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct Release(Vec<Arc<std::sync::atomic::AtomicBool>>);
        impl Drop for Release {
            fn drop(&mut self) {
                for g in &self.0 {
                    g.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
        }
        let _release_on_exit = Release(vec![first_gate.clone(), second_gate.clone()]);
        let (g1, g2) = (first_gate.clone(), second_gate.clone());
        // The first burst is the delete of d-0 alone; the second is d-1 and d-2, and the
        // consumer is cancelled while d-1 is in flight.
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_, path| {
            let (name, gate) = if path.contains("d-0") {
                ("d-0", Some(g1.clone()))
            } else if path.contains("d-1") {
                ("d-1", Some(g2.clone()))
            } else {
                ("other", None)
            };
            if let Some(gate) = gate {
                let _ = entered_tx.send(name);
                while !gate.load(std::sync::atomic::Ordering::SeqCst) {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
            (200, r#"[{"id":"x","version":4}]"#.to_string())
        });
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        let pending = state.lock().await.intake_pending_handle();
        let handle = tokio::spawn(consumer.run());

        let wait_for = |want: &'static str| {
            let entered = entered_rx.recv_timeout(std::time::Duration::from_secs(20));
            assert_eq!(entered, Ok(want));
        };
        tx.send(env_delete("d-0")).unwrap();
        // d-0 is in flight at the cloud; d-1 and d-2 queue behind it, all three pending.
        tokio::task::block_in_place(|| wait_for("d-0"));
        tx.send(env_delete("d-1")).unwrap();
        tx.send(env_delete("d-2")).unwrap();
        for _ in 0..400 {
            if pending.load(std::sync::atomic::Ordering::SeqCst) == 3 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(pending.load(std::sync::atomic::Ordering::SeqCst), 3);

        // d-0 is done; the next burst (d-1 and d-2) starts and d-1 is in flight.
        first_gate.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::task::block_in_place(|| wait_for("d-1"));
        cancel.cancel();
        second_gate.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::timeout(std::time::Duration::from_secs(20), handle)
            .await
            .expect("the consumer stops")
            .unwrap();

        assert!(
            state
                .lock()
                .await
                .pending_deletes()
                .iter()
                .any(|id| id == "d-2"),
            "the cancel branch ran: the unhandled delete of d-2 is parked"
        );
        assert_eq!(
            pending.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "nothing is left counted as pending once the consumer has stopped"
        );
    }

    /// A consumer whose future is dropped while a push is in flight (its task aborted)
    /// counts the burst it was handling out: the count the lost-delete recovery waits on
    /// must not stay above zero for a consumer that no longer exists.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_consumer_dropped_mid_push_leaves_no_event_counted_as_pending() {
        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct Release(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Release {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let _release_on_exit = Release(gate.clone());
        let g = gate.clone();
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_, _| {
            let _ = entered_tx.send(());
            while !g.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            (200, r#"[{"id":"x","version":4}]"#.to_string())
        });
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let cancel = CancellationToken::new();
        let (tx, consumer) = consumer_with_queue(&base, state.clone(), cancel.clone());
        let pending = state.lock().await.intake_pending_handle();
        let handle = tokio::spawn(consumer.run());
        tx.send(env_delete("d-1")).unwrap();
        tokio::task::block_in_place(|| {
            entered_rx
                .recv_timeout(std::time::Duration::from_secs(20))
                .unwrap();
        });
        assert_eq!(pending.load(std::sync::atomic::Ordering::SeqCst), 1);

        handle.abort();
        let _ = handle.await;
        assert_eq!(
            pending.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the burst in flight is counted out when the consumer is dropped"
        );
    }

    /// An owed delete whose store cannot answer is neither dropped nor sent blind.
    #[tokio::test]
    async fn the_drain_keeps_an_owed_delete_when_the_store_cannot_say_if_the_note_exists() {
        use crate::built_in_policy::test_support::put;
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let back = put(&ns, "text", "new note", None, json!({})).await;
        let (gate, readable) = BuiltInGate::with_switchable_store(ns);
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(any_delete_script(), dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.writer = consumer.writer.clone().with_built_in_gate(gate);
        state.lock().await.mark_pending_delete(&back);

        readable.store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            0
        );
        assert_eq!(state.lock().await.pending_deletes().len(), 1);
        assert!(seen.lock().unwrap().is_empty(), "nothing is sent blind");

        readable.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            1
        );
        assert!(
            seen.lock().unwrap().is_empty(),
            "the note exists again: the delete is never sent"
        );
    }

    /// A create of the id by the person clears the owed delete; the same create applied
    /// by the pull (the sync service's origin tag) does not.
    #[tokio::test]
    async fn a_local_create_of_the_id_clears_the_owed_delete() {
        use nodespace_core::EventMetadata;
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, state_path) = delete_harness(any_delete_script(), dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        state.lock().await.mark_pending_delete("re-1");

        let from_pull = EventEnvelope {
            event: DomainEvent::NodeCreated {
                node_id: "re-1".into(),
                node_type: "text".into(),
            },
            metadata: EventMetadata {
                source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()),
                playbook_context: None,
            },
        };
        consumer.handle_event(from_pull).await.unwrap();
        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec!["re-1".to_string()],
            "only the person's own create clears the entry"
        );

        // The thing form of the id names the same note.
        consumer
            .handle_event(env_upsert("node:re-1"))
            .await
            .unwrap();
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(
            SyncStateManager::load(state_path)
                .unwrap()
                .pending_deletes()
                .is_empty(),
            "the cleared outbox is persisted"
        );
        assert!(seen.lock().unwrap().is_empty(), "no delete was sent");
    }

    /// A delete and the create that follows it in one burst: the delete that failed is
    /// parked by the burst itself and the create after it clears it again.
    #[tokio::test]
    async fn a_create_after_a_failed_delete_in_one_burst_clears_the_parked_delete() {
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, path| (503, format!("down: {path}")));
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.handle_event(env_delete("re-2")).await.unwrap();
        assert_eq!(state.lock().await.pending_deletes().len(), 1);

        consumer.handle_event(env_upsert("re-2")).await.unwrap();

        assert!(state.lock().await.pending_deletes().is_empty());
    }

    /// Through the running consumer: the create sits in the same burst the drain runs
    /// before, so the owed delete has to be cleared ahead of that drain. The writer has
    /// no store here, so only the create can tell the drain not to send it.
    #[tokio::test]
    async fn the_running_consumer_clears_the_owed_delete_before_it_drains() {
        let dir = tempfile::tempdir().unwrap();
        let (base, seen, state, _path) = delete_harness(any_delete_script(), dir.path()).await;
        state.lock().await.mark_pending_delete("re-3");
        let (event_tx, event_rx) = broadcast::channel::<EventEnvelope>(32);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let writer = PostgrestWriter::new(
            crate::push::postgrest::PostgrestConfig::new(&base, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(
                    crate::typed_wire::REQUIRED_LEVEL,
                )),
            Arc::new(EchoGuard::new()),
        );
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: event_rx,
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            writer,
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: no_fetch as fn(String) -> GateFut,
            cancel: cancel.clone(),
            sync_state: Some(state.clone()),
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::default(),
        });
        let handle = tokio::spawn(consumer.run());

        event_tx.send(env_upsert("re-3")).unwrap();
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            if state.lock().await.pending_deletes().is_empty() {
                break;
            }
        }
        // Give a (wrongly) sent delete time to arrive.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(
            seen.lock().unwrap().is_empty(),
            "the owed delete never reached the cloud: {:?}",
            seen.lock().unwrap()
        );
        cancel.cancel();
        let _ = handle.await;
    }

    /// A refused delete whose restore cannot be decided is parked again, unless the note
    /// exists locally by then: there is nothing missing to restore. The note is gone when
    /// the delete is sent and re-created while the restore's probe is still waiting.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_undecided_restore_does_not_park_a_delete_for_a_note_that_exists() {
        use crate::built_in_policy::test_support::put;
        use crate::chat_policy::test_support::local_store;
        use nodespace_core::{CreateNodeParams, InsertPositionOwned};
        let (_ldir, ns) = local_store().await;
        let n1 = put(&ns, "text", "the first note", None, json!({})).await;
        let version = ns.get_node(&n1).await.unwrap().unwrap().version;
        ns.delete_node(&n1, version).await.unwrap();
        assert!(ns.get_node(&n1).await.unwrap().is_none());
        // The delete reaching the cloud is the cue for the person to create the id again.
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let done_rx = std::sync::Mutex::new(done_rx);
        let (ns2, id2) = (ns.clone(), n1.clone());
        tokio::spawn(async move {
            sent_rx.recv().await;
            ns2.create_node_with_parent(CreateNodeParams {
                id: Some(id2),
                node_type: "text".to_string(),
                content: "re-created while the delete was in flight".to_string(),
                parent_id: None,
                position: InsertPositionOwned::End,
                properties: json!({}),
                lifecycle_status: None,
            })
            .await
            .expect("re-create the note");
            let _ = done_tx.send(());
        });
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_nth, path| {
            if path.contains("select=") {
                // The probe answers late, after the note has been created again: wait for
                // that write itself (bounded), not for a fixed time.
                tokio::task::block_in_place(|| {
                    let _ = done_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(std::time::Duration::from_secs(10));
                });
                (503, "still down".to_string())
            } else {
                let _ = sent_tx.send(());
                (200, "[]".to_string())
            }
        });
        let (base, _seen) = crate::push::test_server::spawn(script).await;
        let (h, local, _dir) = handling(true);
        let sdir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(sdir.path().join("s.json")).unwrap(),
        ));
        state.lock().await.mark_pending_delete(&n1);
        let mut c = consumer_with(&base, None, Some(h.clone()), Some(state.clone()));
        c.writer = c.writer.clone().with_built_in_gate(BuiltInGate::new(ns));

        c.drain_pending_deletes().await;

        assert!(
            state.lock().await.pending_deletes().is_empty(),
            "the note exists: nothing is owed"
        );
        assert!(local.calls().is_empty());
    }

    /// The drain skips an entry because the note exists, then the person deletes the note
    /// again while the drain is busy with another entry's request, and that delete fails
    /// (its park is a no-op against the entry that is still there). The clear must not drop
    /// the entry: it is now the only record of that owed delete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_parked_while_the_drain_runs_is_not_cleared_by_its_earlier_skip() {
        use crate::built_in_policy::test_support::put;
        use crate::chat_policy::test_support::local_store;
        let (_ldir, ns) = local_store().await;
        let back = put(&ns, "text", "re-created note", None, json!({})).await;
        let (go_tx, mut go_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let done_rx = std::sync::Mutex::new(done_rx);
        let (ns2, id2) = (ns.clone(), back.clone());
        tokio::spawn(async move {
            go_rx.recv().await;
            let version = ns2.get_node(&id2).await.unwrap().unwrap().version;
            ns2.delete_node(&id2, version).await.unwrap();
            let _ = done_tx.send(());
        });
        let script: Arc<crate::push::test_server::Script> = Arc::new(move |_nth, path| {
            if path.starts_with("/rest/v1/nodes?id=eq.gone-1") {
                // The person deletes the note again during this request.
                let _ = go_tx.send(());
                tokio::task::block_in_place(|| {
                    let _ = done_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(std::time::Duration::from_secs(10));
                });
                (200, r#"[{"id":"gone-1","version":4}]"#.to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen, state, _path) = delete_harness(script, dir.path()).await;
        let mut consumer = test_consumer_with_state(
            &base,
            no_fetch as fn(String) -> GateFut,
            Some(state.clone()),
        );
        consumer.writer = consumer
            .writer
            .clone()
            .with_built_in_gate(BuiltInGate::new(ns));
        {
            let mut st = state.lock().await;
            st.mark_pending_delete(&back);
            st.mark_pending_delete("gone-1");
        }

        assert_eq!(
            retry_pending_deletes(&consumer.writer, "jwt", &state).await,
            1,
            "only the delete that was sent leaves the outbox"
        );

        assert_eq!(
            state.lock().await.pending_deletes().to_vec(),
            vec![back],
            "the delete owed for the note deleted again survives"
        );
    }

    /// A base stored by the previous build (the hash alone): a push of a note that did
    /// not change records nothing, a push of an edit records its text.
    #[tokio::test]
    async fn record_pushed_over_an_old_format_base() {
        use crate::state::SyncStateManager;

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let row = |text: &str| {
            json!({ "id": "n1", "node_type": "text", "content": text,
                    "properties": {}, "lifecycle_status": "active" })
        };
        {
            let mut st = state.lock().await;
            st.mark_synced("n1", 1);
            let new = crate::merge::fingerprint_of_row(&row("same")).unwrap();
            st.record_synced_content("n1", new.split_once('.').unwrap().0.to_string(), 1);
        }
        let opt = Some(state.clone());
        record_pushed(&opt, "n1", 2, 2, &row("same")).await;
        assert!(
            !state.lock().await.has_pushed_edit("n1"),
            "unchanged content"
        );
        record_pushed(&opt, "n1", 3, 3, &row("edited")).await;
        assert!(state.lock().await.has_pushed_edit("n1"), "a real edit");
    }

    /// The delete's unseen-edit check over an old-format base: a plain delete saves
    /// nothing (the content is the base's), an edit elsewhere is still saved.
    #[tokio::test]
    async fn delete_over_an_old_format_base_judges_by_the_content() {
        for (patch, saved) in [
            (tombstoned_row(4, "as synced"), false),
            (tombstoned_row(4, "edited elsewhere"), true),
        ] {
            let (base, _seen) =
                crate::push::test_server::spawn(scripted(patch, "[]", (201, ""))).await;
            let (h, _local, _dir) = handling(true);
            let sdir = tempfile::tempdir().unwrap();
            let state = state_with_base(sdir.path(), Some("as synced")).await;
            {
                // Rewrite the base the way the previous build stored it.
                let mut st = state.lock().await;
                let new =
                    crate::merge::content_fingerprint("text", "as synced", &json!({}), "active");
                st.record_synced_content("n1", new.split_once('.').unwrap().0.to_string(), 3);
            }
            let c = consumer_with(&base, None, Some(h.clone()), Some(state));
            c.handle_node_delete("n1".into(), "text", None)
                .await
                .unwrap();
            assert_eq!(!journaled(&h).is_empty(), saved, "{:?}", journaled(&h));
        }
    }
}
