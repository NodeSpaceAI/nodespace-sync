//! Supabase pull-apply types — parse Realtime `postgres_changes` rows into the
//! Core-shaped values the local DB applies (ADR-036). Depends on T3's
//! [`crate::pull::realtime::PostgresChange`].
//!
//! This is the Supabase analogue of the SurrealDB `remote_node` /
//! `remote_relationship` / `event_processor` types. The Postgres row is plain
//! JSON (no SurrealDB `RecordId`/`Datetime` newtypes) and carries **no
//! `access_tags`** — Postgres RLS gates visibility per-subscriber at broadcast
//! time, so a row only arrives if the user may see it. The local DB stays
//! Core-shaped exactly as before.
//!
//! Scope (T5): the row types + the `PostgresChange → RemoteApply` mapping, unit
//! tested in isolation. Wiring the apply loop into the orchestrator (replacing
//! the SurrealDB `event_processor`/`live_select` and `CloudSyncService`
//! construction) is T6.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use nodespace_core::Node;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, trace, warn};

use crate::conflict::CloudTimeCache;
use crate::echo::EchoGuard;
use crate::pull::realtime::{ChangeKind, PostgresChange, PullEvent};

/// Table names the pull path applies. Anything else is ignored.
pub const TABLE_NODES: &str = "nodes";
pub const TABLE_RELATIONSHIPS: &str = "relationships";

fn default_lifecycle() -> String {
    "active".to_string()
}

/// A cloud `nodes` row as carried in a `postgres_changes` `record`. Mirrors the
/// T1 schema columns; `access_tags` does not exist (RLS replaces it).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupabaseNode {
    pub id: String,
    pub node_type: String,
    /// Required, like `properties`: both columns are `NOT NULL`, so a row without one
    /// was cut short (Realtime leaves long columns out of an oversized record), and a
    /// default would apply a long note as an empty one.
    pub content: String,
    pub properties: Value,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default = "default_lifecycle")]
    pub lifecycle_status: String,
    pub version: i64,
    #[serde(default = "Utc::now")]
    pub created_at: DateTime<Utc>,
    #[serde(default = "Utc::now")]
    pub modified_at: DateTime<Utc>,
    /// Server-assigned monotonic cursor (T1 `sync_seq`). Forwarded to the
    /// reconnect/reconciliation sweep; the apply path doesn't interpret it.
    #[serde(default)]
    pub sync_seq: i64,
    /// Soft-delete tombstone (ADR-042). When `true` this row is a delete
    /// the apply path must honor by REMOVING the local node (delete-wins) rather
    /// than upserting it — see `apply_change`. Replicates through Realtime (as an
    /// UPDATE) and reconnect catch-up (as a normal `sync_seq > cursor` row).
    #[serde(default)]
    pub is_deleted: bool,
}

impl SupabaseNode {
    /// Convert into a Core-shaped [`Node`]. `mentions`/`mentioned_in` are
    /// computed by `NodeService` from the relationship table, not the node row,
    /// so they're left empty (same as the SurrealDB path).
    ///
    /// The node is the way a device holds the row (sync#992): the workspace's
    /// `sync-person` / `sync-collection` is the core type, and the field of its bucket
    /// is the state field of the core type's bucket.
    pub fn to_core_node(&self) -> Node {
        // TEXT id columns: `nodes.id` IS the local id (date page `2026-06-08`,
        // core-schema slug, or UUID) — no `__sym_id` restore (ADR-037).
        let properties = crate::node_kinds::properties_from_wire(&self.properties).into_owned();
        let id = self.id.clone();
        Node {
            id,
            node_type: crate::node_kinds::base_kind(&self.node_type).to_string(),
            content: self.content.clone(),
            version: self.version,
            created_at: self.created_at,
            modified_at: self.modified_at,
            properties,
            mentions: vec![],
            mentioned_in: vec![],
            title: self.title.clone(),
            lifecycle_status: self.lifecycle_status.clone(),
        }
    }
}

/// A cloud `relationships` row (has_child / member_of edge).
#[derive(Debug, Clone, Deserialize)]
pub struct SupabaseRelationship {
    pub id: String,
    pub in_node: String,
    pub out_node: String,
    pub relationship_type: String,
    /// Edge properties: a `has_child` edge carries its sibling `order` and, when a
    /// device moved the note, `moved_at` (see [`Self::edge_time`]).
    #[serde(default)]
    pub properties: Value,
    /// Server-assigned monotonic cursor (T1 `sync_seq`), used by the relationship
    /// replay to page and advance independent of the node cursor.
    #[serde(default)]
    pub sync_seq: i64,
    /// When the cloud wrote this edge row (server time; a reparent is always a new row, a
    /// same-parent reorder keeps it). The evidence of how old the edge is, against a local
    /// move of the same note. `None` when the transport carried none.
    #[serde(default)]
    pub created_at: Option<DateTime<Utc>>,
}

impl SupabaseRelationship {
    /// How old this edge is for a move comparison: when its writer made the move if it
    /// said so (`properties.moved_at`), else when the cloud wrote it. `None` = no
    /// evidence.
    pub fn edge_time(&self) -> Option<DateTime<Utc>> {
        crate::push::postgrest::earlier_of_move_and_arrival(
            crate::push::postgrest::edge_moved_at(&self.properties),
            self.created_at,
        )
    }
}

/// A decoded, Core-shaped change ready for the apply closure. The Supabase
/// analogue of the SurrealDB `RemoteChange` enum.
#[derive(Debug, Clone)]
pub enum RemoteApply {
    /// INSERT/UPDATE on `nodes` — upsert the node locally.
    NodeUpsert { node: Box<SupabaseNode> },
    /// DELETE on `nodes` — remove `id` locally.
    NodeDelete { id: String },
    /// INSERT/UPDATE on `relationships` — apply the edge locally.
    RelUpsert { rel: Box<SupabaseRelationship> },
    /// DELETE on `relationships` — drop the edge locally.
    RelDelete { rel: Box<SupabaseRelationship> },
    /// DELETE on `relationships` where Realtime delivered only the PK (the table's
    /// REPLICA IDENTITY FULL is not reflected in the realtime DELETE payload, so
    /// `old_record` carries just `id`). The deterministic cloud edge id is resolved
    /// to its endpoints from the apply-side `has_child_edge_endpoints` table
    /// (`nodespaced_sync::cloud_sync::apply::EdgeCache`), which is durable — an id
    /// recorded by an earlier session still resolves after a daemon restart,
    /// unlike a purely in-memory, session-scoped cache.
    RelDeleteById { id: String },
}

impl RemoteApply {
    /// Does this change touch the settings node or its `has_role` edge? Those stay
    /// on the device (ADR-083 §2): a pull neither writes nor deletes them, whatever
    /// the cloud sends. An id-only edge delete names no endpoint, so it never
    /// matches; it resolves through the apply-side cache of applied edges, which
    /// never holds a device-local one.
    pub fn touches_device_local_state(&self) -> bool {
        match self {
            RemoteApply::NodeUpsert { node } => crate::device_local::is_settings_node(&node.id),
            RemoteApply::NodeDelete { id } => crate::device_local::is_settings_node(id),
            RemoteApply::RelUpsert { rel } | RemoteApply::RelDelete { rel } => {
                crate::device_local::is_device_local_edge(
                    &rel.in_node,
                    &rel.out_node,
                    &rel.relationship_type,
                )
            }
            RemoteApply::RelDeleteById { .. } => false,
        }
    }

    /// Does this change concern the member's private collection (`own`, when known): the
    /// row itself, or an edge with it at either end? A node row that names an owner counts
    /// too, whatever its id: that owner marker is what makes a collection private. The
    /// owner is read in either shape the workspace can hold: the `owner_person_id` of the
    /// `sync-collection` field group, or the `owner_person_id` key of the
    /// `collection` bucket (present and not JSON null). A typed collection with an empty or ownerless group is an ordinary shared
    /// collection and is applied. A local store that does not register the
    /// sync-collection type cannot hold it, so such a row is never applied (the owner's
    /// chats are filed into the collection in the cloud only). An id-only edge delete
    /// names no endpoint and never matches here.
    ///
    /// The owner test mirrors the cloud exactly: tenant-schema.sql calls a collection
    /// private when `properties->'sync-collection'->>'owner_person_id' IS NOT NULL`
    /// (lines 348, 393, 483, 1356, 2550 and 2599). `->>` is NULL for a missing key and for
    /// JSON null and non-NULL for anything else, a blank string included. A looser test
    /// here would apply a row the cloud already treats as private.
    pub fn concerns_private_collection(&self, own: Option<&str>) -> bool {
        match self {
            RemoteApply::NodeUpsert { node } => {
                own == Some(node.id.as_str())
                    || crate::node_kinds::names_an_owner_on_wire(&node.properties)
            }
            RemoteApply::NodeDelete { id } => own == Some(id.as_str()),
            RemoteApply::RelUpsert { rel } | RemoteApply::RelDelete { rel } => {
                own.is_some_and(|c| rel.in_node == c || rel.out_node == c)
            }
            RemoteApply::RelDeleteById { .. } => false,
        }
    }

    /// Bare node/edge id this change targets (for logging + echo keying).
    pub fn id(&self) -> &str {
        match self {
            RemoteApply::NodeUpsert { node } => &node.id,
            RemoteApply::NodeDelete { id } => id,
            RemoteApply::RelUpsert { rel } | RemoteApply::RelDelete { rel } => &rel.id,
            RemoteApply::RelDeleteById { id } => id,
        }
    }

    /// Cloud OCC version, for the echo gate. Only node upserts carry one.
    pub fn version(&self) -> Option<i64> {
        match self {
            RemoteApply::NodeUpsert { node } => Some(node.version),
            _ => None,
        }
    }

    /// Is this change a soft-delete tombstone (ADR-042) — a `nodes` row whose
    /// `is_deleted` flag is set?
    ///
    /// A soft delete replicates as an **UPDATE**, so `is_deleted` is the only
    /// thing that tells it apart from a content write: the tombstone PATCH does
    /// not bump `version`, which makes its `(id, version)` byte-identical to the
    /// pair the preceding content write carried. Anything that keys a node change
    /// by version — above all the echo gate — must branch on this first.
    pub fn is_node_tombstone(&self) -> bool {
        matches!(self, RemoteApply::NodeUpsert { node } if node.is_deleted)
    }

    /// Monotonic cursor to advance the reconnect sweep. Only node upserts carry
    /// one; negatives are dropped so a corrupt row can't rewind the cursor.
    pub fn sync_seq(&self) -> Option<u64> {
        match self {
            RemoteApply::NodeUpsert { node } if node.sync_seq >= 0 => Some(node.sync_seq as u64),
            _ => None,
        }
    }

    /// The `(id, cloud_version)` to record as synced once this change durably
    /// applies — `Some` only for a live (non-tombstone) node upsert.
    ///
    /// Recording it (`SyncStateManager::mark_synced`) is what stops the push sweep
    /// from re-uploading a just-pulled node: `find_unsynced_nodes` treats any node
    /// absent from the sync state as `synced_v = 0`, so without this every pulled
    /// node reads as unsynced and the sweep re-pushes the whole tenant on every
    /// reconnect (a push that only ever lands "already present" — wasted egress that
    /// competes with foreground writes on the shared DB connection). A tombstone
    /// upsert / delete is excluded: the node is being removed, not synced.
    pub fn synced_node(&self) -> Option<(String, u64)> {
        match self {
            RemoteApply::NodeUpsert { node } if !node.is_deleted => {
                Some((node.id.clone(), node.version.max(0) as u64))
            }
            _ => None,
        }
    }

    /// The content fingerprint (see [`crate::merge::content_fingerprint`]) of the live
    /// node row this change carries: what a device that applied it holds in common with
    /// the cloud. `None` for edges, deletes and tombstones.
    pub fn synced_content(&self) -> Option<String> {
        match self {
            RemoteApply::NodeUpsert { node } if !node.is_deleted => {
                Some(crate::merge::content_fingerprint(
                    &node.node_type,
                    &node.content,
                    &node.properties,
                    &node.lifecycle_status,
                ))
            }
            _ => None,
        }
    }
}

/// Why a `postgres_changes` row was not mapped to a [`RemoteApply`].
#[derive(Debug, thiserror::Error)]
pub enum MapError {
    /// A `nodes` INSERT/UPDATE that does not carry the whole row: the server reported
    /// an error for it (Realtime leaves every column longer than 64 bytes out of a row
    /// over its `max_record_bytes`, so a long note arrives without `content`), or the
    /// record does not decode. Applying it would write what is missing as empty, so it
    /// is fetched again instead (see [`ApplySupabase::refetch_node`]). `id`, `version`
    /// and `is_deleted` are short columns a cut record keeps: the loop's echo gate reads
    /// them, so a cut copy of this device's own push is skipped like a whole one.
    #[error("nodes row at sync_seq {sync_seq} arrived incomplete: {reason}")]
    IncompleteNode {
        id: Option<String>,
        sync_seq: u64,
        version: Option<i64>,
        is_deleted: Option<bool>,
        reason: String,
    },
    /// Anything else structurally invalid: logged and skipped.
    #[error(transparent)]
    Invalid(#[from] anyhow::Error),
}

/// Map a raw `postgres_changes` row to a Core-shaped [`RemoteApply`].
///
/// Returns `Ok(None)` for changes on any table the pull path doesn't apply
/// directly (any table other than `nodes` / `relationships`).
///
/// Errors on a row it must not apply: a `nodes` row that is not whole
/// ([`MapError::IncompleteNode`]), or a structurally invalid one (missing table, or a
/// record that fails to deserialize), so the caller can act without crashing the loop.
pub fn map_change(change: &PostgresChange) -> Result<Option<RemoteApply>, MapError> {
    if change.table.is_empty() {
        return Err(anyhow::anyhow!("postgres_changes row has empty table").into());
    }
    match change.table.as_str() {
        TABLE_NODES => match change.kind {
            ChangeKind::Insert | ChangeKind::Update => {
                let node = parse_node_record(change)?;
                Ok(Some(RemoteApply::NodeUpsert {
                    node: Box::new(node),
                }))
            }
            // A delete reads only the id, a short column a cut record keeps.
            ChangeKind::Delete => {
                let id = delete_id(&change.old_record, "nodes")?;
                Ok(Some(RemoteApply::NodeDelete { id }))
            }
        },
        TABLE_RELATIONSHIPS => match change.kind {
            ChangeKind::Insert | ChangeKind::Update => {
                // An edge row is a few short columns, far below the size Realtime cuts
                // at; one reported incomplete anyway is skipped, never applied without
                // its properties. The live path never moves the relationship cursor, so
                // the next catch-up's relationship replay fetches it.
                if !change.errors.is_empty() {
                    return Err(anyhow::anyhow!(
                        "relationships row arrived incomplete: {}",
                        change.errors.join("; ")
                    )
                    .into());
                }
                let rel: SupabaseRelationship = parse_record(&change.record, "relationships")?;
                Ok(Some(RemoteApply::RelUpsert { rel: Box::new(rel) }))
            }
            ChangeKind::Delete => {
                // REPLICA IDENTITY FULL carries the old row; we only need the edge
                // endpoints to remove the local has_child relationship. A partial
                // old_record (e.g. a Realtime hiccup during a mass cascade) is
                // skipped gracefully rather than erroring — a stale local edge is
                // reconciled by the relationship sweep.
                match serde_json::from_value::<SupabaseRelationship>(change.old_record.clone()) {
                    Ok(rel) => Ok(Some(RemoteApply::RelDelete { rel: Box::new(rel) })),
                    // Realtime usually delivers only the PK on DELETE (REPLICA IDENTITY
                    // FULL is not reflected in its payload), so the full decode fails on
                    // `in_node`. Fall back to a by-id delete resolved against the
                    // apply-side edge-id→endpoints cache.
                    Err(_) => match change.old_record.get("id").and_then(|v| v.as_str()) {
                        Some(id) => Ok(Some(RemoteApply::RelDeleteById { id: id.to_string() })),
                        None => {
                            debug!("pull: relationship DELETE old_record has no id — skipping");
                            Ok(None)
                        }
                    },
                }
            }
        },
        _ => Ok(None),
    }
}

/// The `nodes` row an INSERT/UPDATE carries, or [`MapError::IncompleteNode`] when it is
/// not the whole row: the server reported an error for it, or it does not decode (the
/// columns it needs are `NOT NULL`, so a missing one means the record was cut). Without
/// a `sync_seq` nothing can hold the row for a catch-up, and the change is invalid.
fn parse_node_record(change: &PostgresChange) -> Result<SupabaseNode, MapError> {
    let reason = if change.errors.is_empty() {
        match parse_record(&change.record, TABLE_NODES) {
            Ok(node) => return Ok(node),
            Err(e) => e.to_string(),
        }
    } else {
        change.errors.join("; ")
    };
    let record = &change.record;
    match record
        .get("sync_seq")
        .and_then(Value::as_i64)
        .filter(|s| *s >= 0)
    {
        Some(seq) => Err(MapError::IncompleteNode {
            id: record.get("id").and_then(Value::as_str).map(str::to_string),
            sync_seq: seq as u64,
            version: record.get("version").and_then(Value::as_i64),
            is_deleted: record.get("is_deleted").and_then(Value::as_bool),
            reason,
        }),
        None => Err(
            anyhow::anyhow!("nodes row arrived incomplete, without a sync_seq: {reason}").into(),
        ),
    }
}

fn parse_record<T: for<'de> Deserialize<'de>>(record: &Value, table: &str) -> Result<T> {
    if record.is_null() {
        bail!("{table} change has null record");
    }
    serde_json::from_value(record.clone())
        .map_err(|e| anyhow::anyhow!("decode {table} record: {e}"))
}

/// A DELETE under `REPLICA IDENTITY FULL` carries the old row in `old_record`;
/// pull only needs its id.
fn delete_id(old_record: &Value, table: &str) -> Result<String> {
    old_record
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("{table} DELETE missing old_record.id"))
}

/// Orchestrator-supplied sink for the pull stream: writes each [`RemoteApply`] to
/// the local DB (via `NodeService` with `source_client_id = "sync-service"` so the
/// push-side echo gate skips the broadcast the local write triggers), and observes
/// the transport's subscription-coverage transitions.
///
/// The two coverage hooks are delivered on the SAME sequential path as
/// [`Self::apply`], so an implementor that tracks a `sync_seq` cursor sees a gap
/// open strictly before any row broadcast after it. That ordering is what lets it
/// hold the cursor below the rows the gap swallowed instead of advancing past them
/// — see [`crate::pull::realtime`]. They default to no-ops because a consumer with
/// no cursor to protect (a probe, a test sink) has nothing to do with them.
pub trait ApplySupabase: Send + Sync + 'static {
    /// Apply `change` locally and report the **local** version the node row landed
    /// at. `None` means no node row was written — an edge, a delete, or an upsert
    /// the stale/LWW gate skipped — and so there is nothing to key an echo on.
    ///
    /// The reported version must be the LOCAL row's own version, never the cloud
    /// `version` the change carried. The two are not interchangeable: the local
    /// store bumps a node to `existing.version + 1` on every write, so a pull that
    /// closes a multi-version cloud jump (the ordinary result of coalescing a burst
    /// of keystrokes into one push) leaves the local row BELOW the cloud version.
    /// A local-echo entry keyed on the cloud number is therefore armed with a
    /// version the user's own later edits can still walk onto, at which point the
    /// push path misreads a genuine edit as a pull echo and silently drops it. The
    /// landed local version is unreachable by any future edit — local versions only
    /// ever increase — which is precisely the invariant the echo cache needs.
    fn apply(
        &self,
        change: RemoteApply,
    ) -> Pin<Box<dyn Future<Output = Result<Option<u64>>> + Send + '_>>;

    /// The live stream delivered a `nodes` row it could not carry whole
    /// ([`MapError::IncompleteNode`]), and nothing of it was applied. Hold the node
    /// cursor strictly below `sync_seq` and ask for the catch-up that fetches the row
    /// from PostgREST, as for a row whose apply failed: a later row moving the cursor
    /// past it would leave this device without the change for good.
    ///
    /// `node_id` is the row's id when the cut copy carried it. A sink that cannot hold
    /// the cursor below the row (a concurrent write already moved it past) keeps the
    /// id, so the next catch-up can fetch the row by id instead.
    ///
    /// No default, so a sink that wraps another cannot drop it.
    fn refetch_node(
        &self,
        sync_seq: u64,
        node_id: Option<String>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;

    /// The realtime subscription stopped covering every replicated table. Rows
    /// committed on cloud from now until [`Self::subscribed`] are never broadcast,
    /// so any watermark derived from the live stream is now provisional.
    fn subscription_lost(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }

    /// Every replicated table is subscribed. Any window since a preceding
    /// [`Self::subscription_lost`] still needs a cursor replay — the live stream
    /// will never carry it. Also fired for the first subscription of a run, which
    /// has no preceding gap to replay.
    fn subscribed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
}

/// The version to record with `SyncStateManager::mark_synced` for a node the pull
/// just applied: the lower of the local row's version and the cloud version it was
/// applied from.
///
/// `find_unsynced_nodes` compares `last_synced_cloud_version` against **local**
/// versions, so the mark has to be expressed in local version space, not cloud
/// version space. Recording the raw cloud number after an apply that closed a
/// multi-version jump puts the mark permanently above the local row, and the sweep
/// then reads every later local edit as already-synced and never re-pushes it.
///
/// Taking the minimum is the conservative choice: whether the write landed
/// (`local <= cloud`) or landed at `cloud + 1` (a version tie the cloud won on
/// `modified_at`), the mark tracks what actually converged rather than the higher
/// of two independent counters.
///
/// Only ever called for a row the local copy genuinely holds. An apply the
/// stale/LWW gate DECLINED records nothing at all — the local row kept its own
/// content, and `last_synced_cloud_version` is read as evidence that it did not.
pub fn synced_mark_version(local_version: u64, cloud_version: u64) -> u64 {
    local_version.min(cloud_version)
}

/// Drains T3's [`PullEvent`] channel: maps each row, applies the L2 cloud-
/// echo gate (skip changes that are our own just-pushed writes), dispatches
/// surviving changes to the apply closure, and records the local write as an L2
/// backup. Subscription-coverage markers on the same channel are forwarded to the
/// sink in stream order. Runs until cancelled or the channel closes.
pub struct SupabaseApplyLoop<A: ApplySupabase> {
    rx: mpsc::Receiver<PullEvent>,
    echo: Arc<EchoGuard>,
    cloud_time: Arc<CloudTimeCache>,
    apply: A,
    cancel: CancellationToken,
}

impl<A: ApplySupabase> SupabaseApplyLoop<A> {
    pub fn new(
        rx: mpsc::Receiver<PullEvent>,
        echo: Arc<EchoGuard>,
        cloud_time: Arc<CloudTimeCache>,
        apply: A,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            rx,
            echo,
            cloud_time,
            apply,
            cancel,
        }
    }

    pub async fn run(mut self) {
        info!("supabase pull apply loop started");
        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    info!("supabase pull apply loop: cancelled");
                    return;
                }
                next = self.rx.recv() => match next {
                    Some(PullEvent::Change(change)) => self.handle(change).await,
                    // Coverage markers are applied in stream order, so the sink's
                    // cursor is frozen before the first post-gap row reaches it and
                    // thawed only after the replay the resubscribe triggers.
                    Some(PullEvent::SubscriptionLost) => {
                        warn!("supabase pull: realtime subscription interrupted — changes committed during the gap need a cursor replay");
                        self.apply.subscription_lost().await;
                    }
                    Some(PullEvent::Subscribed) => {
                        info!("supabase pull: realtime subscription active — requesting gap catch-up");
                        self.apply.subscribed().await;
                    }
                    None => {
                        info!("supabase pull apply loop: change channel closed");
                        return;
                    }
                },
            }
        }
    }

    async fn handle(&self, change: PostgresChange) {
        let apply = match map_change(&change) {
            Ok(Some(a)) => a,
            Ok(None) => return, // unknown table — not applied here
            Err(MapError::IncompleteNode {
                id,
                sync_seq,
                version,
                is_deleted,
                reason,
            }) => {
                // Still a genuine server commit for this node, recorded as below.
                if let (Some(id), Some(ts)) = (&id, commit_time(&change)) {
                    self.cloud_time.record(id, version, ts);
                }
                // The echo gate below, for a cut row: a cut copy of a content write this
                // device just pushed is that write coming back, and is skipped, so
                // editing a long note does not start a catch-up per push. Only a row
                // that says it is no tombstone: a tombstone keeps the version of the
                // content write before it, so a version match proves nothing for it,
                // and a cut one is fetched.
                if let (Some(id), Some(version), Some(false)) = (&id, version, is_deleted) {
                    if version >= 0 && self.echo.should_skip_live_select(id, version as u64) {
                        trace!(
                            node_id = %id,
                            version,
                            "supabase pull: skipping cut cloud echo"
                        );
                        return;
                    }
                }
                warn!(
                    node_id = id.as_deref().unwrap_or("?"),
                    sync_seq,
                    %reason,
                    "supabase pull: node row arrived incomplete, not applied; a catch-up fetches it whole"
                );
                self.apply.refetch_node(sync_seq, id).await;
                return;
            }
            Err(MapError::Invalid(e)) => {
                error!(error = %e, table = %change.table, "supabase pull: undecodable change, skipping");
                return;
            }
        };

        // Record the server commit timestamp for this node — even a change
        // this loop otherwise skips as an echo is a genuine Postgres-assigned time
        // for that id, and the push-side conflict resolver keys the cache by id
        // alone. A node whose Realtime event never carries a commit_timestamp (or
        // hasn't been seen yet) simply misses the cache; the conflict resolver
        // falls back to the replicated `modified_at` in that case.
        //
        // Deliberately BEFORE the echo-gate skip below: an echoed-back change is
        // still a genuine server commit for this node, so recording must happen
        // unconditionally, not only on the branch that goes on to apply locally.
        // Do not hoist this after the `return` on the echo-skip path.
        if change.table == TABLE_NODES {
            if let Some(ts) = commit_time(&change) {
                self.cloud_time.record(apply.id(), apply.version(), ts);
            }
        }

        // L2 cloud-echo gate. Which namespace answers depends on WHAT the change
        // is, and the tombstone test has to come first:
        //
        // * A soft-delete tombstone (ADR-042) arrives as an UPDATE that sets
        //   `is_deleted` WITHOUT bumping `version`, so it carries exactly the
        //   `(id, version)` of the content write before it — routinely one of ours,
        //   still sitting in the cloud-written cache. Comparing versions here would
        //   read a PEER's delete as our own echo and drop it before apply: the node
        //   stays alive and editable on this device permanently, because the cursor
        //   advances past the tombstone's `sync_seq` on the next live change and the
        //   reconnect replay only ever pulls `sync_seq > cursor`. Deletes are matched
        //   against the delete namespace instead, which only our own `delete_node`
        //   writes to.
        // * Any other node change carrying the exact version we just pushed IS our
        //   own write coming back — skip it.
        let target = apply.id();
        if apply.is_node_tombstone() {
            if self.echo.is_cloud_delete_echo(target) {
                trace!(node_id = target, "supabase pull: skipping own delete echo");
                return;
            }
        } else if let Some(version) = apply.version() {
            // An edit event for a note this device deleted, at or below the version the
            // delete took, was in flight when the delete landed. The cloud row is a
            // tombstone, so applying it would re-create the note here alone.
            if version >= 0 && self.echo.is_late_edit_of_own_delete(target, version as u64) {
                debug!(
                    node_id = target,
                    version, "supabase pull: skipping a late edit of a note this device deleted"
                );
                return;
            }
            if version >= 0 && self.echo.should_skip_live_select(target, version as u64) {
                trace!(
                    node_id = target,
                    version,
                    "supabase pull: skipping cloud echo"
                );
                return;
            }
        }

        let id = apply.id().to_string();
        let landed = match self.apply.apply(apply).await {
            Ok(landed) => landed,
            Err(e) => {
                error!(error = %e, node_id = %id, "supabase pull: apply failed");
                return;
            }
        };
        // L2 backup: record the LOCAL version this apply wrote, so a later broadcast
        // of the same write is recognised as an echo. Deliberately NOT the cloud
        // version the change carried — see [`ApplySupabase::apply`] for why keying
        // this cache in cloud version space silently drops the next genuine local
        // edit. `None` (nothing written) records nothing: the local row's current
        // version may belong to an unpushed user edit, and arming the cache with it
        // would suppress that edit's push.
        if let Some(v) = landed {
            self.echo.record_local_write(&id, v);
        }
        debug!(node_id = %id, "supabase pull: applied remote change");
    }
}

/// The server commit timestamp a change carries, when it parses.
fn commit_time(change: &PostgresChange) -> Option<DateTime<Utc>> {
    change
        .commit_timestamp
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn node_change(kind: &str, record: Value, old: Value) -> PostgresChange {
        PostgresChange {
            schema: "tenant_demo".into(),
            table: "nodes".into(),
            kind: match kind {
                "INSERT" => ChangeKind::Insert,
                "UPDATE" => ChangeKind::Update,
                _ => ChangeKind::Delete,
            },
            record,
            old_record: old,
            commit_timestamp: None,
            errors: Vec::new(),
        }
    }

    fn change(table: &str, kind: &str, record: Value, old: Value) -> RemoteApply {
        let mut c = node_change(kind, record, old);
        c.table = table.into();
        map_change(&c).unwrap().unwrap()
    }

    /// A pulled collection row becomes a device `collection` whichever of the two wire
    /// names it carries.
    #[test]
    fn both_collection_wire_names_are_pulled_as_a_device_collection() {
        for wire_name in ["sync-collection", "collection"] {
            let c = change(
                "nodes",
                "INSERT",
                json!({ "id": "n1", "node_type": wire_name, "content": "", "version": 1,
                        "properties": { "sync-collection": { "owner_person_id": "p-1" } } }),
                Value::Null,
            );
            let RemoteApply::NodeUpsert { node } = c else {
                panic!("not an upsert");
            };
            let core = node.to_core_node();
            assert_eq!(core.node_type, "collection", "{wire_name}");
            assert_eq!(
                core.properties["collection"]["owner_person_id"], "p-1",
                "{wire_name}"
            );
        }
    }

    /// Only a `sync-collection` group with a non-null `owner_person_id` makes a row a
    /// private collection, as in the cloud: the empty group every typed collection
    /// carries does not, nor does a missing or null owner; the member's own collection
    /// matches by id.
    #[test]
    fn only_an_owner_marker_makes_a_row_private() {
        let node = |props: Value| {
            change(
                "nodes",
                "INSERT",
                json!({ "id": "n1", "node_type": "sync-collection", "content": "", "version": 1, "properties": props }),
                Value::Null,
            )
        };
        let private = |props: Value| node(props).concerns_private_collection(Some("mine"));
        assert!(!private(json!({ "collection": {}, "sync-collection": {} })));
        assert!(!private(json!({ "sync-collection": {} })));
        assert!(!private(
            json!({ "sync-collection": { "owner_person_id": null } })
        ));
        // The cloud's `->>` is non-NULL for a blank string, a number, a bool or an object:
        // private there, so private here.
        for owner in [
            json!(""),
            json!("  "),
            json!(7),
            json!(true),
            json!({"a": 1}),
        ] {
            assert!(
                private(json!({ "sync-collection": { "owner_person_id": owner } })),
                "{owner}"
            );
        }
        assert!(!private(json!({ "sync-collection": "x" })));
        assert!(!private(json!({})));
        assert!(private(
            json!({ "sync-collection": { "owner_person_id": "someone" } })
        ));
        assert!(
            node(json!({ "sync-collection": { "owner_person_id": "p" } }))
                .concerns_private_collection(None)
        );
        let own = change(
            "nodes",
            "INSERT",
            json!({ "id": "mine", "node_type": "sync-collection", "content": "", "version": 1, "properties": {} }),
            Value::Null,
        );
        assert!(own.concerns_private_collection(Some("mine")));
        assert!(!own.concerns_private_collection(Some("other")));
    }

    /// A workspace that reads the shape a device holds names a private collection's owner
    /// as a state field of the `collection` bucket. The row is as private as one that
    /// names it in the legacy bucket: an admin can read another member's private row, and
    /// applying it here would show it on this device.
    #[test]
    fn an_owner_in_either_shape_makes_a_row_private() {
        let node = |ty: &str, props: Value| {
            change(
                "nodes",
                "INSERT",
                json!({ "id": "n1", "node_type": ty, "content": "", "version": 1, "properties": props }),
                Value::Null,
            )
        };
        for ty in ["collection", "sync-collection"] {
            let private = |props: Value| node(ty, props).concerns_private_collection(Some("mine"));
            assert!(private(
                json!({ "collection": { "owner_person_id": "someone" } })
            ));
            // The same test as the cloud's: any value but JSON null names an owner.
            for owner in [json!(""), json!("  "), json!(7), json!(true)] {
                assert!(
                    private(json!({ "collection": { "owner_person_id": owner } })),
                    "{ty} {owner}"
                );
            }
            assert!(!private(
                json!({ "collection": { "owner_person_id": null } })
            ));
            assert!(!private(json!({ "collection": { "description": "d" } })));
            assert!(!private(json!({ "collection": "x" })));
            assert!(!private(json!({ "person": { "owner_person_id": "x" } })));
            assert!(private(
                json!({ "sync-collection": { "owner_person_id": "someone" } })
            ));
        }
    }

    /// A private collection pulled from a workspace at wire level 1 (the `sync-collection`
    /// bucket), 2 (the prefixed key of migration 33) or 3 (the bare key) is private in every
    /// one of them and lands on the device with the owner under the bare key, so a cloud
    /// that still holds the previous spelling never makes a private collection read as open.
    #[test]
    fn a_private_collection_is_private_and_lands_bare_at_wire_levels_1_2_and_3() {
        let shapes = [
            (
                1,
                "sync-collection",
                json!({ "sync-collection": { "owner_person_id": "p-1" } }),
            ),
            (
                2,
                "collection",
                json!({ "collection": { "plugin:owner_person_id": "p-1" } }),
            ),
            (
                3,
                "collection",
                json!({ "collection": { "owner_person_id": "p-1" } }),
            ),
        ];
        for (level, ty, props) in shapes {
            let change = change(
                "nodes",
                "INSERT",
                json!({ "id": "c1", "node_type": ty, "content": "Mine", "version": 1, "properties": props }),
                Value::Null,
            );
            assert!(
                change.concerns_private_collection(Some("mine")),
                "level {level}"
            );
            let RemoteApply::NodeUpsert { node } = &change else {
                panic!("a node upsert")
            };
            let core = node.to_core_node();
            assert_eq!(core.node_type, "collection", "level {level}");
            assert_eq!(
                crate::node_kinds::owner_person_id_of(&core.properties),
                Some("p-1"),
                "level {level}"
            );
            assert!(
                !core.properties["collection"]
                    .as_object()
                    .unwrap()
                    .contains_key("plugin:owner_person_id"),
                "level {level}: the prefixed key is not kept"
            );
        }
    }

    /// A cloud row converts to the same device node whichever shape the workspace holds
    /// it in.
    #[test]
    fn a_cloud_row_in_either_shape_is_the_same_device_node() {
        let row = |ty: &str, props: Value| SupabaseNode {
            id: "c1".into(),
            node_type: ty.into(),
            content: "Mine".into(),
            version: 3,
            created_at: chrono::Utc::now(),
            modified_at: chrono::Utc::now(),
            properties: props,
            title: None,
            lifecycle_status: "active".into(),
            sync_seq: 1,
            is_deleted: false,
        };
        let legacy = row(
            "sync-collection",
            json!({ "collection": { "description": "d" }, "sync-collection": { "owner_person_id": "p-1" } }),
        )
        .to_core_node();
        let plugin = row(
            "collection",
            json!({ "collection": { "description": "d", "owner_person_id": "p-1" } }),
        )
        .to_core_node();
        assert_eq!(legacy.node_type, "collection");
        assert_eq!(plugin.node_type, "collection");
        assert_eq!(legacy.properties, plugin.properties);
        assert_eq!(
            plugin.properties,
            json!({ "collection": { "description": "d", "owner_person_id": "p-1" } })
        );
        let person = row("person", json!({ "person": { "auth_status": "bound" } })).to_core_node();
        assert_eq!(person.properties["person"]["auth_status"], "bound");
    }

    /// A change on the settings node, or on a `has_role` edge or an edge with the
    /// settings node at an end, is device-local, however it arrives: an upsert, a
    /// tombstone, a delete. The same shapes on ordinary rows are not.
    #[test]
    fn device_local_changes_are_recognised() {
        use crate::device_local::SETTINGS_NODE_ID;
        let node_row = |id: &str| json!({ "id": id, "node_type": "text", "content": "", "properties": {}, "version": 1 });
        let edge_row = |a: &str, b: &str, ty: &str| json!({ "id": "e1", "in_node": a, "out_node": b, "relationship_type": ty });

        let settings_upsert = change("nodes", "UPDATE", node_row(SETTINGS_NODE_ID), Value::Null);
        assert!(settings_upsert.touches_device_local_state());
        let tombstone = change(
            "nodes",
            "UPDATE",
            json!({ "id": SETTINGS_NODE_ID, "node_type": "text", "content": "", "properties": {}, "version": 2, "is_deleted": true }),
            Value::Null,
        );
        assert!(tombstone.touches_device_local_state());
        let hard_delete = change(
            "nodes",
            "DELETE",
            Value::Null,
            json!({ "id": SETTINGS_NODE_ID }),
        );
        assert!(hard_delete.touches_device_local_state());
        for (a, b, ty) in [
            ("person-1", SETTINGS_NODE_ID, "has_role"),
            ("person-1", "c1", "has_role"),
            (SETTINGS_NODE_ID, "c1", "member_of"),
            ("p1", SETTINGS_NODE_ID, "has_child"),
        ] {
            let up = change("relationships", "INSERT", edge_row(a, b, ty), Value::Null);
            assert!(up.touches_device_local_state(), "{a} {b} {ty}");
            let del = change("relationships", "DELETE", Value::Null, edge_row(a, b, ty));
            assert!(del.touches_device_local_state(), "{a} {b} {ty}");
        }

        assert!(
            !change("nodes", "UPDATE", node_row("n1"), Value::Null).touches_device_local_state()
        );
        assert!(
            !change("nodes", "DELETE", Value::Null, json!({ "id": "n1" }))
                .touches_device_local_state()
        );
        assert!(!change(
            "relationships",
            "INSERT",
            edge_row("p1", "c1", "has_child"),
            Value::Null
        )
        .touches_device_local_state());
        assert!(!RemoteApply::RelDeleteById { id: "e1".into() }.touches_device_local_state());
    }

    /// A row of the workspace is read into the node a device holds (sync#992): its
    /// subtype name is the core type, and the field of its subtype bucket is the
    /// state field of the core bucket.
    #[test]
    fn a_workspace_row_is_read_as_the_core_type_with_plugin_keys() {
        let node = |node_type: &str, props: Value| {
            serde_json::from_value::<SupabaseNode>(json!({
                "id": "n1", "node_type": node_type, "content": "c", "version": 1, "properties": props
            }))
            .unwrap()
            .to_core_node()
        };
        let coll = node(
            "sync-collection",
            json!({ "collection": { "description": "d" }, "sync-collection": { "owner_person_id": "p-1", "k": 1 } }),
        );
        assert_eq!(coll.node_type, "collection");
        assert_eq!(
            coll.properties,
            json!({ "collection": { "description": "d", "owner_person_id": "p-1" } })
        );
        let person = node(
            "person",
            json!({ "sync-person": { "auth_status": "bound" } }),
        );
        assert_eq!(person.node_type, "person");
        assert_eq!(
            person.properties,
            json!({ "person": { "auth_status": "bound" } })
        );
        let text = node("text", json!({ "text": { "x": 1 } }));
        assert_eq!(text.node_type, "text");
        assert_eq!(text.properties, json!({ "text": { "x": 1 } }));
    }

    #[test]
    fn parses_node_record_into_core_node() {
        let rec = json!({
            "id": "abc-123", "node_type": "text", "content": "hi",
            "properties": {"k": 1}, "title": "T", "lifecycle_status": "active",
            "version": 4, "sync_seq": 9,
            "created_at": "2026-06-03T10:00:00Z", "modified_at": "2026-06-03T10:05:00Z"
        });
        let apply = map_change(&node_change("INSERT", rec, Value::Null))
            .unwrap()
            .unwrap();
        match &apply {
            RemoteApply::NodeUpsert { node } => {
                let core = node.to_core_node();
                assert_eq!(core.id, "abc-123");
                assert_eq!(core.version, 4);
                assert_eq!(core.content, "hi");
                assert_eq!(core.properties["k"], 1);
                assert!(core.mentions.is_empty());
            }
            other => panic!("expected NodeUpsert, got {other:?}"),
        }
        assert_eq!(apply.version(), Some(4));
        assert_eq!(apply.sync_seq(), Some(9));
        assert_eq!(apply.id(), "abc-123");
    }

    #[test]
    fn node_record_defaults_missing_optional_fields() {
        // Minimal row: required id/node_type/content/properties/version, everything
        // else defaulted.
        let rec = json!({ "id": "x", "node_type": "text", "content": "", "properties": {}, "version": 1 });
        let apply = map_change(&node_change("UPDATE", rec, Value::Null))
            .unwrap()
            .unwrap();
        let RemoteApply::NodeUpsert { node } = &apply else {
            panic!("expected upsert")
        };
        assert_eq!(node.lifecycle_status, "active");
        assert_eq!(node.title, None);
    }

    /// `content` and `properties` are never defaulted: both columns are `NOT NULL`, so
    /// a row without one was cut short, and an empty default would blank the note.
    #[test]
    fn a_node_row_without_content_or_properties_does_not_decode() {
        let whole = json!({ "id": "x", "node_type": "text", "content": "c", "properties": {}, "version": 1 });
        assert!(serde_json::from_value::<SupabaseNode>(whole.clone()).is_ok());
        for missing in ["content", "properties"] {
            let mut cut = whole.clone();
            cut.as_object_mut().unwrap().remove(missing);
            let err = serde_json::from_value::<SupabaseNode>(cut).unwrap_err();
            assert!(err.to_string().contains(missing), "{missing}: {err}");
        }
    }

    /// A `nodes` INSERT/UPDATE that is not the whole row is never mapped to an upsert:
    /// one the server reported an error for (even when every column it needs seems to
    /// be there: the error says the row was cut), one missing `content` or
    /// `properties`, or one that does not decode. It names its `sync_seq`, so the
    /// sink can hold the row for a catch-up.
    #[test]
    fn an_incomplete_node_row_is_not_mapped_to_an_upsert() {
        let whole = json!({
            "id": "n1", "node_type": "text", "content": "short", "properties": {},
            "version": 2, "sync_seq": 101,
        });
        let mut reported = node_change("UPDATE", whole.clone(), Value::Null);
        reported.errors = vec!["Error 413: Payload Too Large".into()];
        let mut cut_content = whole.clone();
        cut_content.as_object_mut().unwrap().remove("content");
        let mut cut_properties = whole.clone();
        cut_properties.as_object_mut().unwrap().remove("properties");
        let mut bad_version = whole.clone();
        bad_version["version"] = json!("two");
        for (what, change) in [
            ("reported by the server", reported),
            (
                "no content",
                node_change("UPDATE", cut_content, Value::Null),
            ),
            (
                "no properties",
                node_change("INSERT", cut_properties, Value::Null),
            ),
            (
                "undecodable",
                node_change("UPDATE", bad_version, Value::Null),
            ),
        ] {
            match map_change(&change) {
                Err(MapError::IncompleteNode {
                    id,
                    sync_seq,
                    version,
                    is_deleted,
                    reason,
                }) => {
                    assert_eq!(id.as_deref(), Some("n1"), "{what}");
                    assert_eq!(sync_seq, 101, "{what}");
                    let expected_version = (what != "undecodable").then_some(2);
                    assert_eq!(version, expected_version, "{what}");
                    assert_eq!(is_deleted, None, "{what}: the row names none");
                    assert!(!reason.is_empty(), "{what}");
                }
                other => panic!("{what}: expected IncompleteNode, got {other:?}"),
            }
        }
        assert!(
            matches!(
                map_change(&node_change("UPDATE", whole, Value::Null)),
                Ok(Some(RemoteApply::NodeUpsert { .. }))
            ),
            "the whole row maps"
        );

        // Without a sync_seq nothing can hold the row: an ordinary invalid change.
        let mut no_seq = node_change(
            "UPDATE",
            json!({ "id": "n1", "node_type": "text", "version": 2 }),
            Value::Null,
        );
        no_seq.errors = vec!["Error 413: Payload Too Large".into()];
        assert!(matches!(map_change(&no_seq), Err(MapError::Invalid(_))));
    }

    /// A delete reads only the id, which a cut record keeps, so it still applies; an
    /// edge row reported cut is skipped rather than applied without its properties.
    #[test]
    fn a_reported_cut_delete_applies_and_a_cut_edge_is_skipped() {
        let mut del = node_change("DELETE", Value::Null, json!({ "id": "gone" }));
        del.errors = vec!["Error 413: Payload Too Large".into()];
        assert!(
            matches!(map_change(&del), Ok(Some(RemoteApply::NodeDelete { id })) if id == "gone")
        );

        let mut edge = node_change(
            "INSERT",
            json!({ "id": "r1", "in_node": "p", "out_node": "c", "relationship_type": "has_child" }),
            Value::Null,
        );
        edge.table = "relationships".into();
        assert!(matches!(
            map_change(&edge),
            Ok(Some(RemoteApply::RelUpsert { .. }))
        ));
        edge.errors = vec!["Error 413: Payload Too Large".into()];
        assert!(matches!(map_change(&edge), Err(MapError::Invalid(_))));
    }

    #[test]
    fn node_delete_takes_id_from_old_record() {
        let apply = map_change(&node_change("DELETE", Value::Null, json!({"id": "gone"})))
            .unwrap()
            .unwrap();
        assert!(matches!(&apply, RemoteApply::NodeDelete { id } if id == "gone"));
        assert_eq!(apply.version(), None);
        assert_eq!(apply.sync_seq(), None);
    }

    #[test]
    fn negative_sync_seq_is_dropped() {
        let rec = json!({ "id": "x", "node_type": "text", "content": "", "properties": {}, "version": 1, "sync_seq": -5 });
        let apply = map_change(&node_change("INSERT", rec, Value::Null))
            .unwrap()
            .unwrap();
        assert_eq!(apply.sync_seq(), None);
    }

    #[test]
    fn synced_node_reports_live_upserts_only() {
        // A live node upsert carries (id, cloud_version) to record synced so the
        // push sweep won't re-upload a just-pulled node (#332 convergence).
        let live = map_change(&node_change(
            "INSERT",
            json!({ "id": "n1", "node_type": "text", "content": "", "properties": {}, "version": 7, "sync_seq": 3 }),
            Value::Null,
        ))
        .unwrap()
        .unwrap();
        assert_eq!(live.synced_node(), Some(("n1".to_string(), 7)));

        // A tombstone upsert is a delete-in-flight, not a sync — excluded so the
        // node isn't recorded synced while it's being removed.
        let tombstone = map_change(&node_change(
            "UPDATE",
            json!({ "id": "n2", "node_type": "text", "content": "", "properties": {}, "version": 5, "is_deleted": true }),
            Value::Null,
        ))
        .unwrap()
        .unwrap();
        assert_eq!(tombstone.synced_node(), None);

        // A hard delete carries nothing to sync — excluded.
        let del = map_change(&node_change("DELETE", Value::Null, json!({ "id": "n3" })))
            .unwrap()
            .unwrap();
        assert_eq!(del.synced_node(), None);
    }

    #[test]
    fn maps_relationship_insert_and_delete() {
        let rel = json!({"id": "r1", "in_node": "c1", "out_node": "n1", "relationship_type": "member_of"});
        let mut ins = node_change("INSERT", rel.clone(), Value::Null);
        ins.table = "relationships".into();
        let apply = map_change(&ins).unwrap().unwrap();
        assert!(
            matches!(&apply, RemoteApply::RelUpsert { rel } if rel.relationship_type == "member_of")
        );

        let mut del = node_change("DELETE", Value::Null, rel);
        del.table = "relationships".into();
        let apply = map_change(&del).unwrap().unwrap();
        assert!(matches!(&apply, RemoteApply::RelDelete { rel } if rel.id == "r1"));
    }

    /// The edge row's own age travels with it, from the replay select and the realtime
    /// record alike: the pull compares it with a move made here.
    #[test]
    fn a_relationship_carries_the_age_of_its_edge() {
        let rel: SupabaseRelationship = serde_json::from_value(serde_json::json!({
            "id": "e1", "in_node": "p", "out_node": "c", "relationship_type": "has_child",
            "properties": {}, "sync_seq": 3, "created_at": "2026-10-14T05:12:55.661745+00:00",
        }))
        .unwrap();
        assert_eq!(
            rel.created_at.map(|t| t.timestamp()),
            Some(1_791_954_775),
            "{rel:?}"
        );
        let bare: SupabaseRelationship = serde_json::from_value(serde_json::json!({
            "id": "e1", "in_node": "p", "out_node": "c", "relationship_type": "has_child",
        }))
        .unwrap();
        assert!(
            bare.created_at.is_none(),
            "an edge without a time is no evidence"
        );
        assert!(crate::pull::replay::REL_SELECT.contains("created_at"));
    }

    #[test]
    fn relationship_delete_with_pk_only_old_record_yields_by_id_delete() {
        // Realtime delivers only the PK on DELETE (REPLICA IDENTITY FULL is not
        // reflected in its payload), so the full decode fails on `in_node`. We fall
        // back to a by-id delete resolved against the apply-side endpoints
        // cache — NOT a skip, or move-to-root / unparent would never propagate.
        let mut del = node_change("DELETE", Value::Null, json!({"id": "r1"}));
        del.table = "relationships".into();
        assert!(
            matches!(map_change(&del).unwrap(), Some(RemoteApply::RelDeleteById { id }) if id == "r1")
        );
    }

    #[test]
    fn relationship_delete_with_no_id_is_skipped_not_errored() {
        // A DELETE old_record with neither endpoints nor an id (a Realtime hiccup
        // under a mass cascade) skips gracefully (Ok(None)) rather than erroring.
        let mut del = node_change("DELETE", Value::Null, json!({"foo": "bar"}));
        del.table = "relationships".into();
        assert!(map_change(&del).unwrap().is_none());
    }

    // Regression guard (ADR-045): the cloud `embeddings` table is no longer
    // synced or subscribed to. Even if an `embeddings` postgres_change somehow
    // arrives, the pull path must never apply it — embeddings are regenerated
    // locally, never replicated.
    #[test]
    fn embeddings_and_unknown_tables_are_ignored() {
        let mut emb = node_change("INSERT", json!({"id": "e1"}), Value::Null);
        emb.table = "embeddings".into();
        assert!(map_change(&emb).unwrap().is_none());

        let mut unknown = node_change("INSERT", json!({"id": "z"}), Value::Null);
        unknown.table = "widgets".into();
        assert!(map_change(&unknown).unwrap().is_none());
    }

    #[test]
    fn empty_table_or_bad_record_errors() {
        let mut empty = node_change("INSERT", json!({"id": "x"}), Value::Null);
        empty.table = "".into();
        assert!(map_change(&empty).is_err());

        // nodes INSERT with a record missing required fields → decode error.
        assert!(map_change(&node_change("INSERT", json!({"id": "x"}), Value::Null)).is_err());

        // nodes DELETE with no old_record id → error.
        assert!(map_change(&node_change("DELETE", Value::Null, json!({}))).is_err());
    }

    // ── apply loop ────────────────────────────────────────────────────────────

    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingApply {
        applied: Arc<Mutex<Vec<String>>>,
        /// Local version the stub claims each apply landed at. `None` models an
        /// apply that wrote no node row (edge / delete / gate-skipped upsert).
        landed: Option<u64>,
    }
    impl ApplySupabase for RecordingApply {
        fn apply(
            &self,
            change: RemoteApply,
        ) -> Pin<Box<dyn Future<Output = Result<Option<u64>>> + Send + '_>> {
            let applied = self.applied.clone();
            let landed = self.landed;
            Box::pin(async move {
                applied.lock().unwrap().push(change.id().to_string());
                Ok(landed)
            })
        }

        /// Recorded in the same list, so a test sees the order of both.
        fn refetch_node(
            &self,
            sync_seq: u64,
            _node_id: Option<String>,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            self.applied
                .lock()
                .unwrap()
                .push(format!("refetch@{sync_seq}"));
            Box::pin(async {})
        }
    }

    fn upsert_change(id: &str, version: i64) -> PostgresChange {
        node_change(
            "INSERT",
            json!({ "id": id, "node_type": "text", "content": "", "properties": {}, "version": version }),
            Value::Null,
        )
    }

    /// A soft-delete tombstone as Realtime delivers it: an **UPDATE** that sets
    /// `is_deleted` and leaves `version` exactly where the last content write left
    /// it — so `(id, version)` is identical to [`upsert_change`] at that version.
    fn tombstone_change(id: &str, version: i64) -> PostgresChange {
        node_change(
            "UPDATE",
            json!({ "id": id, "node_type": "text", "content": "", "properties": {}, "version": version, "is_deleted": true }),
            Value::Null,
        )
    }

    /// An edit of a long note as Realtime delivers it when the row is over its
    /// `max_record_bytes`: every short column, no `content`, and the error saying so.
    fn cut_change(id: &str, version: i64, sync_seq: i64, ts: &str) -> PostgresChange {
        let mut change = node_change(
            "UPDATE",
            json!({
                "id": id, "node_type": "text", "properties": {}, "version": version,
                "sync_seq": sync_seq, "lifecycle_status": "active", "is_deleted": false,
            }),
            json!({ "id": id }),
        );
        change.commit_timestamp = Some(ts.to_string());
        change.errors = vec!["Error 413: Payload Too Large".into()];
        change
    }

    /// A cut row is handed to the sink to fetch again, never applied; its commit time
    /// is still recorded, and the rows after it apply as usual.
    #[tokio::test]
    async fn loop_hands_a_cut_node_row_to_the_sink_to_fetch_instead_of_applying_it() {
        let echo = Arc::new(EchoGuard::new());
        let cloud_time = Arc::new(CloudTimeCache::new());
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            landed: Some(2),
        };
        let (tx, rx) = mpsc::channel(8);
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(
                rx,
                echo.clone(),
                cloud_time.clone(),
                apply,
                CancellationToken::new(),
            )
            .run(),
        );

        tx.send(PullEvent::Change(cut_change(
            "n1",
            2,
            101,
            "2026-10-24T10:05:00Z",
        )))
        .await
        .unwrap();
        tx.send(PullEvent::Change(upsert_change("n2", 2)))
            .await
            .unwrap();
        drop(tx);
        handle.await.unwrap();

        assert_eq!(
            *applied.lock().unwrap(),
            vec!["refetch@101".to_string(), "n2".to_string()]
        );
        assert!(
            !echo.is_local_echo("n1", 2),
            "nothing was written for the cut row, so no echo is armed for it"
        );
        assert_eq!(
            cloud_time.get_for_version("n1", 2),
            Some(
                DateTime::parse_from_rfc3339("2026-10-24T10:05:00Z")
                    .unwrap()
                    .with_timezone(&Utc)
            )
        );
    }

    /// The echo gate reads a cut row too: the cut copy of a content write this device
    /// pushed is skipped, with no fetch. A cut row at another version is fetched, and so
    /// is a cut tombstone at the very version we pushed: a tombstone keeps the version
    /// of the content write before it, so the match proves nothing for it.
    #[tokio::test]
    async fn loop_skips_a_cut_echo_of_our_own_push_but_fetches_other_cut_rows() {
        let echo = Arc::new(EchoGuard::new());
        // This device pushed n1 at v2.
        echo.record_cloud_write("n1", 2);
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            landed: None,
        };
        let (tx, rx) = mpsc::channel(8);
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(
                rx,
                echo,
                Arc::new(CloudTimeCache::new()),
                apply,
                CancellationToken::new(),
            )
            .run(),
        );

        const TS: &str = "2026-10-24T10:05:00Z";
        let mut peer_delete = cut_change("n1", 2, 103, TS);
        peer_delete.record["is_deleted"] = json!(true);
        for change in [
            cut_change("n1", 2, 101, TS), // our own push coming back: skipped
            cut_change("n1", 3, 102, TS), // a later write: fetched
            peer_delete,                  // a delete at our version: fetched
        ] {
            tx.send(PullEvent::Change(change)).await.unwrap();
        }
        drop(tx);
        handle.await.unwrap();

        assert_eq!(
            *applied.lock().unwrap(),
            vec!["refetch@102".to_string(), "refetch@103".to_string()]
        );
    }

    fn upsert_change_with_commit_timestamp(id: &str, version: i64, ts: &str) -> PostgresChange {
        let mut change = upsert_change(id, version);
        change.commit_timestamp = Some(ts.to_string());
        change
    }

    #[tokio::test]
    async fn loop_applies_changes_and_records_local_write() {
        let echo = Arc::new(EchoGuard::new());
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            landed: Some(3),
        };
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(
                rx,
                echo.clone(),
                Arc::new(CloudTimeCache::new()),
                apply,
                cancel.clone(),
            )
            .run(),
        );

        tx.send(PullEvent::Change(upsert_change("n1", 3)))
            .await
            .unwrap();
        // drop tx → channel closes → loop returns after draining.
        drop(tx);
        handle.await.unwrap();

        assert_eq!(*applied.lock().unwrap(), vec!["n1".to_string()]);
        // local write recorded ⇒ the domain event this local apply triggers is
        // recognised as our own echo and won't be re-pushed to cloud.
        assert!(echo.is_local_echo("n1", 3));
    }

    /// Regression: the local-echo cache must be keyed on the version the LOCAL row
    /// landed at, never on the cloud version the change carried.
    ///
    /// A sender that coalesced two keystrokes into one push moves cloud `4 → 6` in a
    /// single write. The receiver applies that as ONE local update, so its row lands
    /// at `5`, not `6`. Recording `6` would arm the echo cache with a version this
    /// user's own next edit walks straight onto — and the push path would then drop
    /// that genuine edit as a pull echo, permanently (the connect-heal sweep reads
    /// `local_v > synced_v` as false and never re-pushes it either).
    #[tokio::test]
    async fn loop_records_landed_local_version_not_cloud_version() {
        let echo = Arc::new(EchoGuard::new());
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            // Cloud jumped to 6; the local row landed at 5 (existing.version + 1).
            landed: Some(5),
        };
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(
                rx,
                echo.clone(),
                Arc::new(CloudTimeCache::new()),
                apply,
                cancel.clone(),
            )
            .run(),
        );

        tx.send(PullEvent::Change(upsert_change("n1", 6)))
            .await
            .unwrap();
        drop(tx);
        handle.await.unwrap();

        assert_eq!(*applied.lock().unwrap(), vec!["n1".to_string()]);
        // The write we actually made locally is suppressed as an echo …
        assert!(echo.is_local_echo("n1", 5));
        // … and the user's next edit — which takes the local row to 6, the cloud
        // version — is NOT mistaken for one.
        assert!(
            !echo.is_local_echo("n1", 6),
            "the cloud version must never be armed as a local echo: the user's own \
             next edit reaches it and would be silently dropped"
        );
    }

    /// An apply that wrote no node row (an edge, a delete, or an upsert the
    /// stale/LWW gate skipped) must arm no echo entry. The local row's current
    /// version can belong to an unpushed user edit, and suppressing that edit's push
    /// would lose it.
    #[tokio::test]
    async fn loop_records_no_echo_when_nothing_was_written() {
        let echo = Arc::new(EchoGuard::new());
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            landed: None,
        };
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(
                rx,
                echo.clone(),
                Arc::new(CloudTimeCache::new()),
                apply,
                cancel.clone(),
            )
            .run(),
        );

        tx.send(PullEvent::Change(upsert_change("n1", 4)))
            .await
            .unwrap();
        drop(tx);
        handle.await.unwrap();

        assert_eq!(*applied.lock().unwrap(), vec!["n1".to_string()]);
        assert!(!echo.is_local_echo("n1", 4));
        assert!(!echo.is_local_echo("n1", 3));
    }

    /// The mark the pull records for the connect-heal sweep lives in LOCAL version
    /// space (`find_unsynced_nodes` compares it against local versions), so it can
    /// never be the raw cloud number.
    #[test]
    fn synced_mark_version_never_exceeds_the_local_row() {
        // Cloud jumped 4 → 6; the local row landed at 5. Marking 6 would put the
        // node permanently out of the sweep's reach (local 6 > synced 6 is false
        // for the user's very next edit).
        assert_eq!(synced_mark_version(5, 6), 5);
        // Cloud and local in lockstep — the common case, unchanged.
        assert_eq!(synced_mark_version(7, 7), 7);
        // Local strictly ahead (a skipped apply over an unpushed local edit): the
        // mark stays at what the cloud actually holds, so the sweep still sees the
        // node as unsynced and pushes it.
        assert_eq!(synced_mark_version(9, 6), 6);
    }

    /// The apply loop records a node change's server `commit_timestamp`
    /// into the shared [`CloudTimeCache`] — the push-side conflict resolver's
    /// authoritative cloud time — even when the pull path has nothing else to
    /// do with the timestamp itself.
    #[tokio::test]
    async fn loop_records_commit_timestamp_into_cloud_time_cache() {
        let echo = Arc::new(EchoGuard::new());
        let cloud_time = Arc::new(CloudTimeCache::new());
        let apply = RecordingApply::default();
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(rx, echo, cloud_time.clone(), apply, cancel.clone()).run(),
        );

        tx.send(PullEvent::Change(upsert_change_with_commit_timestamp(
            "n1",
            3,
            "2026-06-03T10:05:00Z",
        )))
        .await
        .unwrap();
        drop(tx);
        handle.await.unwrap();

        assert_eq!(
            cloud_time.get_for_version("n1", 3),
            Some(
                DateTime::parse_from_rfc3339("2026-06-03T10:05:00Z")
                    .unwrap()
                    .with_timezone(&Utc)
            )
        );
        // A node with no commit_timestamp observed yet has no cache entry.
        assert_eq!(cloud_time.get_for_version("n2", 2), None);
    }

    #[tokio::test]
    async fn loop_skips_cloud_echo() {
        let echo = Arc::new(EchoGuard::new());
        // Pretend we just pushed n1@5 to cloud.
        echo.record_cloud_write("n1", 5);
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            landed: None,
        };
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(rx, echo, Arc::new(CloudTimeCache::new()), apply, cancel).run(),
        );

        tx.send(PullEvent::Change(upsert_change("n1", 5)))
            .await
            .unwrap(); // echo — must be skipped
        tx.send(PullEvent::Change(upsert_change("n2", 1)))
            .await
            .unwrap(); // genuine — applied
        drop(tx);
        handle.await.unwrap();

        assert_eq!(*applied.lock().unwrap(), vec!["n2".to_string()]);
    }

    /// A tombstone and a content write can be identical on `(id, version)` —
    /// `is_deleted` is the only thing that separates them, so anything keyed by
    /// version has to branch on it first.
    #[test]
    fn tombstone_is_distinguishable_from_a_content_write_at_the_same_version() {
        let content = map_change(&upsert_change("n1", 5)).unwrap().unwrap();
        let tombstone = map_change(&tombstone_change("n1", 5)).unwrap().unwrap();

        assert_eq!(content.id(), tombstone.id());
        assert_eq!(content.version(), tombstone.version());
        assert!(!content.is_node_tombstone());
        assert!(tombstone.is_node_tombstone());

        // A hard DELETE carries no version at all, so it never reaches the
        // version gate and is not a tombstone in this sense.
        let hard = map_change(&node_change("DELETE", Value::Null, json!({"id": "n1"})))
            .unwrap()
            .unwrap();
        assert!(!hard.is_node_tombstone());
        assert_eq!(hard.version(), None);
    }

    /// Regression: a **foreign** soft-delete tombstone that collides with this
    /// device's own last content push must still be applied.
    ///
    /// This device pushes content of X at v5, so `cloud_written[X] = 5` for the
    /// next five minutes. Inside that window a peer deletes X: the soft-delete
    /// PATCH sets `is_deleted` *without* bumping `version`, so Realtime broadcasts
    /// `{id: X, version: 5, is_deleted: true}` — the exact pair our own echo would
    /// carry. Gating that on the content-version namespace dropped the delete
    /// before apply, and nothing ever redelivered it: the next live change on any
    /// node advanced the cursor past the tombstone's `sync_seq`, and the reconnect
    /// replay only ever pulls `sync_seq > cursor`. X stayed alive and editable here
    /// permanently while the peer and the cloud considered it deleted.
    #[tokio::test]
    async fn loop_applies_foreign_tombstone_colliding_with_our_last_pushed_version() {
        let echo = Arc::new(EchoGuard::new());
        // Our own content push of X@5 — the entry the tombstone collides with.
        echo.record_cloud_write("X", 5);
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            // A tombstone apply writes no node row — the delete branch reports
            // `no_node`, so nothing lands in the local-version space.
            landed: None,
        };
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(rx, echo, Arc::new(CloudTimeCache::new()), apply, cancel).run(),
        );

        // The peer's delete of X, at our own recorded version — must be applied.
        tx.send(PullEvent::Change(tombstone_change("X", 5)))
            .await
            .unwrap();
        // The genuine echo of our own X@5 content push — must still be skipped,
        // so the fix doesn't reopen the loop the echo gate exists to close.
        tx.send(PullEvent::Change(upsert_change("X", 5)))
            .await
            .unwrap();
        drop(tx);
        handle.await.unwrap();

        assert_eq!(
            *applied.lock().unwrap(),
            vec!["X".to_string()],
            "the foreign tombstone applies exactly once; the content echo stays suppressed"
        );
    }

    /// The echo gate still suppresses a delete WE pushed — it just reads the
    /// delete namespace, which only our own `delete_node` writes to, instead of
    /// the version namespace a peer's tombstone can collide with.
    #[tokio::test]
    async fn loop_skips_our_own_delete_echo_but_not_a_peers() {
        let echo = Arc::new(EchoGuard::new());
        echo.record_cloud_delete("X", None); // we deleted X
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            landed: None, // a delete writes no node row
        };
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(rx, echo, Arc::new(CloudTimeCache::new()), apply, cancel).run(),
        );

        // Our echo — skipped.
        tx.send(PullEvent::Change(tombstone_change("X", 5)))
            .await
            .unwrap();
        // A peer's delete — applied.
        tx.send(PullEvent::Change(tombstone_change("Y", 2)))
            .await
            .unwrap();
        drop(tx);
        handle.await.unwrap();

        assert_eq!(*applied.lock().unwrap(), vec!["Y".to_string()]);
    }

    /// #1024: a late edit event (version at or below the cloud version this device's own
    /// delete took) for a note this device just deleted must not re-create it. A
    /// genuinely newer version (a re-created note) still applies.
    #[tokio::test]
    async fn loop_skips_a_late_edit_of_a_note_we_just_deleted_but_not_a_newer_one() {
        let echo = Arc::new(EchoGuard::new());
        echo.record_cloud_delete("X", Some(2)); // we deleted X; the cloud row stood at version 2
        let applied = Arc::new(Mutex::new(Vec::new()));
        let apply = RecordingApply {
            applied: applied.clone(),
            landed: Some(1),
        };
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(rx, echo, Arc::new(CloudTimeCache::new()), apply, cancel).run(),
        );
        tx.send(PullEvent::Change(upsert_change("X", 2)))
            .await
            .unwrap();
        tx.send(PullEvent::Change(upsert_change("X", 1)))
            .await
            .unwrap();
        tx.send(PullEvent::Change(upsert_change("Y", 2)))
            .await
            .unwrap();
        tx.send(PullEvent::Change(upsert_change("X", 3)))
            .await
            .unwrap();
        drop(tx);
        handle.await.unwrap();
        assert_eq!(
            *applied.lock().unwrap(),
            vec!["Y".to_string(), "X".to_string()],
            "the late edits of X (v2, v1) are skipped; another note and a newer X apply"
        );
    }

    #[tokio::test]
    async fn loop_stops_on_cancel() {
        let echo = Arc::new(EchoGuard::new());
        let apply = RecordingApply::default();
        let (_tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(
            SupabaseApplyLoop::new(
                rx,
                echo,
                Arc::new(CloudTimeCache::new()),
                apply,
                cancel.clone(),
            )
            .run(),
        );
        cancel.cancel();
        // returns promptly rather than blocking on recv.
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("loop did not stop on cancel")
            .unwrap();
    }
}
