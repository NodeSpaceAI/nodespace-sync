//! Pull-apply engine: writes decoded [`RemoteApply`] changes to the local DB.
//!
//! Owns the has_child sibling-order cache, the orphan-edge buffer, the
//! local-only recovered-items log, and the LWW/stale-echo gate that decides
//! whether an incoming cloud upsert should actually be written locally.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use nodespace_core::services::node_service::extract_mentions;
use nodespace_core::{InsertPosition, NodeService, NodeServiceError, NodeUpdate};
use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};

/// Safety cap on the live orphan-edge buffer (see [`DaemonApply::pending_edges`]).
/// An edge whose endpoint node never arrives (e.g. the node is outside this user's
/// access, or was deleted) would otherwise sit buffered for the daemon's lifetime.
/// Bounded well above any realistic in-flight backlog; on overflow the oldest is
/// dropped with a warning rather than growing without limit.
const MAX_PENDING_EDGES: usize = 50_000;

/// Apply-side cache for has_child edges seen on pull (epic #162).
#[derive(Default)]
pub struct EdgeCache {
    /// Cloud `order` (fractional sibling index) keyed by `(parent, child)` (S2).
    /// Local edge orders are assigned independently by the fractional calculator,
    /// so they don't equal the sender's floats — this remembers each child's
    /// authoritative cloud order so an arriving edge is placed *after* the local
    /// sibling whose cloud order is the greatest one below it, reproducing the
    /// sender's sibling order.
    order: HashMap<(String, String), f64>,
    /// Deterministic cloud edge `id` → `(parent, child)` (S4 / #105). Supabase
    /// Realtime delivers only the PK on DELETE (REPLICA IDENTITY FULL is not
    /// reflected in its payload), so a relationship DELETE can't carry endpoints —
    /// this resolves the id (recorded on every upsert) back to them.
    endpoints: HashMap<String, (String, String)>,
}

/// Reconnect replay re-applies every edge, so a cold cache (restart) refills
/// before it matters.
pub type OrderCache = Arc<Mutex<EdgeCache>>;

/// Per-user **local-only** recovered-items log (core#1303 population). When a
/// conflict-loss is about to overwrite a genuine local edit on apply, the superseded
/// content is snapshotted here — one JSON object per line. It stays on THIS device
/// (never synced — collaborators must not see another user's superseded edit); a
/// future desktop viewer reads it back. Loser-preservation, not silent drop.
pub fn recovery_log_path(user_id: &str) -> anyhow::Result<std::path::PathBuf> {
    use anyhow::Context;
    let home = std::env::var("HOME").context("HOME unset; cannot resolve recovery-log path")?;
    Ok(std::path::PathBuf::from(home)
        .join(".nodespace")
        .join(format!("recovered-items-{user_id}.jsonl")))
}

/// Process-global recovery-log path, set once at daemon startup so the free-function
/// apply path can record without threading it through every call site.
static RECOVERY_LOG: std::sync::OnceLock<Option<std::path::PathBuf>> = std::sync::OnceLock::new();

/// Initialise the recovery-log path for this daemon's user (first set wins).
pub fn init_recovery_log(user_id: &str) {
    let _ = RECOVERY_LOG.set(recovery_log_path(user_id).ok());
}

/// Append one superseded local edit to the recovery log. Best-effort: a recovery
/// failure (or an uninitialised log, e.g. in a unit test) must never break sync.
fn record_recovered_item(
    node_id: &str,
    superseded_content: &str,
    superseded_modified_at: DateTime<Utc>,
    winning_content: &str,
    winning_modified_at: DateTime<Utc>,
) {
    let Some(Some(path)) = RECOVERY_LOG.get() else {
        return;
    };
    let line = serde_json::json!({
        "node_id": node_id,
        "superseded_content": superseded_content,
        "superseded_modified_at": superseded_modified_at.to_rfc3339(),
        "winning_content": winning_content,
        "winning_modified_at": winning_modified_at.to_rfc3339(),
        "recovered_at": Utc::now().to_rfc3339(),
    })
    .to_string();
    use std::io::Write as _;
    let appended = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut f| writeln!(f, "{line}"));
    match appended {
        Ok(()) => {
            info!(node_id, log = %path.display(), "recovered-items: snapshotted superseded local edit before LWW overwrite")
        }
        Err(e) => warn!(node_id, error = %e, "recovered-items: append failed (sync unaffected)"),
    }
}

/// Pull-apply: write a decoded [`RemoteApply`] to the local DB via a
/// `sync-service`-tagged NodeService so the resulting domain event is L1-skipped
/// on push. Also advances the in-memory `sync_seq` cursor on each applied node
/// upsert (persisted on the next reconnect — see `run_reconnect_replay`).
pub struct DaemonApply {
    pub ns: Arc<NodeService>,
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    /// has_child edges whose endpoint node hadn't landed yet when the edge
    /// arrived. The `nodes` and `relationships` realtime streams are independent,
    /// so an edge can beat its node — `create_parent_edge` then fails and (before
    /// this) the edge was dropped on the floor, leaving the child ORPHANED and
    /// invisible under its parent (e.g. a date-page line typed in the other window
    /// that never appears here). Buffered as `(child, parent)` and retried when
    /// the missing node lands. Replaces the never-implemented T10 sweep.
    pub pending_edges: Arc<Mutex<Vec<(String, String)>>>,
    /// Authoritative cloud sibling order for has_child edges (epic #162 / S2).
    pub order_cache: OrderCache,
}

impl ApplySupabase for DaemonApply {
    fn apply(
        &self,
        change: RemoteApply,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + '_>> {
        let ns = self.ns.clone();
        let sync_state = self.sync_state.clone();
        let pending_edges = self.pending_edges.clone();
        let order_cache = self.order_cache.clone();
        Box::pin(async move {
            // Steady-state apply: log-and-continue on failure rather than tearing
            // down the long-running subscription.
            let seq = change.sync_seq();
            let applied = apply_change(&ns, &pending_edges, &order_cache, change)
                .await
                .is_ok();
            // Advance the cursor only on a SUCCESSFUL apply, so a failed live
            // change isn't skipped — the next reconnect replays from a cursor that
            // never passed it. In-memory only (monotonic via set_sync_cursor);
            // persisting per change would thrash the state file under bursts — the
            // reconnect path flushes it.
            if applied {
                if let Some(s) = seq {
                    sync_state.lock().await.set_sync_cursor(s);
                }
            }
            Ok(())
        })
    }
}

/// Does this change carry a node deletion (a soft-delete tombstone upsert or a
/// hard `nodes` DELETE)? Used by the from-0 *gained* replay (#202) to skip
/// deletes: that path is additive and RLS-wide, and `apply_change`'s delete
/// branch is ungated (delete always wins), so applying a delete there can wipe a
/// live local node still reachable via another collection. Deletes belong on the
/// cursor/live path, which gates and scopes them.
pub fn is_node_delete(change: &RemoteApply) -> bool {
    matches!(change, RemoteApply::NodeUpsert { node } if node.is_deleted)
        || matches!(change, RemoteApply::NodeDelete { .. })
}

/// Apply one remote change. `Ok(true)` = durably applied; `Ok(false)` = deferred
/// (a `has_child` edge whose endpoint hasn't landed, buffered for retry — NOT yet
/// in the DB, so a cursor must not advance past it); `Err(())` = hard failure.
/// Returns `Err(())` only when a **node** upsert/delete fails — so the reconnect
/// replay can stop advancing the cursor past an unapplied row (a failed row is
/// retried next reconnect, never skipped forever). Relationship-apply failures
/// are logged but return `Ok` (they carry no `sync_seq`, and an edge can
/// legitimately race ahead of its node rows).
pub async fn apply_change(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<Vec<(String, String)>>>,
    order_cache: &OrderCache,
    change: RemoteApply,
) -> Result<bool, ()> {
    match change {
        RemoteApply::NodeUpsert { node } => {
            // Tombstone (ADR-042 / #193): a soft-deleted cloud row arrives here as
            // an upsert (Realtime UPDATE, or a `sync_seq > cursor` catch-up row).
            // A delete WINS over any concurrent local edit, so remove the local
            // node unconditionally — no version / modified_at gate. This is the
            // only path that delivers a delete to a peer that was offline or had a
            // concurrent edit (the upsert-only catch-up never carried a hard
            // DELETE). The superseded local edit is preserved to the local-only
            // Recovered-Items log first, so the text is recoverable (the node is
            // not).
            if node.is_deleted {
                if let Some(existing) = ns.get_node(&node.id).await.ok().flatten() {
                    if !existing.content.is_empty() {
                        record_recovered_item(
                            &node.id,
                            &existing.content,
                            existing.modified_at,
                            "(node deleted)",
                            node.modified_at,
                        );
                    }
                    if let Err(e) = ns.delete_node(&node.id, existing.version).await {
                        error!(node_id = %node.id, error = %e, "apply: tombstone delete failed");
                        return Err(());
                    }
                }
                return Ok(true);
            }
            let core = node.to_core_node();
            if let Err(e) = apply_node_upsert(ns, &core.id, &core, core.version).await {
                error!(node_id = %core.id, error = %e, "apply: node upsert failed");
                return Err(());
            }
            // Re-derive this node's outgoing mentions from its content (epic #162 /
            // S5). Mentions are a pure function of content (`nodespace://<id>`) and
            // are never replicated as edges — the receiver reproduces them locally,
            // the same derivation the editor does, so backlinks stay consistent.
            reconcile_mentions(ns, &core.id, &core.content).await;
            // The node just landed — retry any has_child edges that arrived ahead
            // of it (referencing it as child OR parent) and were buffered, so an
            // orphaned child finally attaches under its parent in this window.
            drain_pending_edges(ns, pending_edges, order_cache, &core.id).await;
        }
        RemoteApply::NodeDelete { id } => {
            if let Some(existing) = ns.get_node(&id).await.ok().flatten() {
                if let Err(e) = ns.delete_node(&id, existing.version).await {
                    error!(node_id = %id, error = %e, "apply: node delete failed");
                    return Err(());
                }
            }
        }
        RemoteApply::RelUpsert { rel } if rel.relationship_type == "has_child" => {
            // TEXT id columns: in_node/out_node ARE the local ids (date-page parent
            // `2026-06-08` etc.) — no symbolic restore needed (ADR-037 / #119).
            let parent = rel.in_node.clone();
            let child = rel.out_node.clone();
            // Remember the deterministic edge id → endpoints so a later PK-only
            // realtime DELETE for this edge can be resolved (S4 / #105).
            order_cache
                .lock()
                .await
                .endpoints
                .insert(rel.id.clone(), (parent.clone(), child.clone()));
            // The sender's authoritative sibling order (epic #162 / S2). Absent on
            // legacy edges → apply_has_child falls back to append-at-end.
            let order = rel.properties.get("order").and_then(|v| v.as_f64());
            if let Err(e) = apply_has_child(ns, order_cache, &parent, &child, order).await {
                // Node and relationship realtime streams are independent — the edge
                // can beat its node rows. Buffer it and retry when the missing node
                // lands (drain_pending_edges), instead of dropping it and leaving
                // the child orphaned / invisible under its parent forever.
                debug!(parent = %parent, child = %child, error = %e, "apply: create_parent_edge failed (node not landed yet) — buffering edge for retry");
                let mut buf = pending_edges.lock().await;
                if buf.len() >= MAX_PENDING_EDGES {
                    // Drop the oldest rather than grow without bound — its node has
                    // almost certainly never coming (inaccessible/deleted).
                    let dropped = buf.remove(0);
                    warn!(cap = MAX_PENDING_EDGES, dropped_child = %dropped.0, "apply: pending-edge buffer full — dropped oldest orphan");
                }
                buf.push((child, parent));
                return Ok(false); // deferred — buffered, not durably applied
            }
        }
        // A remote has_child edge DELETE (a node moved/unparented on another
        // device) → remove the local edge so the child detaches here too (#105).
        // Best-effort: a missing local edge (already gone, or never landed) is a
        // no-op. Endpoints are raw TEXT ids (#119), matching the local ids.
        RemoteApply::RelDelete { rel } if rel.relationship_type == "has_child" => {
            detach_has_child(ns, &rel.in_node, &rel.out_node).await;
        }
        // PK-only realtime DELETE (the common case — see EdgeCache::endpoints):
        // resolve the deterministic edge id to its endpoints and detach. An id not
        // in the cache (never applied this session, or not a has_child edge) is a
        // no-op; the relationship sweep reconciles it on the next reconnect.
        RemoteApply::RelDeleteById { id } => {
            let endpoints = order_cache.lock().await.endpoints.get(&id).cloned();
            match endpoints {
                Some((parent, child)) => detach_has_child(ns, &parent, &child).await,
                None => {
                    debug!(edge_id = %id, "apply: has_child edge delete (by id) — endpoints not cached, skipping")
                }
            }
        }
        // member_of (collection membership). The desktop app resolves a
        // collection's contents from its members' `member_of` edges, so a
        // recipient that only got node CONTENT (NodeUpsert never carries the edge)
        // renders every collection empty — clicking a synced collection shows
        // nothing (#233). Reproduce the edge locally so membership is browsable.
        //
        // Direction: the cloud stores member_of as in_node=collection,
        // out_node=member; core stores it reversed (source=member,
        // target=collection — sqlite_store: "in_node = child/member, out_node =
        // parent/collection"). So map out_node→source, in_node→target.
        // `create_relationship` validates the target is a collection node and is
        // idempotent (a re-pulled or self-echoed edge is a no-op); the empty
        // edge_data takes the atomic auto-order `add_to_collection` path. This is
        // echo-safe both ways: `pushable_edge_row` deliberately skips member_of
        // (it's written by the atomic node insert, not as a separate edge), and
        // the apply NodeService is `sync-service`-tagged so the emitted event is
        // L1-dropped by the push consumer.
        RemoteApply::RelUpsert { rel } if rel.relationship_type == "member_of" => {
            let member = rel.out_node.clone();
            let collection = rel.in_node.clone();
            if let Err(e) = ns
                .create_relationship(&member, "member_of", &collection, serde_json::json!({}))
                .await
            {
                // The node replay runs to completion before this sweep, so on a
                // full catch-up both endpoints are already present. A failure here
                // means a live member_of edge beat its node (or its collection):
                // hold the cursor (Ok(false)) so the next reconnect re-pulls it
                // once the node has landed, exactly as has_child buffering does.
                debug!(member = %member, collection = %collection, error = %e, "apply: member_of edge create failed (endpoint not landed yet) — deferring");
                return Ok(false);
            }
        }
        // A remote member_of DELETE (a node left / was removed from a collection
        // elsewhere) → drop the local edge so the collection's contents match.
        // Best-effort: a missing local edge is a no-op. Endpoints mirror the
        // create mapping (member = out_node, collection = in_node).
        RemoteApply::RelDelete { rel } if rel.relationship_type == "member_of" => {
            if let Err(e) = ns
                .delete_relationship(&rel.out_node, "member_of", &rel.in_node)
                .await
            {
                debug!(member = %rel.out_node, collection = %rel.in_node, error = %e, "apply: member_of edge delete — local edge absent, skipping");
            }
        }
        // mentions/custom edges aren't routed through the sync apply path.
        RemoteApply::RelUpsert { .. } | RemoteApply::RelDelete { .. } => {}
    }
    Ok(true)
}

/// Re-derive `src`'s outgoing mentions from its (just-applied) content so backlinks
/// propagate across devices WITHOUT replicating mention edges (epic #162 / S5).
/// Mentions are a pure function of content; this mirrors the editor's local
/// `sync_mentions`. Best-effort: `create_mention` validates both endpoints exist,
/// so a mention to a not-yet-synced target is skipped and reconciled on `src`'s
/// next content sync. Mentions are never pushed (pushable_edge_row skips them) and
/// the pull applies via a sync-tagged NodeService, so this creates no echo.
async fn reconcile_mentions(ns: &Arc<NodeService>, src: &str, content: &str) {
    let desired: std::collections::HashSet<String> =
        extract_mentions(content).into_iter().collect();
    let existing: std::collections::HashSet<String> = match ns.get_mentions(src).await {
        Ok(m) => m.into_iter().collect(),
        Err(_) => return,
    };
    if desired == existing {
        return; // fast path — the overwhelmingly common no-change case
    }
    for target in desired.difference(&existing) {
        if target == src {
            continue; // create_mention rejects self-references
        }
        // Err = target absent (FK) or a self/root guard — best-effort skip.
        let _ = ns.create_mention(src, target).await;
    }
    for target in existing.difference(&desired) {
        let _ = ns.delete_mention(src, target).await;
    }
}

/// Remove the local has_child edge `parent → child` (a remote unparent / move-to-
/// root). Best-effort: an absent local edge (already gone, or never landed) is a
/// no-op. Endpoints are raw TEXT ids (#119), matching the local ids.
async fn detach_has_child(ns: &Arc<NodeService>, parent: &str, child: &str) {
    if let Err(e) = ns.delete_relationship(parent, "has_child", child).await {
        debug!(parent = %parent, child = %child, error = %e, "apply: has_child edge delete — local edge absent, skipping");
    }
}

/// Where the sender's cloud `order` says `child` belongs among `parent`'s children.
enum Placement {
    /// Directly after this local sibling (its cloud order is the greatest below).
    After(String),
    /// At the front — used ONLY when every sibling's order is known and all exceed
    /// `child`'s, i.e. we are confident it is genuinely first.
    Beginning,
    /// Position can't be determined confidently (no order, or some siblings have an
    /// unknown cloud order). For a NEW edge → append at the end (the #77-safe
    /// fallback — never guess Beginning); for an EXISTING edge → leave it put.
    Uncertain,
}

/// Attach `child` under `parent` via a has_child edge, positioned by the sender's
/// authoritative cloud `order` so the receiver reproduces the sibling order (epic
/// #162 / S2) — create, insert-in-middle, and reorder all arrive as a has_child
/// upsert carrying the new order.
///
/// Crucially this only **repositions an existing edge when it is actually out of
/// place**. The realtime stream echoes a device's OWN edge back to it, and the
/// originator's order cache doesn't hold the orders of its locally-created
/// siblings — so blindly re-placing on every upsert would yank a just-typed line
/// to the top on the device that created it (the Enter-jumps-to-top regression).
async fn apply_has_child(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    parent: &str,
    child: &str,
    order: Option<f64>,
) -> Result<(), NodeServiceError> {
    let key = (parent.to_string(), child.to_string());
    // Effective order = the incoming one (remembered for later reorders / buffered
    // retries) or a previously-remembered one (a buffered edge re-applied by
    // drain_pending_edges passes order=None but its order is already cached).
    let effective_order = {
        let mut cache = order_cache.lock().await;
        if let Some(o) = order {
            cache.order.insert(key.clone(), o);
        }
        cache.order.get(&key).copied()
    };

    let children = ns.get_children(parent).await.unwrap_or_default();
    let already_child = children.iter().any(|c| c.id == child);

    // Decide the target placement from the cloud order + the cloud orders we know
    // for the *other* local children.
    let placement = match effective_order {
        Some(o) => {
            let cache = order_cache.lock().await;
            let siblings: Vec<_> = children.iter().filter(|c| c.id != child).collect();
            let cached: Vec<(String, f64)> = siblings
                .iter()
                .filter_map(|c| {
                    cache
                        .order
                        .get(&(parent.to_string(), c.id.clone()))
                        .map(|co| (c.id.clone(), *co))
                })
                .collect();
            match cached
                .iter()
                .filter(|(_, co)| *co < o)
                .max_by(|a, b| a.1.total_cmp(&b.1))
            {
                Some((sib, _)) => Placement::After(sib.clone()),
                // No known sibling sits below it: only call it "first" when EVERY
                // sibling's order is known (else an uncached sibling could really
                // precede it — the source of the jump-to-top bug).
                None if !cached.is_empty() && cached.len() == siblings.len() => {
                    Placement::Beginning
                }
                None => Placement::Uncertain,
            }
        }
        None => Placement::Uncertain,
    };

    if already_child {
        // Reposition only if the edge is genuinely mis-placed — otherwise no-op, so
        // a device's own echoed edge (and any already-correct edge) is left alone.
        let idx = children.iter().position(|c| c.id == child);
        let current_pred = idx
            .filter(|&i| i > 0)
            .and_then(|i| children.get(i - 1))
            .map(|c| c.id.clone());
        let needs_move = match &placement {
            Placement::After(sib) => current_pred.as_deref() != Some(sib.as_str()),
            Placement::Beginning => current_pred.is_some(),
            Placement::Uncertain => false,
        };
        if !needs_move {
            return Ok(());
        }
    }

    // Resolve to an InsertPosition. Uncertain → append after the last sibling (the
    // #77-safe "never Beginning with no hint" fallback) for a new edge; an existing
    // edge already returned above.
    let last_sibling = children
        .iter()
        .rfind(|c| c.id != child)
        .map(|c| c.id.clone());
    let position = match &placement {
        Placement::After(sib) => InsertPosition::After(sib),
        Placement::Beginning => InsertPosition::Beginning,
        Placement::Uncertain => match &last_sibling {
            Some(sib) => InsertPosition::After(sib),
            None => InsertPosition::End,
        },
    };
    ns.create_parent_edge(child, parent, position).await
}

/// A node just landed — retry any buffered has_child edges that reference it (as
/// child OR parent). An edge still not applicable (its *other* endpoint also
/// hasn't landed) is re-buffered until that node arrives too.
async fn drain_pending_edges(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<Vec<(String, String)>>>,
    order_cache: &OrderCache,
    node_id: &str,
) {
    let ready: Vec<(String, String)> = {
        let mut buf = pending_edges.lock().await;
        if buf.is_empty() {
            return;
        }
        let mut ready = Vec::new();
        let mut rest = Vec::new();
        for (child, parent) in buf.drain(..) {
            if child == node_id || parent == node_id {
                ready.push((child, parent));
            } else {
                rest.push((child, parent));
            }
        }
        *buf = rest;
        ready
    };
    for (child, parent) in ready {
        // order=None → apply_has_child reuses the order it cached when the edge was
        // first attempted (before it buffered), so a re-applied edge keeps its slot.
        if let Err(e) = apply_has_child(ns, order_cache, &parent, &child, None).await {
            debug!(parent = %parent, child = %child, error = %e, "apply: buffered edge still not applicable — re-buffering");
            pending_edges.lock().await.push((child, parent));
        } else {
            debug!(parent = %parent, child = %child, "apply: attached buffered has_child edge after node landed");
        }
    }
}

/// Decide whether an incoming cloud upsert should be SKIPPED rather than written
/// locally. Pure so the LWW tie-break is unit-testable (#189):
///
/// - local **strictly ahead** in version ⇒ skip (stale re-delivery).
/// - version **tie** ⇒ Last-Writer-Wins by `modified_at`: skip when local is at
///   least as recent (our own echo when the times are equal, or a concurrent local
///   edit that should win on the push side when local is newer); apply only when
///   the cloud row is **strictly newer**. The old `local.version >= cloud` gate
///   skipped *every* tie, stranding the offline-reconnect loser (B's unpushed edit
///   and A's cloud edit are the same version) on its losing content forever.
/// - local **behind** ⇒ apply (normal catch-up).
fn skip_cloud_upsert(
    local_version: i64,
    local_modified_at: DateTime<Utc>,
    cloud_version: i64,
    cloud_modified_at: DateTime<Utc>,
) -> bool {
    if local_version > cloud_version {
        return true;
    }
    if local_version == cloud_version {
        return local_modified_at >= cloud_modified_at;
    }
    false
}

/// Apply a node Upsert with a single retry on the narrow race between `get_node`
/// and the subsequent write, plus a stale-echo / virtual-date guard. Operates
/// purely on the local NodeService (backend-agnostic), so it is reused verbatim
/// from the SurrealDB path.
pub async fn apply_node_upsert(
    ns: &Arc<NodeService>,
    id: &str,
    core: &nodespace_core::Node,
    cloud_version: i64,
) -> Result<(), NodeServiceError> {
    // Apply ALL cloud-replicated fields, not just content — a remote edit that
    // changed only `properties` (or `node_type`) would otherwise be dropped while
    // the version still bumped, silently losing the change. `lifecycle_status` is
    // replicated so trash/archive crosses devices (epic #162 / S7). `title` stays
    // local-only (derived) — the tenant schema doesn't carry it.
    let update = || NodeUpdate {
        content: Some(core.content.clone()),
        properties: Some(core.properties.clone()),
        node_type: Some(core.node_type.clone()),
        lifecycle_status: Some(core.lifecycle_status.clone()),
        ..Default::default()
    };
    match ns.get_node(id).await.ok().flatten() {
        Some(existing) => {
            // NodeService synthesises a *virtual* date node for YYYY-MM-DD ids
            // not yet persisted (content == id, version 1). Treat that as "row
            // absent" for the stale-echo gate or the date page would never get
            // written and any has_child onto it would fail.
            let is_virtual_date = existing.node_type == "date" && existing.content == existing.id;

            // Stale / echo / LWW gate (#189): skip a re-delivery (local strictly
            // ahead) or our own echo (version tie + same `modified_at`). On a
            // version TIE with a strictly-newer cloud `modified_at`, APPLY — this is
            // the offline-reconnect convergence fix: when B's unpushed edit and A's
            // cloud edit land at the same version, the old `>=` gate skipped forever
            // and B stayed stranded on its losing content. A locally-NEWER edit on a
            // tie is still skipped here so the push-side LWW can defend/rebase it.
            if !is_virtual_date
                && skip_cloud_upsert(
                    existing.version,
                    existing.modified_at,
                    cloud_version,
                    core.modified_at,
                )
            {
                debug!(node_id = %id, local_v = existing.version, cloud_v = cloud_version, "apply: skip (stale / echo / local-newer on version tie)");
                return Ok(());
            }
            // We're applying. On a version TIE with differing content, a genuine
            // local edit is being superseded by the LWW winner — snapshot it to the
            // local-only recovery log before it's overwritten (core#1303), so the
            // loser's content is preserved rather than silently dropped.
            if existing.version == cloud_version && existing.content != core.content {
                record_recovered_item(
                    id,
                    &existing.content,
                    existing.modified_at,
                    &core.content,
                    core.modified_at,
                );
            }
            match ns.update_node(id, existing.version, update()).await {
                Ok(_) => Ok(()),
                Err(e) if is_node_not_found_error(&e) => {
                    ns.create_node(core.clone()).await.map(|_| ())
                }
                Err(e) => Err(e),
            }
        }
        None => match ns.create_node(core.clone()).await {
            Ok(_) => Ok(()),
            Err(e) if is_already_exists_error(&e) => {
                let Some(existing) = ns.get_node(id).await.ok().flatten() else {
                    return Err(e);
                };
                ns.update_node(id, existing.version, update())
                    .await
                    .map(|_| ())
            }
            Err(e) => Err(e),
        },
    }
}

/// True when `e` is SurrealDB's duplicate-id "already exists" failure (wrapped
/// textually as `QueryFailed`). Requires both distinctive fragments so unrelated
/// `QueryFailed`s don't trigger the retry.
fn is_already_exists_error(e: &NodeServiceError) -> bool {
    let NodeServiceError::QueryFailed(msg) = e else {
        return false;
    };
    msg.contains("Database record") && msg.contains("already exists")
}

/// True when the error means "the row this update targeted does not exist" —
/// typed `NodeNotFound`, or the store-level `QueryFailed("Node not found: …")`
/// (raised when `get_node` returned a virtual date row).
fn is_node_not_found_error(e: &NodeServiceError) -> bool {
    if matches!(e, NodeServiceError::NodeNotFound { .. }) {
        return true;
    }
    let NodeServiceError::QueryFailed(msg) = e else {
        return false;
    };
    msg.starts_with("Node not found:")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use nodespace_core::{Node, SqliteStore};

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn skip_cloud_upsert_lww_tiebreak() {
        let older = ts("2026-06-16T10:00:00+00:00");
        let newer = ts("2026-06-16T10:05:00+00:00");
        // Local strictly ahead in version ⇒ skip (stale re-delivery).
        assert!(skip_cloud_upsert(3, newer, 2, older));
        // Local behind ⇒ apply (normal catch-up).
        assert!(!skip_cloud_upsert(1, newer, 2, older));
        // Version TIE, cloud strictly newer ⇒ APPLY — the offline-reconnect fix
        // (old `>=` gate skipped this and stranded the loser forever).
        assert!(!skip_cloud_upsert(2, older, 2, newer));
        // Version TIE, local strictly newer ⇒ skip (push-side LWW defends/rebases
        // the local edit; never let an older cloud row clobber a newer local one).
        assert!(skip_cloud_upsert(2, newer, 2, older));
        // Version TIE, equal modified_at (our own echo) ⇒ skip.
        assert!(skip_cloud_upsert(2, older, 2, older));
    }

    #[test]
    fn gained_replay_treats_only_deletes_as_deletes() {
        use nodespace_sync::pull::supabase::{SupabaseNode, SupabaseRelationship};
        // #202: the from-0 gained replay must skip deletes (tombstone upserts +
        // hard node deletes) so it can't wipe a live local node reachable via
        // another collection. Live node upserts and edges must NOT be skipped.
        let node_json = |is_deleted: bool| -> Box<SupabaseNode> {
            Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "n1",
                    "node_type": "text",
                    "version": 2,
                    "is_deleted": is_deleted,
                }))
                .unwrap(),
            )
        };

        // Deletes → skipped.
        assert!(is_node_delete(&RemoteApply::NodeUpsert {
            node: node_json(true)
        }));
        assert!(is_node_delete(&RemoteApply::NodeDelete { id: "n1".into() }));

        // Live content → applied (not a delete).
        assert!(!is_node_delete(&RemoteApply::NodeUpsert {
            node: node_json(false)
        }));
        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e1",
                "in_node": "p",
                "out_node": "n1",
                "relationship_type": "has_child",
            }))
            .unwrap(),
        );
        assert!(!is_node_delete(&RemoteApply::RelUpsert { rel }));
    }

    /// #233: a pulled `member_of` edge must be reproduced locally so the desktop
    /// app's collection view (which lists `get_collection_members`) shows the
    /// member — and a `member_of` DELETE must remove it. Direction: the cloud
    /// stores in_node=collection / out_node=member; the local edge is the reverse,
    /// so `get_collection_members(collection)` (WHERE out_node = collection) finds it.
    #[tokio::test]
    async fn apply_member_of_populates_then_clears_collection() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let pending_edges = Arc::new(Mutex::new(Vec::new()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // Both endpoints already landed (the node replay runs before the edge
        // sweep): a "collection" node and a member text node.
        ns.create_node(Node::new_with_id(
            "coll".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "doc".into(),
            "text".into(),
            "a document".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let rel = |kind: &str| -> Box<SupabaseRelationship> {
            Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "e1",
                    "in_node": "coll",   // cloud: in = collection
                    "out_node": "doc",   // cloud: out = member
                    "relationship_type": kind,
                }))
                .unwrap(),
            )
        };

        // Upsert: the member shows up in the collection (the UI's exact query).
        let applied = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelUpsert {
                rel: rel("member_of"),
            },
        )
        .await
        .unwrap();
        assert!(
            applied,
            "member_of upsert with both endpoints present applies"
        );
        // `get_related_nodes(coll, member_of, "in")` runs the identical SQL to the
        // app's `get_collection_members` (JOIN ON in_node WHERE out_node = coll).
        let members = ns
            .get_related_nodes("coll", "member_of", "in")
            .await
            .unwrap();
        assert_eq!(members.len(), 1, "the collection now lists its member");
        assert_eq!(members[0].id, "doc");

        // Delete: the member is removed from the collection.
        apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelDelete {
                rel: rel("member_of"),
            },
        )
        .await
        .unwrap();
        assert!(
            ns.get_related_nodes("coll", "member_of", "in")
                .await
                .unwrap()
                .is_empty(),
            "member_of delete clears the collection membership"
        );
    }

    /// A `member_of` edge whose member node hasn't landed yet must defer
    /// (`Ok(false)`) so the reconnect sweep holds its cursor and re-pulls it —
    /// never silently drop the membership.
    #[tokio::test]
    async fn apply_member_of_defers_when_endpoint_missing() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let pending_edges = Arc::new(Mutex::new(Vec::new()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // Collection present, member node NOT yet applied.
        ns.create_node(Node::new_with_id(
            "coll".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e1",
                "in_node": "coll",
                "out_node": "missing-doc",
                "relationship_type": "member_of",
            }))
            .unwrap(),
        );
        let applied = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelUpsert { rel },
        )
        .await
        .unwrap();
        assert!(
            !applied,
            "a member_of edge whose member is absent defers (holds the cursor)"
        );
    }
}
