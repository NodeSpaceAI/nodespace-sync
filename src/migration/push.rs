//! Push primitives: the per-item write helpers behind the live push and the
//! connect-heal sweep. Postgres RLS and `member_of` edges decide who sees a node, so a
//! local node reaches the cloud through the atomic `insert_node_with_member_of` RPC
//! and its `has_child` edges are pushed after it.

use std::collections::HashSet;

use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt};
use nodespace_core::{Node, NodeService};
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use crate::built_in_policy::Verdict as BuiltInVerdict;
use crate::chat_policy::Subject;
use crate::push::postgrest::{
    InsertNodeOutcome, ParentEdge, PostgrestWriter, WriteOutcome, SQLSTATE_UNIQUE_VIOLATION,
};
use crate::push::supabase::{edge_id, local_parent_edge_wins, LocalParent};
use crate::push::PUSH_CONCURRENCY;

/// Whether a local node id can be migrated to the cloud `nodes` table.
///
/// Now that `nodes.id` is `TEXT` (ADR-037), every node with a non-empty id
/// is migratable: date pages (`YYYY-MM-DD`), core-schema slugs (`ai-chat`), and
/// UUIDs all round-trip natively. The old UUID-only gate stranded every date
/// page's daily notes on Core→Sync upgrade — exactly the content makes
/// representable in cloud — so it's removed. An empty id is non-pushable (the
/// cloud PK is `NOT NULL` and the daemon always supplies the real id), and so is
/// the settings singleton: it is per-device state and never leaves the device
/// (ADR-083 §2; see [`crate::device_local`]).
pub fn is_migratable_id(id: &str) -> bool {
    !id.is_empty() && !crate::device_local::is_settings_node(id)
}

/// The cloud `nodes` row for a local node — identical shape to the live push
/// path's `build_fetch` (`title` stays local: it's derived). The sweep is the
/// primary upload path for everything created before consent (EnableSync), so
/// its row must carry the same shared state the live path replicates:
/// `lifecycle_status` (a node trashed pre-consent must not upload as active)
/// and `modified_at` (the LWW tie-break key — without it the cloud timestamp is
/// server-defaulted and true LWW degrades to local-wins).
pub fn node_row(node: &Node) -> Value {
    // Strip localOnly (machine-bound / content-risk) properties before the row
    // leaves this device (ADR-061 §6/§7). This is the single shared row builder
    // for EVERY push path — live push and connect-heal sweep
    // — so no path can leak them (e.g. a PTY capture's raw transcript / session id).
    let mut properties = node.properties.clone();
    crate::local_only::strip_for_push(&node.node_type, &mut properties);
    // The marks a database converted from the subtypes keeps are inert and never sent.
    let properties = crate::node_kinds::without_retired_marks(&properties).into_owned();
    // Core cannot remove a stored key, so a node whose state was moved to its bare key (or
    // that a database not yet moved still holds) can carry the prefixed key too: only the
    // bare key is sent, the bare value winning.
    let properties = crate::node_kinds::without_prefixed_state(&properties).into_owned();
    // A person carries no Sync state; the `auth_status` an earlier build stored is never sent.
    let properties = crate::node_kinds::without_dead_person_state(&properties).into_owned();
    // A definition kept on the row is sent fresh by the writer, never from the stored copy.
    let properties = crate::declarations::without_declarations(&properties).into_owned();
    json!({
        "id": node.id,
        "node_type": node.node_type,
        "content": node.content,
        "properties": properties,
        "version": node.version,
        "lifecycle_status": node.lifecycle_status,
        "modified_at": node.modified_at.to_rfc3339(),
    })
}

/// What happened when pushing one node — distinguished so the caller can tell a
/// benign re-run skip apart from a real RLS drop (a lost node).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodePushOutcome {
    /// Newly inserted into cloud.
    Pushed,
    /// A row with this id was already in cloud (`23505`). The node is present —
    /// but this push wrote **nothing** to it, so its cloud content is untouched
    /// and may differ from the local row. The caller decides how to reconcile;
    /// it must not be recorded as a completed push.
    AlreadyPresent,
    /// RLS rejected the insert (0 rows) — the node did **not** land. A real drop
    /// the caller must surface, not bucket with benign skips.
    RlsRejected,
}

/// Ids whose refusal this process has already reported.
static REPORTED_REFUSALS: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
    std::sync::Mutex::new(None);

/// True the first time this process sees `id` refused, false afterwards.
pub fn first_refusal_report(id: &str) -> bool {
    let mut guard = REPORTED_REFUSALS.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .get_or_insert_with(Default::default)
        .insert(id.to_string())
}

/// Push one node: a root via the atomic node+`member_of` insert into `collection`, a
/// node under a parent with its `has_child` link in one insert (a parent not in the
/// workspace yet is a [`crate::push::postgrest::ParentNotInCloud`] error: nothing is
/// sent, and the sweep offers the node again once the parent has landed).
///
/// A `23505` duplicate-PK means a row with this id is already in cloud — reported
/// as `AlreadyPresent` (never as a push), so a re-run after a partial push is
/// safe and a caller holding diverged local content can reconcile it.
pub async fn push_node(
    ns: &NodeService,
    writer: &PostgrestWriter,
    jwt: &str,
    node: &Node,
    collection: &str,
) -> Result<NodePushOutcome> {
    // A person node is never inserted through the node RPC: the cloud refuses every
    // one of them there (people arrive only through the sign-in bind and add_person).
    // When the cloud already holds this id (the bind created the owner's person with
    // the local id), it is present and the caller reconciles it, silently.
    if crate::node_kinds::is_person(&node.node_type)
        && matches!(writer.probe_node(jwt, &node.id).await, Ok(Some(_)))
    {
        debug!(node_id = %node.id, "push: person already present in the workspace — cloud row untouched");
        return Ok(NodePushOutcome::AlreadyPresent);
    }
    // Only a root is filed into `collection` (ADR-059 section 2); a node under a
    // parent takes no membership edge and goes in with its has_child edge. A failed
    // parent lookup is an error, retried later.
    let parent = LocalParent::from_lookup(ns.get_parent(&node.id).await.map(|p| p.map(|n| n.id)));
    // The collection the note is filed into on this device, so the insert files it in the
    // same transaction: sent unfiled and filed by a later write, a note of a restricted
    // collection is readable by an excluded member in between.
    let landing = crate::push::resolve_landing_collection(ns, &node.id, collection).await?;
    // A node under a parent goes in with its parent link (the sibling order stored here),
    // so it is never in the workspace without it.
    let order = crate::push::local_parent_order(ns, &parent, &node.id).await;
    match writer
        .insert_new_node(
            jwt,
            &node_row(node),
            landing.as_deref().unwrap_or_default(),
            node.version,
            &parent,
            order,
        )
        .await
    {
        Ok(InsertNodeOutcome::Inserted { .. }) => Ok(NodePushOutcome::Pushed),
        Ok(InsertNodeOutcome::AlreadyPresent) => {
            debug!(node_id = %node.id, "push: node already present (23505) — cloud row untouched");
            Ok(NodePushOutcome::AlreadyPresent)
        }
        Ok(InsertNodeOutcome::RlsRejected) => {
            // The sweep offers the node again every pass: say so once per process, with
            // the id, and keep the repeats at debug level.
            if first_refusal_report(&node.id) {
                warn!(node_id = %node.id, node_type = %node.node_type, "the cloud refused this node — not uploaded; it is offered again on later sweeps without further reports until the daemon restarts");
            } else {
                debug!(node_id = %node.id, "push: node insert RLS-rejected again — not uploaded");
            }
            Ok(NodePushOutcome::RlsRejected)
        }
        // Not a statement about access: surfaces as an error so the sweep retries.
        Ok(InsertNodeOutcome::PermissionDenied) => {
            anyhow::bail!("node insert denied (42501 without an RLS policy message)")
        }
        // A duplicate primary key surfaced as an error instead of the 409 the
        // writer classifies (an unexpected status carrying the SQLSTATE) — same
        // meaning: the row is present and unwritten.
        Err(e) if e.to_string().contains(SQLSTATE_UNIQUE_VIOLATION) => {
            debug!(node_id = %node.id, "push: node already present (23505)");
            Ok(NodePushOutcome::AlreadyPresent)
        }
        Err(e) => Err(e),
    }
}

/// The concrete AI-chat node types. `ai-chat` itself is an abstract base that is
/// never instantiated; a chat is an `ai-chat-native` or an `ai-chat-pty` node.
const AI_CHAT_TYPES: [&str; 2] = ["ai-chat-native", "ai-chat-pty"];

/// Is `node_type` a concrete AI-chat type?
pub fn is_ai_chat_type(node_type: &str) -> bool {
    AI_CHAT_TYPES.contains(&node_type)
}

/// Push the `has_child` edges from `parent_id` to each of its local children,
/// using the deterministic [`edge_id`] so re-runs are idempotent
/// (`insert_relationship` treats a `23505` as success). Returns the number of
/// edges written. Call only after every node is pushed, so both endpoints exist.
///
/// `parent_id` is read straight from THIS device's local graph (via
/// `ns.get_children`), so — unlike the version-gated node push above — there is
/// no ambiguity about what the child's local parent currently is. But a child can
/// arrive here without ever having been edited (a pure move never bumps
/// `nodes.version`, so it never enters `find_unsynced_nodes` and never goes
/// through the OCC/LWW reconcile that repairs a moved-and-edited node's edge).
/// Insert-only was therefore never enough on its own: pushing `has_child(parent,
/// child)` for a child the cloud already has under a DIFFERENT parent adds a
/// second live edge without ever retiring the first one, permanently.
///
/// `retire_stale_parents` gates the backstop that closes that gap: for each
/// child, additionally list every OTHER live `has_child` edge the cloud holds
/// into it (via [`PostgrestWriter::parent_edges`]) and retire (delete) any whose
/// own `created_at` this child's LOCAL parent edge's `modified_at` strictly
/// postdates ([`local_parent_edge_wins`]) — the same evidence-or-decline rule
/// the connect-heal reconcile uses for a node that DID get edited, so a peer's
/// own concurrent, not-yet-pulled move is never silently reverted. See
/// `PostgrestWriter::parent_edges`'s doc comment for why the cloud side reads
/// `created_at`, not `modified_at` — the `relationships` table has no
/// `modified_at` column at all. Pass `true` for the connect-heal sweep, where
/// stale cloud edges are the whole point of this function existing. Pass
/// `false` for a bulk push into a fresh tenant, which can never have a pre-existing
/// edge to retire, so the extra per-child probe would only slow it down.
///
/// Each of the child's OTHER stale cloud edges is judged independently
/// ([`plan_edge_write`]): one being undecidable does not stop a DIFFERENT,
/// unambiguously-stale edge from being retired. Whether THIS device's own edge
/// gets written, though, still depends on every stale edge clearing — see
/// [`EdgeWritePlan::RetireOnly`] for why writing alongside an undecidable one is
/// the wrong call here specifically (unlike the live push/connect-heal path,
/// this backstop only ever runs opportunistically as a side effect of sweeping
/// some OTHER child's parent, not on a periodic full-tree pass, so there is no
/// guaranteed later pass to clean up a duplicate it created).
///
/// Children are processed with bounded concurrency (`PUSH_CONCURRENCY`),
/// not sequentially — see the comment inside this function for why each
/// child's decide-then-write sequence is safe to run alongside its siblings'.
///
/// The per-child in-flight bound is supplied by the
/// caller. Each child's decide-then-write sequence holds one `limiter` permit for
/// its whole duration, so sharing ONE semaphore across concurrent calls (the
/// orchestrator's per-parent fan-out) bounds the TOTAL in-flight edge work — a
/// child issues one request at a time, so permits equal in-flight requests —
/// instead of letting the parent-level and child-level fan-outs multiply.
///
/// The permit is taken inside each child's future and never held by the parent's
/// future, so nesting under an outer `buffer_unordered` cannot deadlock.
pub async fn push_children_edges_limited(
    ns: &NodeService,
    writer: &PostgrestWriter,
    jwt: &str,
    parent_id: &str,
    retire_stale_parents: bool,
    limiter: &Semaphore,
) -> Result<usize> {
    push_children_edges_skipping(
        ns,
        writer,
        jwt,
        parent_id,
        retire_stale_parents,
        limiter,
        &HashSet::new(),
    )
    .await
}

/// [`push_children_edges_limited`] leaving out every child in `skip_children` (nodes the
/// cloud does not hold yet, whose link the foreign key would refuse and fail the pass).
pub async fn push_children_edges_skipping(
    ns: &NodeService,
    writer: &PostgrestWriter,
    jwt: &str,
    parent_id: &str,
    retire_stale_parents: bool,
    limiter: &Semaphore,
    skip_children: &HashSet<String>,
) -> Result<usize> {
    // A chat is never a parent in the cloud, and nothing under one crosses: the whole
    // pass is skipped for it (ADR-085 §3).
    if !writer.chat_gate().permits(Subject::Id(parent_id)).await {
        return Ok(0);
    }
    // Neither is a device-only item (or a parent the local store could not classify): the
    // cloud holds none, so an edge from or to one would fail its foreign key.
    let parent_is_seeded_root = match writer.built_in_gate().judge_node(parent_id).await {
        // A seeded root syncs, but what is filed beneath it is the device's own body
        // (ADR-106): only a seeded root nested under it (which syncs) keeps its edge.
        BuiltInVerdict::Clear => {
            writer.built_in_gate().is_seed_root_id(parent_id).await == Some(true)
        }
        BuiltInVerdict::BuiltIn => return Ok(0),
        // Not a decision to skip quietly: the caller logs it and the pass is retried.
        BuiltInVerdict::Unknown => {
            return Err(anyhow!(
                "could not read the local store to classify {parent_id}; its edges are not pushed"
            ))
        }
    };
    let children = ns
        .get_children(parent_id)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;

    // Each child's decide-then-write sequence (probe, insert, optional delete)
    // is self-contained: `plan_edge_write` decides purely from THAT child's own
    // cloud parent edges, never from a sibling's. The sibling `order` value
    // written below is each child's stored order, read before the
    // fan-out, rather than from write order, so it round-trips identically no
    // matter which child's network round-trip happens to land first. That
    // makes it safe to fan the children out with the same bounded concurrency
    // the OUTER loop across DIFFERENT parents already uses
    // (`buffer_unordered(PUSH_CONCURRENCY)` in nodespaced-sync's orchestrator —
    // the same shared constant) —
    // closing the gap where a parent with many children paid up to 3
    // sequential round-trips (probe, insert, conditional delete) PER CHILD.
    //
    // `ns`/`writer` are cheap, Arc-backed clones (see `PostgrestWriter`'s and
    // `NodeService`'s own doc comments) and `jwt`/`parent_id` are short-lived
    // owned strings — cloning one set per child keeps every task's captures
    // fully owned, so nothing borrows across `buffer_unordered`.
    //
    // A hard error from one child's edge insert still surfaces as THIS call's
    // `Err` — the same contract the pre-concurrency sequential loop had, which
    // callers that push with `retire_stale_parents: false` rely on to abort
    // the whole pass via `.context(...)?`. The one difference
    // concurrency introduces: sequentially, an error stopped every LATER child
    // from ever being attempted; concurrently, up to `PUSH_CONCURRENCY`
    // children may already be in flight by the time one child's error is
    // noticed. Every write here is idempotent (deterministic edge id,
    // `sync_seq`-guarded delete), so a retried pass after the error surfaces
    // converges the same way regardless.
    //
    // Materialise owned (order, id) pairs before streaming so the stream
    // carries no borrowed lifetimes (avoids a higher-ranked-lifetime
    // inference failure — same reason nodespaced-sync's orchestrator does the
    // same before its own `buffer_unordered` passes).
    //
    // A person-owned parent can hold a built-in child (a custom item filed under a
    // seeded one's sibling, a seed reconcile): that edge stays local, as the live push
    // decides for the same edge.
    let mut owned: Vec<(f64, String)> = Vec::new();
    for (position, child) in children.iter().enumerate() {
        if skip_children.contains(&child.id)
            || !writer.chat_gate().permits_child_of_clear_parent(child)
            || (parent_is_seeded_root && !crate::built_in_policy::is_seed_root(child))
            || writer.built_in_gate().judge_child_of_clear_parent(child) != BuiltInVerdict::Clear
        {
            continue;
        }
        owned.push((
            stored_child_order(ns, parent_id, &child.id, position).await,
            child.id.clone(),
        ));
    }
    // The order this pass writes is the one stored on this device for each link, the same
    // value the live push sends, so the cloud and every peer hold exactly what is stored
    // here. Rewriting only what differs keeps a restart from making the cloud send every
    // peer a changed row for nothing.
    let order_in_sync = retire_stale_parents && {
        // The read is one request in flight like any child's, so it holds a permit too.
        let _permit = limiter
            .acquire()
            .await
            .expect("edge-push limiter is never closed");
        cloud_sibling_order_matches(writer, jwt, parent_id, &owned).await
    };
    // This device's name goes on every link written, so it is not applied back here.
    let origin = crate::push::postgrest::own_edge_origin(writer.known_edges()).await;
    let outcomes: Vec<Result<usize>> = stream::iter(owned)
        .map(|(order, child_id)| {
            let ns = ns.clone();
            let origin = origin.clone();
            let writer = writer.clone();
            let jwt = jwt.to_string();
            let parent_id = parent_id.to_string();
            async move {
                // Held until this child's probe/insert/delete sequence finishes.
                // The semaphore is never closed, so acquire cannot fail.
                let _permit = limiter
                    .acquire()
                    .await
                    .expect("edge-push limiter is never closed");
                push_one_child_edge(
                    &ns,
                    &writer,
                    &jwt,
                    &parent_id,
                    (order, origin.as_deref()),
                    &child_id,
                    match (retire_stale_parents, order_in_sync) {
                        (false, _) => StaleParentBackstop::Off,
                        (true, false) => StaleParentBackstop::On,
                        (true, true) => StaleParentBackstop::OnOrderInSync,
                    },
                )
                .await
            }
        })
        // Stream width only; the shared `limiter` permit above is the real in-flight bound.
        .buffer_unordered(PUSH_CONCURRENCY)
        .collect()
        .await;

    let mut pushed = 0;
    for outcome in outcomes {
        pushed += outcome?;
    }
    Ok(pushed)
}

/// Whether the stale-parent backstop runs for a child's edge, and whether the cloud was
/// found to list the parent's children in the local order already.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StaleParentBackstop {
    Off,
    On,
    OnOrderInSync,
}

/// One child's full decide-then-write sequence for the has_child edge-delete
/// backstop — the per-child body `push_children_edges_limited` fans out concurrently.
/// Returns `Ok(1)` when this device's own `has_child` edge was newly written
/// this call, `Ok(0)` when it was skipped (non-migratable id), declined
/// (`EdgeWritePlan::RetireOnly`), or RLS-rejected, and `Err` only when the edge
/// INSERT itself errored (the retire-loop's deletes are best-effort and never
/// propagate — see the loop below).
async fn push_one_child_edge(
    ns: &NodeService,
    writer: &PostgrestWriter,
    jwt: &str,
    parent_id: &str,
    // The order stored here for the link, and this device's name for it.
    (order, origin): (f64, Option<&str>),
    child_id: &str,
    backstop: StaleParentBackstop,
) -> Result<usize> {
    // Skip edges to non-migratable children (symbolic/date ids) — their node
    // wasn't pushed, and the cloud `relationships` endpoints are UUID.
    if !is_migratable_id(child_id) {
        return Ok(0);
    }

    // Decide BEFORE writing anything: whether to write this device's own
    // edge at all, and which of the child's OTHER cloud edges (if any) this
    // device has evidence to retire regardless — see `plan_edge_write`.
    let plan = if backstop == StaleParentBackstop::Off {
        EdgeWritePlan::Write
    } else {
        plan_edge_write(
            ns,
            writer,
            jwt,
            parent_id,
            child_id,
            order,
            backstop == StaleParentBackstop::OnOrderInSync,
        )
        .await
    };
    // A write over a stale parent edge is a move made on this device: say when, so the
    // cloud's arrival time (long after the move for a device that was offline) is not
    // what another device's move is compared against.
    let moved_at = match &plan {
        EdgeWritePlan::WriteAndRetire(_) | EdgeWritePlan::WriteNew => {
            crate::push::supabase::local_parent_edge_time(
                ns,
                writer.known_edges().map(|state| &**state),
                child_id,
            )
            .await
            .ok()
            .flatten()
        }
        // Writing the order again over an edge that is already this move: the edge keeps
        // the time its move was made, which the write would otherwise erase.
        EdgeWritePlan::Reorder(kept) => *kept,
        _ => None,
    };
    let (should_write, stale_edges) = match plan {
        EdgeWritePlan::Write | EdgeWritePlan::WriteNew | EdgeWritePlan::Reorder(_) => {
            (true, Vec::new())
        }
        EdgeWritePlan::WriteAndRetire(stale) => (true, stale),
        EdgeWritePlan::RetireOnly(stale) => (false, stale),
        EdgeWritePlan::InPlace => (false, Vec::new()),
    };

    let mut pushed = 0;
    if should_write {
        // The sibling `order` is the value stored on this device for the link (the live
        // path's edge row carries the same), so the receiver stores exactly it and the
        // children stay in the order they have here.
        let mut properties = json!({ "order": order });
        if let Some(at) = moved_at {
            properties["moved_at"] = json!(at.to_rfc3339());
        }
        let mut edge = json!({
            "id": edge_id(parent_id, child_id, "has_child"),
            "in_node": parent_id,
            "out_node": child_id,
            "relationship_type": "has_child",
            "properties": properties,
        });
        crate::push::supabase::stamp_edge_origin(&mut edge, origin);
        match writer.insert_relationship(jwt, &edge).await? {
            WriteOutcome::Applied { .. } => pushed += 1,
            WriteOutcome::NotApplied => {
                warn!(parent = %parent_id, child = %child_id, "push: edge insert RLS-rejected");
                // Nothing landed under this parent — retiring the child's
                // OTHER cloud edge(s) now would leave it parentless in the
                // cloud, so skip the backstop for this child entirely.
                return Ok(pushed);
            }
        }
    }
    // A `RetireOnly` plan means the child already has a live cloud parent
    // (the undecidable edge this device declined to touch), so retiring the
    // OTHER, unambiguously-stale edges here — with no insert above at all —
    // cannot leave it parentless.

    for stale_edge in stale_edges {
        let stale_id = edge_id(&stale_edge.in_node, child_id, "has_child");
        // Guarded on `sync_seq`, not `created_at`: an ordinary UPSERT
        // re-affirming this SAME edge (a peer's legitimate re-push)
        // bumps `sync_seq` without touching `created_at`, so a
        // `created_at` guard would still match and delete a peer's
        // just-reconfirmed edge out from under it. `ParentEdge::sync_seq`
        // is always present here (the parser drops any row missing one —
        // see `parse_parent_edges_response`), so there is no `None` arm
        // to handle.
        match writer
            .delete_relationship_if_sync_seq(
                jwt,
                &stale_id,
                &stale_edge.in_node,
                child_id,
                stale_edge.sync_seq,
            )
            .await
        {
            Ok(WriteOutcome::Applied { .. }) => {
                info!(
                    parent = %parent_id,
                    child = %child_id,
                    stale_parent = %stale_edge.in_node,
                    "push sweep: retired a stale has_child edge left by an untracked offline move"
                );
                crate::push::supabase::forget_held_parent_edge(
                    writer,
                    &stale_edge.in_node,
                    child_id,
                )
                .await;
            }
            // The guard caught a race (the row's sync_seq moved — most
            // likely a peer re-affirming or itself retiring it — or the
            // row is already gone) since `plan_edge_write`'s snapshot —
            // safe to leave alone: either it was already retired by
            // whatever changed it, or it is no longer the stale edge this
            // decision was made about.
            Ok(WriteOutcome::NotApplied) => debug!(
                parent = %parent_id,
                child = %child_id,
                stale_parent = %stale_edge.in_node,
                "push sweep: stale has_child edge changed or vanished since the probe — delete guard declined, leaving it for next pass"
            ),
            Err(e) => warn!(
                child = %child_id,
                stale_parent = %stale_edge.in_node,
                error = %e,
                "push sweep: stale has_child edge delete errored — will retry next pass"
            ),
        }
    }
    Ok(pushed)
}

/// The order stored on this device for the link `parent_id` -> `child_id`; `position` (0-based,
/// counted as 1-based) when the store cannot say (the link is not there, or the read
/// failed), which is the value an unread link has always been sent with.
async fn stored_child_order(
    ns: &NodeService,
    parent_id: &str,
    child_id: &str,
    position: usize,
) -> f64 {
    match ns
        .store()
        .get_relationship_record(parent_id, child_id, "has_child")
        .await
    {
        Ok(Some(record)) => record.properties.get("order").and_then(Value::as_f64),
        _ => None,
    }
    .unwrap_or((position + 1) as f64)
}

/// Whether the cloud already holds every one of `owned` under `parent_id` at the order
/// stored here. Any child the cloud does not show, a different value or a failed read says
/// no, and the caller then writes the stored orders.
async fn cloud_sibling_order_matches(
    writer: &PostgrestWriter,
    jwt: &str,
    parent_id: &str,
    owned: &[(f64, String)],
) -> bool {
    let cloud = match writer.child_edge_orders(jwt, parent_id).await {
        Ok(orders) => orders,
        Err(e) => {
            debug!(parent = %parent_id, error = %e, "push sweep: sibling orders in the cloud unreadable — writing the stored orders");
            return false;
        }
    };
    owned.iter().all(|(order, child_id)| {
        cloud
            .get(child_id)
            .is_some_and(|o| (o - order).abs() < 1e-9)
    })
}

/// What `push_children_edges_limited` should do for one child, decided by
/// [`plan_edge_write`] before anything is written.
enum EdgeWritePlan {
    /// No divergence found (or the backstop is disabled) — write this device's
    /// own edge, nothing to retire.
    Write,
    /// The cloud already holds this device's parent edge and only the sibling order
    /// differs (a reorder, not a move). Carries the time the edge says its move was made,
    /// so writing the new order does not drop it.
    Reorder(Option<DateTime<Utc>>),
    /// The cloud holds no parent edge for the child at all: this device's is the first.
    /// Written like [`Self::Write`], and stamped with when it was made.
    WriteNew,
    /// Every stale cloud edge found has evidence (per [`local_parent_edge_wins`])
    /// that this device's local move supersedes it. Write this device's own
    /// edge AND retire all of them — carried whole (not just `in_node`) so the
    /// retire step can guard its DELETE on the same `sync_seq` this decision was
    /// made from. Never empty: this variant is only produced when the stale set
    /// was non-empty and every edge in it cleared.
    WriteAndRetire(Vec<ParentEdge>),
    /// At least one stale cloud edge is undecidable (a tie, missing evidence, or
    /// the cloud edge is strictly newer — likely a peer's own, not-yet-pulled
    /// move). Do NOT write this device's own edge this pass: the undecidable
    /// edge may be a peer's genuinely current parent, and writing our own belief
    /// alongside it would leave the child under two live cloud parents at once
    /// with no guarantee this backstop — which only ever runs opportunistically,
    /// never on a periodic full-tree sweep — revisits the child again to clean
    /// that up. Still carries (and `push_children_edges_limited` still retires) every
    /// OTHER stale edge that DOES have clear evidence: declining on one
    /// undecidable edge is no reason to also leave a genuinely-stale, unrelated
    /// edge in place. May be empty when every stale edge found was undecidable.
    RetireOnly(Vec<ParentEdge>),
    /// The cloud already holds exactly this edge (same parent, same sibling order) and
    /// no other parent edge for the child: writing it again would change nothing but the
    /// row's sequence number, which every peer then receives and applies again.
    InPlace,
}

/// The edge-delete backstop's decision step for one child of `parent_id`. See
/// [`push_children_edges_limited`]'s doc comment for why this check exists at all.
///
/// Best-effort by design (matches the rest of this module's ADR-052 posture): a
/// failed probe or a failed local read degrades to [`EdgeWritePlan::Write`] —
/// the pre-backstop behavior — rather than blocking the (overwhelmingly common,
/// non-conflicted) edge push on a transient error.
async fn plan_edge_write(
    ns: &NodeService,
    writer: &PostgrestWriter,
    jwt: &str,
    parent_id: &str,
    child_id: &str,
    order: f64,
    order_in_sync: bool,
) -> EdgeWritePlan {
    let cloud_edges = match writer.parent_edges(jwt, child_id).await {
        Ok(edges) => edges,
        Err(e) => {
            warn!(child = %child_id, error = %e, "push sweep: parent-edges probe failed — writing the edge without the stale-parent backstop this pass");
            return EdgeWritePlan::Write;
        }
    };
    // The overwhelming common case: the cloud already agrees (or has no edge yet
    // besides the one about to be written). No local read, no further requests.
    let in_place = cloud_edges.iter().any(|e| {
        e.in_node == parent_id
            && (order_in_sync || e.order.is_some_and(|o| (o - order).abs() < 1e-9))
    });
    let same_parent_edge = cloud_edges.iter().find(|e| e.in_node == parent_id).cloned();
    let stale: Vec<_> = cloud_edges
        .into_iter()
        .filter(|e| e.in_node != parent_id)
        .collect();
    if stale.is_empty() {
        return if in_place {
            EdgeWritePlan::InPlace
        } else if let Some(edge) = same_parent_edge {
            // The cloud's edge for this parent only differs in its order: a reorder, which
            // must not be stamped as a move.
            EdgeWritePlan::Reorder(edge.moved_at)
        } else {
            EdgeWritePlan::WriteNew
        };
    }
    // This device's parent edge is one it got from the cloud: the cloud has another
    // parent edge for the child, so ANOTHER device moved it and this one did not. Its
    // edge time (also bumped by a reorder or by applying the edge) is no evidence of a
    // move made here, and the other device's edge stands.
    let local_edge_is_the_clouds = match writer.known_edges() {
        Some(state) => !crate::push::supabase::local_parent_edge_is_local_only(
            &*state.lock().await,
            &crate::push::supabase::LocalParent::Under(parent_id.to_string()),
            child_id,
        ),
        None => false,
    };
    if local_edge_is_the_clouds {
        debug!(
            parent = %parent_id,
            child = %child_id,
            "push sweep: the local parent edge is the cloud's own and the cloud now holds another — a peer moved the child, leaving it alone"
        );
        return EdgeWritePlan::RetireOnly(Vec::new());
    }
    let local_edge_modified_at = match crate::push::supabase::local_parent_edge_time(
        ns,
        writer.known_edges().map(|state| &**state),
        child_id,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => {
            warn!(child = %child_id, error = %e, "push sweep: local parent-edge read failed — writing the edge without the stale-parent backstop this pass");
            return EdgeWritePlan::Write;
        }
    };
    let mut retire = Vec::with_capacity(stale.len());
    let mut undecidable = false;
    for edge in stale {
        // Compares when this device MOVED the child under its parent (the live push
        // records it; a same-parent reorder is not a move, see
        // `local_parent_edge_time`) against cloud `created_at` (when this cloud row was
        // last (re)created — immune to a cloud-side reorder, see
        // `CloudNodeProbe::parent_edge_created_at`'s doc comment). A move this device
        // never saw (made while the sync was not running) falls back to the local
        // edge's own `modified_at`, which a reorder also stamps.
        //
        // Declines on a tie or missing evidence, same as the reconcile path — see
        // `local_parent_edge_wins`'s doc comment for why guessing local is the
        // unsafe direction. A declined edge is left OUT of the retire set, and
        // ALSO marks the whole decision undecidable (see `EdgeWritePlan::RetireOnly`)
        // — but a declined edge does NOT stop some OTHER, unambiguously-stale
        // edge found in the same batch from being retired.
        if local_parent_edge_wins(local_edge_modified_at, edge.at()) {
            retire.push(edge);
        } else {
            undecidable = true;
            debug!(
                parent = %parent_id,
                child = %child_id,
                cloud_parent = %edge.in_node,
                "push sweep: cloud parent edge is newer, tied, or evidence is missing — declining to write this device's own edge this pass, but still retiring any other unambiguously-stale edge"
            );
        }
    }
    if undecidable {
        EdgeWritePlan::RetireOnly(retire)
    } else {
        EdgeWritePlan::WriteAndRetire(retire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_row_matches_the_live_push_shape() {
        let node = Node::new_with_id(
            "n1".into(),
            "text".into(),
            "hello".into(),
            json!({"k": "v"}),
        );
        let row = node_row(&node);
        assert_eq!(row["id"], "n1");
        assert_eq!(row["node_type"], "text");
        assert_eq!(row["content"], "hello");
        assert_eq!(row["properties"]["k"], "v");
        assert_eq!(row["version"], 1);
        // Shared state the live path replicates must be carried by the sweep
        // too — it is the primary upload path for pre-consent content.
        assert_eq!(row["lifecycle_status"], node.lifecycle_status);
        assert_eq!(
            row["modified_at"],
            Value::String(node.modified_at.to_rfc3339())
        );
        // Derived-local fields must NOT be sent (PGRST204 on the unknown column).
        assert!(row.get("title").is_none());
    }

    /// A row is built in the one wire shape: Sync's state stays under its bare key, and
    /// the marks a database converted from the subtypes keeps in place of a bucket (core
    /// cannot remove a stored key) are never sent.
    #[test]
    fn node_row_carries_the_bare_state_and_never_a_retired_mark() {
        for mark in [Value::Null, Value::Bool(false)] {
            let node = Node::new_with_id(
                "c1".into(),
                "collection".into(),
                "Team".into(),
                json!({
                    "collection": { "owner_person_id": "p-1" },
                    crate::node_kinds::LEGACY_SYNC_COLLECTION: mark,
                }),
            );
            let row = node_row(&node);
            assert_eq!(row["node_type"], "collection");
            assert_eq!(
                row["properties"],
                json!({ "collection": { "owner_person_id": "p-1" } })
            );
            assert!(crate::node_kinds::retired_shape("collection", &row["properties"]).is_none());
        }
        let person = Node::new_with_id(
            "p1".into(),
            "person".into(),
            String::new(),
            json!({ "person": { "first_name": "Ada" }, crate::node_kinds::LEGACY_SYNC_PERSON: null }),
        );
        assert_eq!(
            node_row(&person)["properties"],
            json!({ "person": { "first_name": "Ada" } })
        );
    }

    /// A person carries no Sync state: the `auth_status` an earlier build stored on it (bare or
    /// prefixed) is never sent, and the rest of the person goes as it was.
    #[test]
    fn node_row_never_carries_a_persons_dead_auth_status() {
        for dead in [
            json!({ "auth_status": "bound" }),
            json!({ "plugin:auth_status": "bound" }),
            json!({ "plugin:auth_status": "local", "auth_status": "bound" }),
        ] {
            let mut person = json!({ "first_name": "Ada" });
            person
                .as_object_mut()
                .unwrap()
                .extend(dead.as_object().unwrap().clone());
            let node = Node::new_with_id(
                "p1".into(),
                "person".into(),
                String::new(),
                json!({ "person": person }),
            );
            let row = node_row(&node);
            assert_eq!(
                row["properties"],
                json!({ "person": { "first_name": "Ada" } }),
                "{dead}"
            );
            assert!(crate::node_kinds::retired_shape("person", &row["properties"]).is_none());
        }
    }

    /// A user may declare a field named `auth_status` on `person`: its value is theirs and is
    /// sent as it is, whatever the value (only the retired `local` / `bound` and the prefixed
    /// key are dropped).
    #[test]
    fn node_row_sends_a_users_own_auth_status_field() {
        for mine in [json!("on leave"), json!(""), json!(3), json!(null)] {
            let node = Node::new_with_id(
                "p1".into(),
                "person".into(),
                String::new(),
                json!({ "person": { "first_name": "Ada", "auth_status": mine } }),
            );
            let row = node_row(&node);
            assert_eq!(
                row["properties"],
                json!({ "person": { "first_name": "Ada", "auth_status": mine } })
            );
        }
    }

    /// Core cannot remove a stored key, so a node whose state was moved to its bare key
    /// still holds the prefixed one beside it, and a node of a database not yet moved holds
    /// only the prefixed one. Either way the row built for the wire carries the bare key
    /// alone (the bare value wins) and is not in a retired shape.
    #[test]
    fn node_row_never_carries_a_prefixed_state_key() {
        let cases = [
            (
                "collection",
                json!({ "collection": { "description": "d", "plugin:owner_person_id": "old", "owner_person_id": "p" } }),
                json!({ "collection": { "description": "d", "owner_person_id": "p" } }),
            ),
            (
                "collection",
                json!({ "collection": { "plugin:owner_person_id": "p" } }),
                json!({ "collection": { "owner_person_id": "p" } }),
            ),
        ];
        for (ty, held, expected) in cases {
            let node = Node::new_with_id("n1".into(), ty.into(), String::new(), held.clone());
            let row = node_row(&node);
            assert_eq!(row["properties"], expected, "{held}");
            assert!(
                crate::node_kinds::retired_shape(ty, &row["properties"]).is_none(),
                "{held}"
            );
        }
    }

    /// A refused node is reported the first time this process sees it and never
    /// again; another id is reported on its own.
    #[test]
    fn a_refusal_is_reported_once_per_process_and_id() {
        let id = format!("refusal-test-{}", uuid::Uuid::new_v4());
        assert!(first_refusal_report(&id));
        assert!(!first_refusal_report(&id));
        assert!(!first_refusal_report(&id));
        assert!(first_refusal_report(&format!("{id}-other")));
    }

    #[test]
    fn any_non_empty_id_is_migratable() {
        assert!(is_migratable_id("c0000000-0000-0000-0000-000000000001"));
        assert!(is_migratable_id(&uuid::Uuid::new_v4().to_string()));
        // TEXT cloud ids: date pages + core-schema slugs now migrate too —
        // the daily-notes backfill gap is closed.
        assert!(is_migratable_id("ai-chat"));
        assert!(is_migratable_id("2026-06-05"));
        // An empty id is non-pushable (cloud PK is NOT NULL).
        assert!(!is_migratable_id(""));
        assert!(
            !is_migratable_id(crate::device_local::SETTINGS_NODE_ID),
            "the settings node stays on the device"
        );
    }

    /// Scripted PostgREST stand-in that delays every response by `delay` —
    /// enough to make sequential vs. concurrent per-child processing produce a
    /// measurable wall-clock difference. Method-only routing is enough for
    /// this test's shape: GET (the `parent_edges` probe) always reports no
    /// OTHER live cloud edge; anything else (the edge upsert) always lands.
    /// One request per connection (`Connection: close`), mirroring
    /// `nodespaced-sync`'s own `spawn_scripted_cloud` test helper.
    async fn spawn_delayed_cloud(delay: std::time::Duration) -> String {
        spawn_tracked_cloud(delay, Default::default()).await
    }

    /// In-flight request counter for [`spawn_tracked_cloud`]: `peak` is the high
    /// water mark of simultaneously open requests.
    #[derive(Default)]
    struct InFlight {
        current: std::sync::atomic::AtomicUsize,
        peak: std::sync::atomic::AtomicUsize,
    }

    /// [`spawn_delayed_cloud`] that also records the peak number of requests
    /// being served at once (a request is in flight from arrival through its
    /// delayed response).
    async fn spawn_tracked_cloud(
        delay: std::time::Duration,
        in_flight: std::sync::Arc<InFlight>,
    ) -> String {
        use std::sync::atomic::Ordering::SeqCst;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let in_flight = in_flight.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 1024];
                    let head_end = loop {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let content_length = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    // Drain the declared body so the client never sees a reset
                    // mid-request.
                    while buf.len() < head_end + content_length {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let method = head
                        .lines()
                        .next()
                        .unwrap_or("")
                        .split_whitespace()
                        .next()
                        .unwrap_or("")
                        .to_string();

                    // Stand in for real network + server latency on EVERY
                    // request, whichever child it belongs to.
                    let now = in_flight.current.fetch_add(1, SeqCst) + 1;
                    in_flight.peak.fetch_max(now, SeqCst);
                    tokio::time::sleep(delay).await;
                    in_flight.current.fetch_sub(1, SeqCst);

                    let (status, body) = if method == "GET" {
                        (200, "[]".to_string())
                    } else {
                        (201, String::new())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    /// Regression for the sequential intra-parent probe this issue is about:
    /// before this change, `push_children_edges_limited` walked one child at a time,
    /// so a parent with many children paid up to 2 sequential network
    /// round-trips PER CHILD (the `parent_edges` probe, then the edge insert)
    /// under the connect-heal backstop (`retire_stale_parents: true`).
    ///
    /// Proves the fix with a real wall-clock measurement against a mock cloud
    /// that delays every response identically: if children were still
    /// processed sequentially, total time would grow linearly with the
    /// number of children (`CHILDREN * 2 * DELAY`); processed concurrently,
    /// it stays close to ONE child's own probe-then-insert pair, regardless
    /// of how many siblings it has.
    #[tokio::test]
    async fn push_children_edges_processes_children_concurrently_not_sequentially() {
        use crate::push::postgrest::PostgrestConfig;
        use nodespace_core::{InsertPosition, SqliteStore};
        use std::sync::Arc;
        use std::time::{Duration, Instant};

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

        let parent = ns
            .create_node(Node::new("text".into(), "parent".into(), json!({})))
            .await
            .unwrap();
        const CHILDREN: usize = 6;
        for i in 0..CHILDREN {
            let child = ns
                .create_node(Node::new("text".into(), format!("child {i}"), json!({})))
                .await
                .unwrap();
            ns.create_parent_edge(&child, &parent, InsertPosition::End)
                .await
                .unwrap();
        }

        const DELAY: std::time::Duration = Duration::from_millis(100);
        let base_url = spawn_delayed_cloud(DELAY).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base_url, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        );

        let start = Instant::now();
        // `true`: exercise the connect-heal backstop's full probe-then-insert
        // sequence per child — the path this issue is about.
        let pushed = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &parent,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        let elapsed = start.elapsed();

        assert_eq!(pushed, CHILDREN, "every child's edge landed");

        let sequential_upper_bound = DELAY * 2 * CHILDREN as u32;
        assert!(
            elapsed < sequential_upper_bound / 2,
            "expected concurrent per-child processing (~{DELAY:?} × 2 total), \
             took {elapsed:?} — sequential processing would take up to \
             {sequential_upper_bound:?} for {CHILDREN} children"
        );
    }

    /// Regression for the nested fan-out: the orchestrator fans PARENTS out
    /// concurrently and each parent fans its CHILDREN out, so without a shared
    /// bound the in-flight requests multiply. Drives that composition (many
    /// parents at once, every one calling `push_children_edges_limited` with the
    /// SAME semaphore) against a mock cloud that records its peak concurrent
    /// requests, and asserts the peak never exceeds the shared limit.
    #[tokio::test]
    async fn shared_limiter_bounds_total_in_flight_across_concurrent_parents() {
        use crate::push::postgrest::PostgrestConfig;
        use nodespace_core::{InsertPosition, SqliteStore};
        use std::sync::atomic::Ordering::SeqCst;
        use std::sync::Arc;
        use std::time::Duration;

        const PARENTS: usize = 6;
        const CHILDREN_PER_PARENT: usize = 4;
        const LIMIT: usize = 3;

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

        let mut parents = Vec::new();
        for p in 0..PARENTS {
            let parent = ns
                .create_node(Node::new("text".into(), format!("parent {p}"), json!({})))
                .await
                .unwrap();
            for c in 0..CHILDREN_PER_PARENT {
                let child = ns
                    .create_node(Node::new(
                        "text".into(),
                        format!("child {p}/{c}"),
                        json!({}),
                    ))
                    .await
                    .unwrap();
                ns.create_parent_edge(&child, &parent, InsertPosition::End)
                    .await
                    .unwrap();
            }
            parents.push(parent);
        }

        let in_flight = Arc::new(InFlight::default());
        let base_url = spawn_tracked_cloud(Duration::from_millis(50), in_flight.clone()).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base_url, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        );

        let limiter = Semaphore::new(LIMIT);
        // Every parent in flight at once, like the orchestrator's outer
        // `buffer_unordered(PUSH_CONCURRENCY)`.
        let results: Vec<Result<usize>> = stream::iter(parents.iter())
            .map(|parent| push_children_edges_limited(&ns, &writer, "jwt", parent, true, &limiter))
            .buffer_unordered(PARENTS)
            .collect()
            .await;

        let pushed: usize = results.into_iter().map(|r| r.unwrap()).sum();
        assert_eq!(pushed, PARENTS * CHILDREN_PER_PARENT, "every edge landed");

        let peak = in_flight.peak.load(SeqCst);
        assert!(
            peak <= LIMIT,
            "peak in-flight requests {peak} exceeded the shared limit {LIMIT}"
        );
        // Guards the assertion above against passing vacuously (e.g. a
        // sequential regression): the limit must actually have been reached.
        assert_eq!(peak, LIMIT, "expected the shared limit to be saturated");
    }

    // ── Move time on the edges the pass writes ────────────────────────────────────

    /// The edge pass writes a child's parent edge against a cloud that answers the
    /// parent-edge probe with `cloud_edges` (a JSON array), and returns the body of the
    /// edge it wrote.
    async fn edge_written_against(cloud_edges: String, parent_of_child: bool) -> String {
        use crate::push::postgrest::PostgrestConfig;
        use crate::push::test_server;
        use nodespace_core::{InsertPosition, SqliteStore};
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
        let parent = ns
            .create_node(Node::new("text".into(), "parent".into(), json!({})))
            .await
            .unwrap();
        let child = ns
            .create_node(Node::new("text".into(), "child".into(), json!({})))
            .await
            .unwrap();
        ns.create_parent_edge(&child, &parent, InsertPosition::End)
            .await
            .unwrap();
        let edges = if parent_of_child {
            cloud_edges.replace("PARENT", &parent)
        } else {
            cloud_edges
        };
        let script: Arc<test_server::Script> = Arc::new(move |_, path| {
            if path.starts_with("/rest/v1/relationships?") {
                (200, edges.clone())
            } else if path.starts_with("/rest/v1/relationships") {
                (201, String::new())
            } else {
                (200, "[]".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        );

        let pushed = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &parent,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();

        assert_eq!(pushed, 1);
        let sent = requests.lock().unwrap();
        sent.iter()
            .find(|r| r.head.starts_with("POST /rest/v1/relationships"))
            .map(|r| r.body.clone())
            .expect("the parent edge is written")
    }

    /// The first parent edge of a child says when it was made (the cloud's receipt time
    /// is only when this device got to push it); a reorder of an edge the cloud already
    /// holds does not, or it would make an old move look new.
    #[tokio::test]
    async fn only_a_new_parent_edge_is_stamped_with_the_time_it_was_made() {
        let fresh = edge_written_against("[]".to_string(), false).await;
        assert!(fresh.contains("\"moved_at\""), "{fresh}");

        let reorder = edge_written_against(
            r#"[{"in_node":"PARENT","created_at":"2026-01-01T00:00:00Z","sync_seq":3,"properties":{"order":99}}]"#
                .to_string(),
            true,
        )
        .await;
        assert!(!reorder.contains("moved_at"), "{reorder}");

        // An edge that already says when its move was made keeps that time through the
        // reorder: writing the order again must not erase it, or another device's later
        // move would be compared against the arrival time instead.
        let kept = edge_written_against(
            r#"[{"in_node":"PARENT","created_at":"2026-01-01T00:00:00Z","sync_seq":3,"properties":{"order":99,"moved_at":"2025-12-31T00:00:00+00:00"}}]"#
                .to_string(),
            true,
        )
        .await;
        assert!(
            kept.contains("\"moved_at\":\"2025-12-31T00:00:00+00:00\""),
            "{kept}"
        );
    }

    /// The edge pass retires a stale parent edge left by a move made here: the device
    /// stops treating that edge as one it holds from the cloud.
    #[tokio::test]
    async fn retiring_a_stale_parent_edge_makes_the_device_forget_it_holds_it() {
        use crate::push::postgrest::PostgrestConfig;
        use crate::push::supabase::edge_id;
        use crate::push::test_server;
        use crate::state::SyncStateManager;
        use nodespace_core::{InsertPosition, SqliteStore};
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
        let parent = ns
            .create_node(Node::new("text".into(), "parent".into(), json!({})))
            .await
            .unwrap();
        let child = ns
            .create_node(Node::new("text".into(), "child".into(), json!({})))
            .await
            .unwrap();
        ns.create_parent_edge(&child, &parent, InsertPosition::End)
            .await
            .unwrap();
        // The cloud still holds an older edge for the child under another parent.
        let stale =
            r#"[{"in_node":"old-parent","created_at":"2020-01-01T00:00:00Z","sync_seq":5}]"#;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| {
            if path.starts_with("/rest/v1/relationships?") && !path.contains("sync_seq=eq.") {
                (200, stale.to_string())
            } else if path == "/rest/v1/relationships" {
                (201, String::new())
            } else {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let state = Arc::new(tokio::sync::Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let stale_edge = edge_id("old-parent", &child, "has_child");
        state
            .lock()
            .await
            .record_edge_endpoints(&stale_edge, "old-parent", &child);
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        )
        .with_known_edges(state.clone());

        push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &parent,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();

        assert!(state.lock().await.edge_endpoints(&stale_edge).is_none());
    }

    /// What the edge pass does for a child whose new parent edge is already in the
    /// durable edge table (the push of it came back from the cloud) while the cloud
    /// also still holds an older edge under another parent. `moved_here` records, as the
    /// live push does, that this device put the child under its parent. Returns the
    /// requests the pass sent.
    async fn edge_pass_with_old_parent_edge_in_cloud(
        moved_here: bool,
    ) -> Vec<crate::push::test_server::Recorded> {
        use crate::push::postgrest::PostgrestConfig;
        use crate::push::supabase::edge_id;
        use crate::push::test_server;
        use crate::state::SyncStateManager;
        use nodespace_core::{InsertPosition, SqliteStore};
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
        let parent = ns
            .create_node(Node::new("text".into(), "parent".into(), json!({})))
            .await
            .unwrap();
        let child = ns
            .create_node(Node::new("text".into(), "child".into(), json!({})))
            .await
            .unwrap();
        ns.create_parent_edge(&child, &parent, InsertPosition::End)
            .await
            .unwrap();
        // The cloud holds this device's own edge (it came back) and an older one under
        // the parent the child was moved away from.
        let cloud_edges = format!(
            r#"[{{"in_node":"{parent}","created_at":"2026-01-02T00:00:00Z","sync_seq":9,"properties":{{"order":1}}}},{{"in_node":"old-parent","created_at":"2020-01-01T00:00:00Z","sync_seq":5}}]"#
        );
        let script: Arc<test_server::Script> = Arc::new(move |_, path| {
            if path.starts_with("/rest/v1/relationships?") && !path.contains("sync_seq=eq.") {
                (200, cloud_edges.clone())
            } else if path.starts_with("/rest/v1/relationships") {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            } else {
                (200, "[]".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let state = Arc::new(tokio::sync::Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        {
            let mut st = state.lock().await;
            st.mark_synced(&child, 1);
            st.record_edge_endpoints(&edge_id(&parent, &child, "has_child"), &parent, &child);
            st.record_edge_endpoints(
                &edge_id("old-parent", &child, "has_child"),
                "old-parent",
                &child,
            );
            if moved_here {
                // Recorded by the live push when the person moved the child, long after the old edge.
                st.note_local_parent_edge(&child, &parent, false, chrono::Utc::now());
            }
        }
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        )
        .with_known_edges(state.clone());

        push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &parent,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        let sent = requests.lock().unwrap().clone();
        sent
    }

    /// A move made here whose new edge has already come back from the cloud (so the
    /// device holds it in its edge table) is still a move made here: the older edge under
    /// the parent the child was moved away from is retired. (The edge coming back must not
    /// read as "a peer moved the child", or the old edge stays in the cloud for minutes.)
    #[tokio::test]
    async fn the_old_parent_edge_is_retired_when_the_new_one_already_came_back() {
        let sent = edge_pass_with_old_parent_edge_in_cloud(true).await;
        assert!(
            sent.iter()
                .any(|r| r.head.starts_with("DELETE /rest/v1/relationships")),
            "the old parent edge is deleted: {:?}",
            sent.iter()
                .map(|r| r.head.lines().next())
                .collect::<Vec<_>>()
        );
    }

    /// The same edge table without a move recorded here is the cloud's own edge: another
    /// device moved the child, and nothing is retired.
    #[tokio::test]
    async fn a_parent_edge_the_cloud_gave_this_device_retires_nothing() {
        let sent = edge_pass_with_old_parent_edge_in_cloud(false).await;
        assert!(
            sent.iter()
                .all(|r| !r.head.starts_with("DELETE /rest/v1/relationships")),
            "nothing is deleted: {:?}",
            sent.iter()
                .map(|r| r.head.lines().next())
                .collect::<Vec<_>>()
        );
    }

    // ── AI chats in the has_child edge pass (ADR-085 §3) ──────────────────────────

    /// A recording stand-in cloud: every request is stored, every answer is benign.
    async fn recording_cloud() -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) {
        use crate::push::test_server;
        let script: std::sync::Arc<test_server::Script> = std::sync::Arc::new(|_, path| {
            if path.starts_with("/rest/v1/relationships") {
                (201, String::new())
            } else {
                (200, "[]".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        (base, requests)
    }

    /// The edge pass skips a chat as a parent (its messages and notes) and skips a chat
    /// as a child (its edge from the page that holds it), and still pushes the edges of
    /// the ordinary siblings: not one request names a chat or what is under it.
    #[tokio::test]
    async fn the_edge_pass_sends_no_edge_with_a_chat_at_either_end() {
        use crate::chat_policy::test_support::{
            local_store, put, CHAT, CHAT_NOTE, MSG, PAGE, PAGE_NOTE,
        };
        use crate::chat_policy::{ChatGate, ChatSyncSetting};
        use crate::push::postgrest::PostgrestConfig;
        use std::sync::Arc;

        let (_dir, ns) = local_store().await;
        put(&ns, PAGE, "text", "A page", None).await;
        put(&ns, PAGE_NOTE, "text", "ordinary", Some(PAGE)).await;
        // The chat is filed under the page (a chat made before it was moved to the
        // root), and holds a message and a note.
        put(&ns, CHAT, "ai-chat-native", "Private plans", Some(PAGE)).await;
        put(&ns, MSG, "ai-chat-message", "hello", Some(CHAT)).await;
        put(&ns, CHAT_NOTE, "text", "under the chat", Some(CHAT)).await;

        let (base, requests) = recording_cloud().await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        )
        .with_chat_gate(ChatGate::new(ChatSyncSetting::unknown(), ns.clone()));

        // The page's pass: the chat child is left out, the ordinary child is sent.
        let n = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            PAGE,
            false,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        assert_eq!(n, 1, "only the ordinary child's edge");
        // The chat's own pass sends nothing at all.
        assert_eq!(
            push_children_edges_limited(
                &ns,
                &writer,
                "jwt",
                CHAT,
                true,
                &Semaphore::new(PUSH_CONCURRENCY)
            )
            .await
            .unwrap(),
            0
        );

        let sent = requests.lock().unwrap();
        for forbidden in [CHAT, MSG, CHAT_NOTE] {
            assert!(
                sent.iter()
                    .all(|r| !r.body.contains(forbidden) && !r.head.contains(forbidden)),
                "{forbidden} must not appear in any request: {:?}",
                sent.iter()
                    .map(|r| r.head.lines().next())
                    .collect::<Vec<_>>()
            );
        }
        assert!(sent.iter().any(|r| r.body.contains(PAGE_NOTE)));
    }

    /// With chat sync on, the same pass still sends no edge from a shared page to the
    /// chat: the chat is filed only into the private collection, so a has_child under a
    /// shared page would show it to the other members.
    #[tokio::test]
    async fn with_chat_sync_on_the_edge_pass_keeps_the_chats_edge_to_a_shared_page_local() {
        use crate::chat_policy::test_support::{local_store, put, CHAT, PAGE};
        use crate::chat_policy::{ChatGate, ChatSyncSetting};
        use crate::push::postgrest::PostgrestConfig;
        use std::sync::Arc;

        let (_dir, ns) = local_store().await;
        put(&ns, PAGE, "text", "A page", None).await;
        put(&ns, CHAT, "ai-chat-native", "Private plans", Some(PAGE)).await;
        let setting = ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        setting.record_created_here(CHAT);
        let (base, requests) = recording_cloud().await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        )
        .with_chat_gate(ChatGate::new(setting, ns.clone()));
        let n = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            PAGE,
            false,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        assert_eq!(n, 0);
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| !r.body.contains(CHAT) && !r.head.contains(CHAT)));
    }

    /// A seeded root syncs, but what is filed beneath it is the device's own body: the
    /// edge pass from the root sends no edge, and the root's own edge to its person-owned
    /// parent does go out.
    #[tokio::test]
    async fn the_edge_pass_from_a_seeded_root_sends_no_edge_to_its_body() {
        use crate::built_in_policy::test_support::{put, seed};
        use crate::built_in_policy::BuiltInGate;
        use crate::chat_policy::test_support::local_store;
        use crate::push::postgrest::PostgrestConfig;
        use std::sync::Arc;

        let (_dir, ns) = local_store().await;
        let page = put(&ns, "text", "A page", None, json!({})).await;
        let root = put(&ns, "text", "seeded root", Some(&page), seed()).await;
        let body = put(&ns, "text", "its body", Some(&root), json!({})).await;

        let (base, requests) = recording_cloud().await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        )
        .with_built_in_gate(BuiltInGate::new(ns.clone()));

        let from_root = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &root,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        assert_eq!(from_root, 0, "no edge to the body");
        let from_page = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &page,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        assert_eq!(from_page, 1, "the root's own edge to its parent goes");
        let sent = requests.lock().unwrap();
        assert!(
            sent.iter()
                .all(|r| !r.body.contains(body.as_str()) && !r.head.contains(body.as_str())),
            "the body appears in no request"
        );
    }

    /// The edge pass from a seeded root keeps the edge to a seeded root nested under it
    /// (it syncs, as the live gate and the healing pass decide) and drops the body's.
    #[tokio::test]
    async fn the_edge_pass_from_a_seeded_root_keeps_the_edge_to_a_nested_seeded_root() {
        use crate::built_in_policy::test_support::{put, seed};
        use crate::built_in_policy::BuiltInGate;
        use crate::chat_policy::test_support::local_store;
        use crate::push::postgrest::PostgrestConfig;
        use std::sync::Arc;

        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded root", None, seed()).await;
        let body = put(&ns, "text", "its body", Some(&root), json!({})).await;
        let nested = put(&ns, "text", "nested root", Some(&root), seed()).await;
        let (base, requests) = recording_cloud().await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        )
        .with_built_in_gate(BuiltInGate::new(ns.clone()));

        let n = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &root,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();

        assert_eq!(n, 1, "only the nested seeded root's edge");
        let sent = requests.lock().unwrap();
        assert!(sent.iter().any(|r| r.body.contains(nested.as_str())));
        assert!(sent.iter().all(|r| !r.body.contains(body.as_str())));
    }

    /// The sweep's edge pass: a person-owned parent whose child is a built-in item sends
    /// the person's other edges and not that one; the built-in item's own pass sends
    /// nothing; a parent the store cannot classify sends nothing and is not an error.
    #[tokio::test]
    async fn the_edge_pass_sends_no_edge_with_a_built_in_item_at_either_end() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::built_in_policy::BuiltInGate;
        use crate::chat_policy::test_support::local_store;
        use crate::push::postgrest::PostgrestConfig;
        use std::sync::Arc;

        let (_dir, ns) = local_store().await;
        let page = put(&ns, "text", "A page", None, json!({})).await;
        let own = put(&ns, "text", "ordinary", Some(&page), json!({})).await;
        let built_in = put(&ns, "tool-native", "seeded", Some(&page), device_only()).await;

        let (base, requests) = recording_cloud().await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        )
        .with_built_in_gate(BuiltInGate::new(ns.clone()));

        let n = push_children_edges_limited(
            &ns,
            &writer,
            "jwt",
            &page,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        assert_eq!(n, 1, "only the person's own child's edge");
        assert_eq!(
            push_children_edges_limited(
                &ns,
                &writer,
                "jwt",
                &built_in,
                true,
                &Semaphore::new(PUSH_CONCURRENCY)
            )
            .await
            .unwrap(),
            0
        );
        let blind = writer
            .clone()
            .with_built_in_gate(BuiltInGate::with_unreadable_store());
        assert!(
            push_children_edges_limited(
                &ns,
                &blind,
                "jwt",
                &page,
                true,
                &Semaphore::new(PUSH_CONCURRENCY)
            )
            .await
            .is_err(),
            "an unreadable store is an error to retry, not a quiet skip"
        );

        let sent = requests.lock().unwrap();
        assert!(
            sent.iter().all(|r| !r.body.contains(built_in.as_str())
                && !r.head.contains(built_in.as_str())),
            "{built_in} must not appear in any request"
        );
        assert!(sent.iter().any(|r| r.body.contains(own.as_str())));
    }

    /// A local note filed in a collection, a configured landing collection, a scripted cloud.
    async fn filed_note_and_cloud(
        script: std::sync::Arc<crate::push::test_server::Script>,
    ) -> (
        tempfile::TempDir,
        NodeService,
        Node,
        String,
        PostgrestWriter,
        std::sync::Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) {
        use crate::push::postgrest::PostgrestConfig;
        use nodespace_core::SqliteStore;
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
        let coll = ns
            .create_node(Node::new(
                "collection".into(),
                "Restricted".into(),
                json!({}),
            ))
            .await
            .unwrap();
        let id = ns
            .create_node(Node::new("text".into(), "filed".into(), json!({})))
            .await
            .unwrap();
        ns.store()
            .add_to_collection(&id, &coll, &json!({}))
            .await
            .unwrap();
        let node = ns.get_node(&id).await.unwrap().unwrap();
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        );
        (dir, ns, node, coll, writer, requests)
    }

    /// The sweep files a note in the collection it is filed in on this device, in the one
    /// insert that creates it (never unfiled, whatever the configured collection is).
    #[tokio::test]
    async fn the_sweep_files_a_note_into_its_own_collection() {
        use crate::push::test_server;
        use std::sync::Arc;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (_dir, ns, node, coll, writer, requests) = filed_note_and_cloud(script).await;

        for configured in ["", crate::push::LEGACY_DEFAULT_COLLECTION_ID, "c-other"] {
            let out = push_node(&ns, &writer, "jwt", &node, configured)
                .await
                .unwrap();
            assert!(matches!(out, NodePushOutcome::Pushed), "{out:?}");
        }
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        for r in requests.iter() {
            let body: Value = serde_json::from_str(&r.body).unwrap();
            assert_eq!(body["p_collection_id"], json!(coll), "{body}");
        }
    }

    /// The collection row is not in the cloud yet: the insert is refused on the foreign key,
    /// the push fails (so the sweep offers it again, backed off) and the note is NOT sent
    /// unfiled. Each call makes exactly one request, and once the collection has arrived the
    /// retry files the note.
    #[tokio::test]
    async fn a_collection_not_yet_in_the_cloud_fails_the_push_and_is_retried_filed() {
        use crate::push::test_server;
        use std::sync::Arc;

        const FK: &str = r#"{"code":"23503","details":"Key (in_node)=(x) is not present in table \"nodes\".","hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(|nth, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" if nth == 1 => (409, FK.to_string()),
            "/rest/v1/rpc/insert_node_with_member_of" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (_dir, ns, node, coll, writer, requests) = filed_note_and_cloud(script).await;

        let first = push_node(&ns, &writer, "jwt", &node, "").await;
        assert!(
            first.is_err(),
            "the push fails and is offered again: {first:?}"
        );
        assert_eq!(
            requests.lock().unwrap().len(),
            1,
            "one request, no unfiled fallback"
        );

        let second = push_node(&ns, &writer, "jwt", &node, "").await.unwrap();
        assert!(matches!(second, NodePushOutcome::Pushed), "{second:?}");
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for r in requests.iter() {
            let body: Value = serde_json::from_str(&r.body).unwrap();
            assert_eq!(
                body["p_collection_id"],
                json!(coll),
                "every attempt names the collection"
            );
        }
    }

    /// A pusher who may not write the named collection gets the database's access refusal
    /// (42501 with the access_refused hint) and the node is not uploaded: `RlsRejected`, which
    /// the push treats like any refused insert (kept at the first refusal, dropped and
    /// journaled with cause rls when it repeats). Before the note was sent unfiled into the
    /// open and only its membership was refused.
    #[tokio::test]
    async fn a_note_in_a_collection_the_pusher_cannot_write_is_refused_not_sent_unfiled() {
        use crate::push::test_server;
        use std::sync::Arc;

        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (
                403,
                r#"{"code":"42501","message":"not authorized to add nodes to collection x","details":null,"hint":"access_refused"}"#.to_string(),
            ),
            _ => (500, format!("unexpected request: {path}")),
        }
        });
        let (_dir, ns, node, _coll, writer, requests) = filed_note_and_cloud(script).await;

        let out = push_node(&ns, &writer, "jwt", &node, "").await.unwrap();
        assert!(matches!(out, NodePushOutcome::RlsRejected), "{out:?}");
        assert_eq!(
            requests.lock().unwrap().len(),
            1,
            "no second, unfiled attempt"
        );
    }

    /// The sweep sends a note that sits under a parent together with its parent link, in
    /// one request, with the sibling order stored on this device: never a plain row that
    /// gets its parent in a later write.
    #[tokio::test]
    async fn the_sweep_sends_a_child_with_its_parent_link_in_one_request() {
        use crate::push::postgrest::PostgrestConfig;
        use crate::push::test_server;
        use nodespace_core::{CreateNodeParams, InsertPositionOwned, SqliteStore};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = NodeService::new(&mut store).await.unwrap();
        let child = |content: &str, parent: Option<String>| CreateNodeParams {
            id: None,
            node_type: "text".into(),
            content: content.into(),
            parent_id: parent,
            position: InsertPositionOwned::End,
            properties: json!({}),
            lifecycle_status: None,
        };
        let parent = ns
            .create_node_with_parent(child("parent", None))
            .await
            .unwrap();
        ns.create_node_with_parent(child("first", Some(parent.clone())))
            .await
            .unwrap();
        let id = ns
            .create_node_with_parent(child("second", Some(parent.clone())))
            .await
            .unwrap();
        let order = ns
            .store()
            .get_relationship_record(&parent, &id, "has_child")
            .await
            .unwrap()
            .and_then(|r| r.properties.get("order").and_then(Value::as_f64))
            .expect("core stores an order on the link");
        let node = ns.get_node(&id).await.unwrap().unwrap();

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_parent" => (200, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen, requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(crate::echo::EchoGuard::new()),
        );

        let out = push_node(&ns, &writer, "jwt", &node, "").await.unwrap();

        assert!(matches!(out, NodePushOutcome::Pushed), "{out:?}");
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_parent".to_string()]
        );
        let body: Value = serde_json::from_str(&requests.lock().unwrap()[0].body).unwrap();
        assert_eq!(body["p_node"]["id"], json!(id));
        assert_eq!(body["p_parent_id"], json!(parent));
        assert_eq!(body["p_edge_id"], json!(edge_id(&parent, &id, "has_child")));
        assert_eq!(body["p_edge_properties"]["order"], json!(order));
    }

    #[test]
    fn landing_collection_prefers_the_configured_one_it_is_filed_in() {
        use crate::push::landing_collection;
        let legacy = crate::push::LEGACY_DEFAULT_COLLECTION_ID.to_string();
        assert_eq!(landing_collection("", vec![]), None);
        assert_eq!(landing_collection("c", vec![]).as_deref(), Some("c"));
        assert_eq!(
            landing_collection("", vec!["b".into(), "a".into()]).as_deref(),
            Some("a")
        );
        assert_eq!(
            landing_collection("b", vec!["b".into(), "a".into()]).as_deref(),
            Some("b")
        );
        assert_eq!(
            landing_collection("z", vec!["b".into(), "a".into()]).as_deref(),
            Some("a")
        );
        assert_eq!(landing_collection("", vec![legacy]), None);
        // first by id is not most restrictive: an open "a" and a restricted "b" file into "a"
        assert_eq!(
            landing_collection("", vec!["b".into(), "a".into()]).as_deref(),
            Some("a")
        );
    }
}
