//! Bulk-push primitives for the Core→Pro migration (T16, epic
//! NodeSpaceAI).
//!
//! Replaces the old SurrealDB `access_tags` stamping: under ADR-036, Postgres RLS
//! and `member_of` edges replace Stamped ACL, so migrating a community user to Pro
//! is just **pushing every local node into the owner's collection** via the atomic
//! `insert_node_with_member_of` RPC, then pushing the `has_child` tree. The
//! orchestration and progress live in [`super::plan`]; this module holds the
//! per-item write helpers so they stay small and reusable.

use anyhow::{anyhow, Result};
use nodespace_core::{Node, NodeService};
use serde_json::{json, Value};
use tracing::{debug, info, warn};

use crate::push::postgrest::{
    InsertNodeOutcome, ParentEdge, PostgrestWriter, WriteOutcome, SQLSTATE_UNIQUE_VIOLATION,
};
use crate::push::supabase::{edge_id, local_parent_edge_wins};

/// Whether a local node id can be migrated to the cloud `nodes` table.
///
/// Now that `nodes.id` is `TEXT` (ADR-037), every node with a non-empty id
/// is migratable: date pages (`YYYY-MM-DD`), core-schema slugs (`ai-chat`), and
/// UUIDs all round-trip natively. The old UUID-only gate stranded every date
/// page's daily notes on Core→Pro upgrade — exactly the content makes
/// representable in cloud — so it's removed. An empty id is the only non-pushable
/// case (the cloud PK is `NOT NULL` and the daemon always supplies the real id).
pub fn is_migratable_id(id: &str) -> bool {
    !id.is_empty()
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
    // for EVERY push path — live push, connect-heal sweep, and Core→Pro migration
    // — so no path can leak them (e.g. a PTY capture's raw transcript / session id).
    let mut properties = node.properties.clone();
    crate::local_only::strip_for_push(&node.node_type, &mut properties);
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

/// What happened when migrating one node — distinguished so the report can tell a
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

/// Push one node via the atomic node+`member_of` insert into `collection`.
///
/// A `23505` duplicate-PK means a row with this id is already in cloud — reported
/// as `AlreadyPresent` (never as a push), so a re-run after a partial migration is
/// safe and a caller holding diverged local content can reconcile it.
pub async fn push_node(
    writer: &PostgrestWriter,
    jwt: &str,
    node: &Node,
    collection: &str,
) -> Result<NodePushOutcome> {
    match writer
        .insert_node_with_member_of(jwt, &node_row(node), collection, node.version)
        .await
    {
        Ok(InsertNodeOutcome::Inserted { .. }) => Ok(NodePushOutcome::Pushed),
        Ok(InsertNodeOutcome::AlreadyPresent) => {
            debug!(node_id = %node.id, "migration: node already present (23505) — cloud row untouched");
            Ok(NodePushOutcome::AlreadyPresent)
        }
        Ok(InsertNodeOutcome::RlsRejected) => {
            warn!(node_id = %node.id, "migration: node insert RLS-rejected — NOT migrated");
            Ok(NodePushOutcome::RlsRejected)
        }
        // A duplicate primary key surfaced as an error instead of the 409 the
        // writer classifies (an unexpected status carrying the SQLSTATE) — same
        // meaning: the row is present and unwritten.
        Err(e) if e.to_string().contains(SQLSTATE_UNIQUE_VIOLATION) => {
            debug!(node_id = %node.id, "migration: node already present (23505)");
            Ok(NodePushOutcome::AlreadyPresent)
        }
        Err(e) => Err(e),
    }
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
/// `false` for the Core→Pro migration (`crate::migration::plan`): a first-ever
/// sync into a fresh tenant can never have a pre-existing edge to retire, so the
/// extra per-child probe would only slow down a bulk one-time push for no
/// benefit.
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
pub async fn push_children_edges(
    ns: &NodeService,
    writer: &PostgrestWriter,
    jwt: &str,
    parent_id: &str,
    retire_stale_parents: bool,
) -> Result<usize> {
    let children = ns
        .get_children(parent_id)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    let mut pushed = 0;
    for (position, child) in children.iter().enumerate() {
        // Skip edges to non-migratable children (symbolic/date ids) — their node
        // wasn't pushed, and the cloud `relationships` endpoints are UUID.
        if !is_migratable_id(&child.id) {
            continue;
        }

        // Decide BEFORE writing anything: whether to write this device's own
        // edge at all, and which of the child's OTHER cloud edges (if any) this
        // device has evidence to retire regardless — see `plan_edge_write`.
        let plan = if retire_stale_parents {
            plan_edge_write(ns, writer, jwt, parent_id, &child.id).await
        } else {
            EdgeWritePlan::Write
        };
        let (should_write, stale_edges) = match plan {
            EdgeWritePlan::Write => (true, Vec::new()),
            EdgeWritePlan::WriteAndRetire(stale) => (true, stale),
            EdgeWritePlan::RetireOnly(stale) => (false, stale),
        };

        if should_write {
            // Carry a sibling `order` so the receiver places the children in the
            // sender's order instead of appending at the end (mirroring the live
            // path's edge row). `get_children` returns children sorted by their
            // local fractional order; the exact float values live on the local
            // edge rows (not reachable through `NodeService`), so project the
            // sorted POSITION as a 1-based sequence — the receiver only sorts by
            // the value, so the ordering round-trips exactly, and later live
            // reorders carry their real fractional values which interleave
            // correctly.
            let edge = json!({
                "id": edge_id(parent_id, &child.id, "has_child"),
                "in_node": parent_id,
                "out_node": child.id,
                "relationship_type": "has_child",
                "properties": { "order": (position + 1) as f64 },
            });
            match writer.insert_relationship(jwt, &edge).await? {
                WriteOutcome::Applied { .. } => pushed += 1,
                WriteOutcome::NotApplied => {
                    warn!(parent = %parent_id, child = %child.id, "migration: edge insert RLS-rejected");
                    // Nothing landed under this parent — retiring the child's
                    // OTHER cloud edge(s) now would leave it parentless in the
                    // cloud, so skip the backstop for this child entirely.
                    continue;
                }
            }
        }
        // A `RetireOnly` plan means the child already has a live cloud parent
        // (the undecidable edge this device declined to touch), so retiring the
        // OTHER, unambiguously-stale edges here — with no insert above at all —
        // cannot leave it parentless.

        for stale_edge in stale_edges {
            let stale_id = edge_id(&stale_edge.in_node, &child.id, "has_child");
            // Guarded on `sync_seq`, not `created_at`: an ordinary UPSERT
            // re-affirming this SAME edge (a peer's legitimate re-push)
            // bumps `sync_seq` without touching `created_at`, so a
            // `created_at` guard would still match and delete a peer's
            // just-reconfirmed edge out from under it. `ParentEdge::sync_seq`
            // is always present here (the parser drops any row missing one —
            // see `parse_parent_edges_response`), so there is no `None` arm
            // to handle.
            match writer
                .delete_relationship_if_sync_seq(jwt, &stale_id, stale_edge.sync_seq)
                .await
            {
                Ok(WriteOutcome::Applied { .. }) => info!(
                    parent = %parent_id,
                    child = %child.id,
                    stale_parent = %stale_edge.in_node,
                    "push sweep: retired a stale has_child edge left by an untracked offline move"
                ),
                // The guard caught a race (the row's sync_seq moved — most
                // likely a peer re-affirming or itself retiring it — or the
                // row is already gone) since `plan_edge_write`'s snapshot —
                // safe to leave alone: either it was already retired by
                // whatever changed it, or it is no longer the stale edge this
                // decision was made about.
                Ok(WriteOutcome::NotApplied) => debug!(
                    parent = %parent_id,
                    child = %child.id,
                    stale_parent = %stale_edge.in_node,
                    "push sweep: stale has_child edge changed or vanished since the probe — delete guard declined, leaving it for next pass"
                ),
                Err(e) => warn!(
                    child = %child.id,
                    stale_parent = %stale_edge.in_node,
                    error = %e,
                    "push sweep: stale has_child edge delete errored — will retry next pass"
                ),
            }
        }
    }
    Ok(pushed)
}

/// What `push_children_edges` should do for one child, decided by
/// [`plan_edge_write`] before anything is written.
enum EdgeWritePlan {
    /// No divergence found (or the backstop is disabled) — write this device's
    /// own edge, nothing to retire.
    Write,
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
    /// that up. Still carries (and `push_children_edges` still retires) every
    /// OTHER stale edge that DOES have clear evidence: declining on one
    /// undecidable edge is no reason to also leave a genuinely-stale, unrelated
    /// edge in place. May be empty when every stale edge found was undecidable.
    RetireOnly(Vec<ParentEdge>),
}

/// The edge-delete backstop's decision step for one child of `parent_id`. See
/// [`push_children_edges`]'s doc comment for why this check exists at all.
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
    let stale: Vec<_> = cloud_edges
        .into_iter()
        .filter(|e| e.in_node != parent_id)
        .collect();
    if stale.is_empty() {
        return EdgeWritePlan::Write;
    }
    let local_edge_modified_at = match ns.get_parent_edge_modified_at(child_id).await {
        Ok(v) => v,
        Err(e) => {
            warn!(child = %child_id, error = %e, "push sweep: local parent-edge read failed — writing the edge without the stale-parent backstop this pass");
            return EdgeWritePlan::Write;
        }
    };
    let mut retire = Vec::with_capacity(stale.len());
    let mut undecidable = false;
    for edge in stale {
        // Compares local `modified_at` (the LOCAL edge's last touch — reparent OR
        // a same-parent reorder, see `NodeService::get_parent_edge_modified_at`'s
        // doc comment) against cloud `created_at` (when this cloud row was last
        // (re)created — immune to a cloud-side reorder, see
        // `CloudNodeProbe::parent_edge_created_at`'s doc comment). The two axes
        // aren't perfectly symmetric — a local reorder can inflate the local side
        // without a real reparent — but this is the same bounded, already-accepted
        // residual risk `local_parent_edge_wins` carries wherever it is used, not
        // a new one this comparison introduces.
        //
        // Declines on a tie or missing evidence, same as the reconcile path — see
        // `local_parent_edge_wins`'s doc comment for why guessing local is the
        // unsafe direction. A declined edge is left OUT of the retire set, and
        // ALSO marks the whole decision undecidable (see `EdgeWritePlan::RetireOnly`)
        // — but a declined edge does NOT stop some OTHER, unambiguously-stale
        // edge found in the same batch from being retired.
        if local_parent_edge_wins(local_edge_modified_at, edge.created_at) {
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

    #[test]
    fn any_non_empty_id_is_migratable() {
        assert!(is_migratable_id("c0000000-0000-0000-0000-000000000001"));
        assert!(is_migratable_id(&uuid::Uuid::new_v4().to_string()));
        // TEXT cloud ids: date pages + core-schema slugs now migrate too —
        // the daily-notes backfill gap is closed.
        assert!(is_migratable_id("ai-chat"));
        assert!(is_migratable_id("2026-06-05"));
        // Only an empty id is non-pushable (cloud PK is NOT NULL).
        assert!(!is_migratable_id(""));
    }
}
