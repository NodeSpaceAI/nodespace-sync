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
use tracing::{debug, warn};

use crate::push::postgrest::{
    InsertNodeOutcome, PostgrestWriter, WriteOutcome, SQLSTATE_UNIQUE_VIOLATION,
};
use crate::push::supabase::edge_id;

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
pub async fn push_children_edges(
    ns: &NodeService,
    writer: &PostgrestWriter,
    jwt: &str,
    parent_id: &str,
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
        // Carry a sibling `order` so the receiver places the children in the
        // sender's order instead of appending at the end (mirroring the live
        // path's edge row). `get_children` returns children sorted by their
        // local fractional order; the exact float values live on the local edge
        // rows (not reachable through `NodeService`), so project the sorted
        // POSITION as a 1-based sequence — the receiver only sorts by the
        // value, so the ordering round-trips exactly, and later live reorders
        // carry their real fractional values which interleave correctly.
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
                warn!(parent = %parent_id, child = %child.id, "migration: edge insert RLS-rejected")
            }
        }
    }
    Ok(pushed)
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
