//! Bulk-push primitives for the Core→Pro migration (T16, epic
//! NodeSpaceAI/nodespace-sync#88).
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

use crate::push::postgrest::{PostgrestWriter, WriteOutcome, SQLSTATE_UNIQUE_VIOLATION};
use crate::push::supabase::edge_id;

/// Whether a local node id can be migrated to the cloud `nodes` table.
///
/// Now that `nodes.id` is `TEXT` (ADR-037 / #119), every node with a non-empty id
/// is migratable: date pages (`YYYY-MM-DD`), core-schema slugs (`ai-chat`), and
/// UUIDs all round-trip natively. The old UUID-only gate stranded every date
/// page's daily notes on Core→Pro upgrade — exactly the content #119 makes
/// representable in cloud — so it's removed. An empty id is the only non-pushable
/// case (the cloud PK is `NOT NULL` and the daemon always supplies the real id).
pub fn is_migratable_id(id: &str) -> bool {
    !id.is_empty()
}

/// The cloud `nodes` row for a local node — only the columns the tenant schema
/// replicates (`title`/`lifecycle_status` are local-only Core fields). Identical
/// shape to the live push path's `build_fetch`.
pub fn node_row(node: &Node) -> Value {
    json!({
        "id": node.id,
        "node_type": node.node_type,
        "content": node.content,
        "properties": node.properties,
        "version": node.version,
    })
}

/// What happened when migrating one node — distinguished so the report can tell a
/// benign re-run skip apart from a real RLS drop (a lost node).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodePushOutcome {
    /// Newly inserted into cloud.
    Pushed,
    /// Already in cloud (idempotent `23505` skip) — counts as landed.
    AlreadyPresent,
    /// RLS rejected the insert (0 rows) — the node did **not** land. A real drop
    /// the caller must surface, not bucket with benign skips.
    RlsRejected,
}

/// Push one node via the atomic node+`member_of` insert into `collection`.
///
/// A `23505` duplicate-PK means the node was already migrated — an idempotent
/// `AlreadyPresent`, so a re-run after a partial migration is safe.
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
        Ok(WriteOutcome::Applied { .. }) => Ok(NodePushOutcome::Pushed),
        Ok(WriteOutcome::NotApplied) => {
            warn!(node_id = %node.id, "migration: node insert RLS-rejected — NOT migrated");
            Ok(NodePushOutcome::RlsRejected)
        }
        // A duplicate primary key ⇒ already migrated. classify_insert surfaces it
        // as an error carrying the SQLSTATE; treat it as an idempotent skip.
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
    for child in &children {
        // Skip edges to non-migratable children (symbolic/date ids) — their node
        // wasn't pushed, and the cloud `relationships` endpoints are UUID.
        if !is_migratable_id(&child.id) {
            continue;
        }
        let edge = json!({
            "id": edge_id(parent_id, &child.id, "has_child"),
            "in_node": parent_id,
            "out_node": child.id,
            "relationship_type": "has_child",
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
    fn node_row_carries_only_replicated_columns() {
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
        // Local-only fields must NOT be sent (PGRST204 on the unknown column).
        assert!(row.get("title").is_none());
        assert!(row.get("lifecycle_status").is_none());
    }

    #[test]
    fn any_non_empty_id_is_migratable() {
        assert!(is_migratable_id("c0000000-0000-0000-0000-000000000001"));
        assert!(is_migratable_id(&uuid::Uuid::new_v4().to_string()));
        // TEXT cloud ids (#119): date pages + core-schema slugs now migrate too —
        // the daily-notes backfill gap is closed.
        assert!(is_migratable_id("ai-chat"));
        assert!(is_migratable_id("2026-06-05"));
        // Only an empty id is non-pushable (cloud PK is NOT NULL).
        assert!(!is_migratable_id(""));
    }
}
