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

/// Whether a local node id can be migrated to the UUID-keyed cloud `nodes` table.
///
/// `NodeService` seeds symbolic-id scaffolding (e.g. `ai-chat` config nodes) and
/// date pages keyed `YYYY-MM-DD`; the cloud `nodes.id` is `UUID`, so only
/// UUID-keyed content rows are migratable. The rest are app scaffolding that the
/// Pro tenant provides itself. (Date-page id mapping is a separate, cross-cutting
/// sync concern affecting the live push path too — not solved here.)
pub fn is_migratable_id(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok()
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
    fn only_uuid_ids_are_migratable() {
        assert!(is_migratable_id("c0000000-0000-0000-0000-000000000001"));
        assert!(is_migratable_id(&uuid::Uuid::new_v4().to_string()));
        // System scaffolding + date pages are not UUID-keyed → not migratable.
        assert!(!is_migratable_id("ai-chat"));
        assert!(!is_migratable_id("2026-06-05"));
        assert!(!is_migratable_id(""));
    }
}
