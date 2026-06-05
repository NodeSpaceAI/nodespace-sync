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

/// Push one node via the atomic node+`member_of` insert into `collection`.
///
/// Returns `true` if newly inserted, `false` if skipped (already present or
/// RLS-rejected). A `23505` duplicate-PK means the node was already migrated —
/// an idempotent skip, so a re-run after a partial migration is safe.
pub async fn push_node(
    writer: &PostgrestWriter,
    jwt: &str,
    node: &Node,
    collection: &str,
) -> Result<bool> {
    match writer
        .insert_node_with_member_of(jwt, &node_row(node), collection, node.version)
        .await
    {
        Ok(WriteOutcome::Applied { .. }) => Ok(true),
        Ok(WriteOutcome::NotApplied) => {
            warn!(node_id = %node.id, "migration: node insert RLS-rejected — skipping");
            Ok(false)
        }
        // A duplicate primary key ⇒ already migrated. classify_insert surfaces it
        // as an error carrying the SQLSTATE; treat it as an idempotent skip.
        Err(e) if e.to_string().contains(SQLSTATE_UNIQUE_VIOLATION) => {
            debug!(node_id = %node.id, "migration: node already present (23505) — skipping");
            Ok(false)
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
}
