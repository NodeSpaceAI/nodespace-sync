//! Every relationship between two nodes that is not `has_child`, `member_of` or `mentions`
//! (the assignee and project of a task, decision links, `blocks`, `duplicates`,
//! `relates_to`, and any relationship a person declares) replicates as one row of the
//! workspace's `relationships` table, carrying its properties.
//!
//! The row shape is the one the structural kinds use: `in_node` is the source (core's
//! `from_id`, the end the declaration names), `out_node` the target, `id` the deterministic
//! [`crate::push::supabase::edge_id`] of the two ends and the type, so a repeated push is an
//! upsert on the primary key and a delete names the row.
//!
//! The workspace takes these rows from `typed_wire_level() >= `[`crate::typed_wire::EDGE_LEVEL`];
//! below it nothing is sent and the edge stays owed.
//!
//! Edges that stay on the device are never offered here: `has_role` and anything with the
//! settings singleton at an end ([`crate::device_local`]).

use serde_json::{json, Value};

/// The kinds with their own replication path: containment, membership and mentions.
pub const STRUCTURAL_KINDS: [&str; 3] = ["has_child", "member_of", "mentions"];

/// Is `relationship_type` one this module replicates (not a structural kind, not the
/// device-only `has_role`)?
pub fn is_typed_kind(relationship_type: &str) -> bool {
    !STRUCTURAL_KINDS.contains(&relationship_type)
        && relationship_type != crate::device_local::HAS_ROLE
}

/// Is the edge `from -> to` of `relationship_type` one this module replicates? A typed
/// kind with the settings singleton at an end stays on the device.
pub fn is_typed_edge(from_id: &str, to_id: &str, relationship_type: &str) -> bool {
    is_typed_kind(relationship_type)
        && !crate::device_local::is_device_local_edge(from_id, to_id, relationship_type)
}

/// The edge's properties as they go on the wire: the object itself, or the empty object
/// for anything else (an edge has no properties of another shape).
pub fn wire_properties(properties: &Value) -> Value {
    match properties {
        Value::Object(_) => properties.clone(),
        _ => json!({}),
    }
}

/// The `relationships` row of a typed edge.
pub fn edge_row(
    in_node: &str,
    out_node: &str,
    relationship_type: &str,
    properties: &Value,
) -> Value {
    json!({
        "id": crate::push::supabase::edge_id(in_node, out_node, relationship_type),
        "in_node": in_node,
        "out_node": out_node,
        "relationship_type": relationship_type,
        "properties": wire_properties(properties),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_kinds_without_their_own_path_are_typed() {
        for kind in [
            "tasks",
            "blocks",
            "duplicates",
            "relates_to",
            "decisions",
            "described_by",
        ] {
            assert!(is_typed_kind(kind), "{kind}");
        }
        for kind in ["has_child", "member_of", "mentions", "has_role"] {
            assert!(!is_typed_kind(kind), "{kind}");
        }
    }

    #[test]
    fn an_edge_on_the_settings_singleton_stays_on_the_device() {
        assert!(is_typed_edge("a", "b", "tasks"));
        assert!(!is_typed_edge(
            crate::device_local::SETTINGS_NODE_ID,
            "b",
            "tasks"
        ));
        assert!(!is_typed_edge(
            "a",
            crate::device_local::SETTINGS_NODE_ID,
            "tasks"
        ));
    }

    #[test]
    fn the_row_carries_the_deterministic_id_and_every_property() {
        let row = edge_row("p", "t", "tasks", &json!({ "role": "lead", "n": 2 }));
        assert_eq!(row["id"], crate::push::supabase::edge_id("p", "t", "tasks"));
        assert_eq!(row["in_node"], "p");
        assert_eq!(row["out_node"], "t");
        assert_eq!(row["properties"], json!({ "role": "lead", "n": 2 }));
        assert_eq!(
            edge_row("p", "t", "tasks", &Value::Null)["properties"],
            json!({})
        );
    }
}
