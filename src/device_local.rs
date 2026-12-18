//! The settings node and its edges stay on the device (ADR-083 §2).
//!
//! The `database-settings` singleton holds per-device state: the Sync
//! subtype's `sync_enabled`, `auth_status` and bound tenant live on it, and the
//! owner `has_role` edge from the local person points at it. None of it may
//! reach the cloud, and nothing the cloud sends may overwrite it or delete it.
//! Every push and pull path asks this module, so the rule has one definition.

/// The fixed id of the settings singleton every database seeds. It differs from
/// the id of the `database-settings` schema.
pub const SETTINGS_NODE_ID: &str = "database-settings-singleton";

/// The relationship type of the owner edge from the local person to the
/// settings singleton.
pub const HAS_ROLE: &str = "has_role";

/// Is `id` the settings singleton?
pub fn is_settings_node(id: &str) -> bool {
    id == SETTINGS_NODE_ID
}

/// The ids of the schemas the Sync extension registers in every database it opens
/// (ADR-082 section 5, ADR-083 section 2). Every install creates them identically,
/// so they are scaffolding, not workspace content: like core's seeded schemas they
/// stay on the device, with everything filed beneath them, and nothing the cloud
/// sends may overwrite them. A schema node's id is its type name. The second is the type a
/// device holds the erased-person placeholder under (see [`crate::erased_person`]).
pub const EXTENSION_SCHEMA_IDS: [&str; 2] =
    ["sync-database-settings", crate::erased_person::LOCAL_TYPE];

/// The schemas an earlier Sync registered for the person and the collection, before
/// their state moved to state fields on core's types. A device that ran
/// that version holds them until the daemon removes them at its first start, so they
/// stay on the device until then.
pub const LEGACY_EXTENSION_SCHEMA_IDS: [&str; 2] = ["sync-person", "sync-collection"];

/// Is `id` the node of a schema the Sync extension registers, or registered?
pub fn is_extension_schema_id(id: &str) -> bool {
    EXTENSION_SCHEMA_IDS.contains(&id) || LEGACY_EXTENSION_SCHEMA_IDS.contains(&id)
}

/// Is `content` the text core files under a schema node when it creates the schema
/// ("Schema for <name>") for one of the extension's schemas? That text gets a random
/// id on every install, so a cloud copy of it is recognised by its content.
pub fn is_extension_schema_text(content: &str) -> bool {
    content
        .strip_prefix("Schema for ")
        .is_some_and(is_extension_schema_id)
}

/// Does an edge belong on the device only? True for a `has_role` edge, and for
/// any edge with the settings singleton at either end.
pub fn is_device_local_edge(from_id: &str, to_id: &str, relationship_type: &str) -> bool {
    relationship_type == HAS_ROLE || is_settings_node(from_id) || is_settings_node(to_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_extensions_own_schemas_are_extension_schemas() {
        assert!(is_extension_schema_id("sync-database-settings"));
        assert!(is_extension_schema_id("sync-person"));
        assert!(is_extension_schema_id("sync-collection"));
        assert!(is_extension_schema_text("Schema for sync-person"));
        assert!(is_extension_schema_text("Schema for sync-collection"));
        assert!(!is_extension_schema_id("database-settings"));
        assert!(!is_extension_schema_id("person"));
        assert!(!is_extension_schema_id("collection"));
        assert!(!is_extension_schema_id("task"));
        assert!(!is_extension_schema_id(""));
        assert!(is_extension_schema_text(
            "Schema for sync-database-settings"
        ));
        assert!(!is_extension_schema_text("Schema for task"));
        assert!(!is_extension_schema_text("sync-database-settings"));
    }

    #[test]
    fn only_the_singleton_is_the_settings_node() {
        assert!(is_settings_node("database-settings-singleton"));
        assert!(!is_settings_node("database-settings"));
        assert!(!is_settings_node(""));
        assert!(!is_settings_node("c0000000-0000-0000-0000-000000000001"));
    }

    #[test]
    fn an_edge_is_device_local_by_type_or_by_endpoint() {
        assert!(is_device_local_edge("p1", "c1", "has_role"));
        assert!(is_device_local_edge("p1", SETTINGS_NODE_ID, "has_child"));
        assert!(is_device_local_edge(SETTINGS_NODE_ID, "c1", "member_of"));
        assert!(!is_device_local_edge("p1", "c1", "has_child"));
        assert!(!is_device_local_edge("p1", "c1", "member_of"));
    }
}
