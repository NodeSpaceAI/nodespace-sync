//! Symbolic-id ↔ cloud-UUID bridge.
//!
//! Core addresses some system nodes by human-meaningful ids rather than UUIDs —
//! **date pages** (`YYYY-MM-DD`), `ai-chat`, and similar. The Supabase tenant
//! schema is strict: `nodes.id` and `relationships.{in,out}_node` are `UUID`
//! columns (the latter with a foreign key onto `nodes.id`), so a non-UUID id
//! cannot be stored as-is — PostgREST rejects it with SQLSTATE `22P02`
//! ("invalid input syntax for type uuid"). That blocks the whole sync of anything
//! hanging off a date page (i.e. every node a user types on "today").
//!
//! The bridge maps every symbolic id to a **deterministic** UUIDv5 on the way out
//! and carries the original string back in a row property so the pull side can
//! restore the exact local id:
//! - nodes: `properties.__sym_id`
//! - has_child edges: `properties.__sym_in` / `__sym_out`
//!
//! Determinism matters because both daemons independently create the same local
//! date page (`2026-06-08`) and must derive the **same** cloud UUID for it, so the
//! two pushes converge on one row and the foreign key from a child edge resolves.
//! UUID ids pass through untouched (`to_cloud_id` is the identity on them).

use uuid::Uuid;

/// Namespace for symbolic-id → UUIDv5 derivation. Stable forever — changing it
/// orphans every previously-pushed symbolic row.
const SYMBOLIC_NAMESPACE: Uuid = Uuid::from_bytes([
    0x9e, 0x6b, 0x1d, 0x4a, 0x7c, 0x32, 0x4f, 0x8b, 0xa1, 0x05, 0xd3, 0x77, 0x2e, 0x90, 0x6c, 0x14,
]);

/// Property key under which a node's original symbolic id is carried in cloud.
pub const SYM_ID: &str = "__sym_id";
/// Property key carrying a has_child edge's original symbolic **parent** id.
pub const SYM_IN: &str = "__sym_in";
/// Property key carrying a has_child edge's original symbolic **child** id.
pub const SYM_OUT: &str = "__sym_out";

/// A non-empty id that does not already parse as a UUID is "symbolic" and needs
/// translation for the cloud's UUID columns.
pub fn is_symbolic(id: &str) -> bool {
    !id.is_empty() && Uuid::parse_str(id).is_err()
}

/// Map a local id to its cloud-UUID form: symbolic ids become a deterministic
/// UUIDv5, UUID ids are returned unchanged.
pub fn to_cloud_id(id: &str) -> String {
    if is_symbolic(id) {
        Uuid::new_v5(&SYMBOLIC_NAMESPACE, id.as_bytes()).to_string()
    } else {
        id.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuids_pass_through() {
        let u = Uuid::new_v4().to_string();
        assert!(!is_symbolic(&u));
        assert_eq!(to_cloud_id(&u), u);
    }

    #[test]
    fn symbolic_ids_map_to_uuidv5() {
        assert!(is_symbolic("2026-06-08"));
        assert!(is_symbolic("ai-chat"));
        assert!(!is_symbolic("")); // empty is not translatable
        let mapped = to_cloud_id("2026-06-08");
        assert!(Uuid::parse_str(&mapped).is_ok(), "must be a valid UUID");
        assert_ne!(mapped, "2026-06-08");
    }

    #[test]
    fn mapping_is_deterministic_and_distinct() {
        // Same input → same UUID (both daemons must agree).
        assert_eq!(to_cloud_id("2026-06-08"), to_cloud_id("2026-06-08"));
        // Different dates → different UUIDs.
        assert_ne!(to_cloud_id("2026-06-08"), to_cloud_id("2026-06-09"));
    }
}
