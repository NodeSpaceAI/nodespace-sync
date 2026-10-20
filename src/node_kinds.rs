//! The node kinds Sync treats as a family (sync#529, ADR-083).
//!
//! A person is a `person` or its Sync subtype `sync-person`; a collection is a
//! `collection` or `sync-collection`. Code that decides by kind asks these
//! predicates instead of comparing a type name, so a subtype is never treated as
//! an unknown kind.

/// The core person type.
pub const PERSON: &str = "person";

/// Sync's subtype of `person`.
pub const SYNC_PERSON: &str = "sync-person";

/// The core collection type.
pub const COLLECTION: &str = "collection";

/// Sync's subtype of `collection`.
pub const SYNC_COLLECTION: &str = "sync-collection";

/// Every type name of the person kind.
pub const PERSON_KINDS: [&str; 2] = [PERSON, SYNC_PERSON];

/// Every type name of the collection kind.
pub const COLLECTION_KINDS: [&str; 2] = [COLLECTION, SYNC_COLLECTION];

/// Whether `node_type` is a person: `person` or `sync-person`.
pub fn is_person(node_type: &str) -> bool {
    PERSON_KINDS.contains(&node_type)
}

/// Whether `node_type` is a collection: `collection` or `sync-collection`.
pub fn is_collection(node_type: &str) -> bool {
    COLLECTION_KINDS.contains(&node_type)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn person_kind_covers_both_names_and_nothing_else() {
        assert!(is_person("person"));
        assert!(is_person("sync-person"));
        for other in [
            "",
            "collection",
            "sync-collection",
            "deleted_person",
            "sync-persons",
            "Person",
        ] {
            assert!(!is_person(other), "{other:?}");
        }
    }

    #[test]
    fn collection_kind_covers_both_names_and_nothing_else() {
        assert!(is_collection("collection"));
        assert!(is_collection("sync-collection"));
        for other in [
            "",
            "person",
            "sync-person",
            "task",
            "sync-collections",
            "Collection",
        ] {
            assert!(!is_collection(other), "{other:?}");
        }
    }
}
