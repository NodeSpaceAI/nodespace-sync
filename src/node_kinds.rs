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

/// Whether two type names are the same kind: equal, or both persons, or both
/// collections. A row typed `collection` in the cloud and `sync-collection` on this
/// device holds the same node; only the name differs.
pub fn same_kind(a: &str, b: &str) -> bool {
    a == b || (is_person(a) && is_person(b)) || (is_collection(a) && is_collection(b))
}

/// The core type `node_type` stands for: a Sync subtype is its base, anything else is
/// itself. A comparison of content looks at this name, so a node's retype to its
/// subtype is not a change of its content.
pub fn base_kind(node_type: &str) -> &str {
    match node_type {
        SYNC_PERSON => PERSON,
        SYNC_COLLECTION => COLLECTION,
        other => other,
    }
}

/// `properties` without the empty buckets of the Sync subtypes. Core adds an empty
/// `sync-collection` (or `sync-person`) object when it retypes a node to the subtype;
/// the cloud row of the same node holds none. A bucket with a field in it is content
/// and stays. Borrowed when there is nothing to remove.
pub fn without_empty_subtype_buckets(
    properties: &serde_json::Value,
) -> std::borrow::Cow<'_, serde_json::Value> {
    let is_empty_bucket = |key: &str, value: &serde_json::Value| {
        (key == SYNC_PERSON || key == SYNC_COLLECTION)
            && value.as_object().is_some_and(|o| o.is_empty())
    };
    match properties.as_object() {
        Some(map) if map.iter().any(|(k, v)| is_empty_bucket(k, v)) => {
            let kept: serde_json::Map<String, serde_json::Value> = map
                .iter()
                .filter(|(k, v)| !is_empty_bucket(k, v))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            std::borrow::Cow::Owned(serde_json::Value::Object(kept))
        }
        _ => std::borrow::Cow::Borrowed(properties),
    }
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

    #[test]
    fn same_kind_equates_a_name_with_its_subtype_and_nothing_across_kinds() {
        assert!(same_kind("text", "text"));
        assert!(same_kind("collection", "sync-collection"));
        assert!(same_kind("sync-person", "person"));
        for (a, b) in [
            ("collection", "person"),
            ("sync-collection", "sync-person"),
            ("text", "collection"),
            ("task", "sync-collection"),
        ] {
            assert!(!same_kind(a, b), "{a} {b}");
        }
    }

    #[test]
    fn a_subtype_is_its_base_for_comparison_and_an_empty_bucket_is_not_content() {
        use serde_json::json;
        assert_eq!(base_kind("sync-collection"), "collection");
        assert_eq!(base_kind("sync-person"), "person");
        assert_eq!(base_kind("collection"), "collection");
        assert_eq!(base_kind("text"), "text");

        let retyped = json!({ "collection": { "description": "d" }, "sync-collection": {} });
        assert_eq!(
            *without_empty_subtype_buckets(&retyped),
            json!({ "collection": { "description": "d" } })
        );
        let owned = json!({ "sync-collection": { "owner_person_id": "p" } });
        assert_eq!(*without_empty_subtype_buckets(&owned), owned);
        let other = json!({ "text": {}, "task": {} });
        assert!(matches!(
            without_empty_subtype_buckets(&other),
            std::borrow::Cow::Borrowed(_)
        ));
        assert_eq!(*without_empty_subtype_buckets(&json!(null)), json!(null));
    }
}
