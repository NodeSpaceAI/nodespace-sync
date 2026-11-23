//! The node kinds Sync treats as a family, and where Sync keeps its per-node state
//! (sync#992, ADR-105).
//!
//! On a device a person is a `person` and a collection is a `collection`, before and
//! after a database is bound. Sync's state on them is two declared `system` custom fields
//! (ADR-112 section 12), stored under their bare names:
//! `auth_status` in a person's `person` bucket and `owner_person_id` in a
//! collection's `collection` bucket ([`AUTH_STATUS`], [`OWNER_PERSON_ID`]).
//!
//! The workspace's tenant schema still reads that state, and names the two kinds, in
//! the shape of ADR-083: a type `sync-person` / `sync-collection` and a bucket of the
//! same name (`properties.sync-collection.owner_person_id`), which its access rules key
//! on. Until the workspace accepts the state fields, this module is the one place
//! that knows both shapes: [`properties_to_wire`] and [`properties_from_wire`] convert
//! a node's properties at the device boundary, and nothing else in Sync names the
//! workspace's subtypes. Delete the conversion with the workspace's change.

use serde_json::{Map, Value};
use std::borrow::Cow;

/// The core person type.
pub const PERSON: &str = "person";

/// The workspace's name for a bound person (the wire only; never a type on a device).
pub const WIRE_SYNC_PERSON: &str = "sync-person";

/// The core collection type.
pub const COLLECTION: &str = "collection";

/// The workspace's name for a Sync collection (the wire only; never a type on a device).
pub const WIRE_SYNC_COLLECTION: &str = "sync-collection";

/// The key of a person's Sync state: `local` or `bound`.
pub const AUTH_STATUS: &str = "auth_status";

/// The key of a collection's owner: the person a private collection belongs to.
pub const OWNER_PERSON_ID: &str = "owner_person_id";

/// Every type name of the person kind, as a row of the workspace can carry it.
pub const PERSON_KINDS: [&str; 2] = [PERSON, WIRE_SYNC_PERSON];

/// Every type name of the collection kind, as a row of the workspace can carry it.
pub const COLLECTION_KINDS: [&str; 2] = [COLLECTION, WIRE_SYNC_COLLECTION];

/// Whether `node_type` is a person: `person`, or the workspace's name for one.
pub fn is_person(node_type: &str) -> bool {
    PERSON_KINDS.contains(&node_type)
}

/// Whether `node_type` is a collection: `collection`, or the workspace's name for one.
pub fn is_collection(node_type: &str) -> bool {
    COLLECTION_KINDS.contains(&node_type)
}

/// Whether two type names are the same kind: equal, or both persons, or both
/// collections. A row typed `collection` in the cloud and `sync-collection` in another
/// row of the same workspace holds the same kind; only the name differs.
pub fn same_kind(a: &str, b: &str) -> bool {
    a == b || (is_person(a) && is_person(b)) || (is_collection(a) && is_collection(b))
}

/// The core type `node_type` stands for: the workspace's subtype is its base, anything
/// else is itself.
pub fn base_kind(node_type: &str) -> &str {
    match node_type {
        WIRE_SYNC_PERSON => PERSON,
        WIRE_SYNC_COLLECTION => COLLECTION,
        other => other,
    }
}

/// Is `value` one of the two `auth_status` values?
pub fn is_auth_status(value: &Value) -> bool {
    matches!(value.as_str(), Some("local" | "bound"))
}

/// Is `value` a usable owner: a non-empty string?
pub fn is_owner_person_id(value: &Value) -> bool {
    value.as_str().is_some_and(|s| !s.trim().is_empty())
}

/// `properties` with the person's `auth_status` set to `status` in the `person`
/// bucket, other keys kept. A status outside `local`/`bound` is refused: the key is
/// stored undeclared, so this is where its vocabulary is held.
pub fn with_auth_status(properties: &Value, status: &str) -> Result<Value, String> {
    if !is_auth_status(&Value::String(status.to_string())) {
        return Err(format!(
            "Invalid {AUTH_STATUS} {status:?}: must be one of local, bound"
        ));
    }
    with_state_key(
        properties,
        PERSON,
        AUTH_STATUS,
        Value::String(status.to_string()),
    )
}

/// `properties` with the collection's `owner_person_id` set to `owner` in the
/// `collection` bucket, other keys kept. An empty owner is refused.
pub fn with_owner_person_id(properties: &Value, owner: &str) -> Result<Value, String> {
    if owner.trim().is_empty() {
        return Err(format!("{OWNER_PERSON_ID} must be a non-empty string"));
    }
    with_state_key(
        properties,
        COLLECTION,
        OWNER_PERSON_ID,
        Value::String(owner.to_string()),
    )
}

fn with_state_key(
    properties: &Value,
    bucket: &str,
    key: &str,
    value: Value,
) -> Result<Value, String> {
    let mut owned = match properties {
        Value::Null => Value::Object(Map::new()),
        other => other.clone(),
    };
    let map = owned
        .as_object_mut()
        .ok_or_else(|| "properties must be an object".to_string())?;
    let bucket = map
        .entry(bucket)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| format!("{bucket} must be an object"))?;
    bucket.insert(key.to_string(), value);
    Ok(owned)
}

/// Is `key` the field Sync declares in `bucket` (`auth_status` in `person`,
/// `owner_person_id` in `collection`)?
pub fn is_sync_state_key(bucket: &str, key: &str) -> bool {
    STATE_FIELDS
        .iter()
        .any(|f| f.core_bucket == bucket && f.state_key == key)
}

/// Test helper: does any object in the JSON `text` (a row, a patch, a request body) hold Sync's
/// state in the place a device holds it: `owner_person_id` in a `collection` bucket or
/// `auth_status` in a `person` bucket? The legacy wire shape holds the same values in the
/// `sync-collection` / `sync-person` buckets, which this does not count.
#[cfg(test)]
pub(crate) fn state_in_core_bucket(text: &str) -> bool {
    fn walk(v: &Value) -> bool {
        match v {
            Value::Object(m) => {
                STATE_FIELDS.iter().any(|f| {
                    m.get(f.core_bucket)
                        .and_then(Value::as_object)
                        .is_some_and(|b| b.contains_key(f.state_key))
                }) || m.values().any(walk)
            }
            Value::Array(a) => a.iter().any(walk),
            _ => false,
        }
    }
    walk(&serde_json::from_str::<Value>(text).expect("a JSON body"))
}

/// The prefixed spellings of Sync's two state fields, as the build before ADR-112 stored them
/// on a device and as the cloud of migration 33 (`typed_wire_level()` 2) still holds them:
/// `(core bucket, prefixed key, bare key)`. They are only ever READ, to carry a value to its
/// bare key and to keep a row that names a prefixed owner private; nothing writes them.
const PREFIXED_STATE: [(&str, &str, &str); 2] = [
    (PERSON, "plugin:auth_status", AUTH_STATUS),
    (COLLECTION, "plugin:owner_person_id", OWNER_PERSON_ID),
];

/// `properties` with a prefixed state key moved to its bare name in the same bucket (the
/// bare key wins when both are present). Borrowed when there is none.
pub fn without_prefixed_state(properties: &Value) -> Cow<'_, Value> {
    let has = |(bucket, old, _): &(&str, &str, &str)| {
        properties
            .get(*bucket)
            .and_then(Value::as_object)
            .is_some_and(|b| b.contains_key(*old))
    };
    if !PREFIXED_STATE.iter().any(has) {
        return Cow::Borrowed(properties);
    }
    let mut owned = properties.clone();
    for (bucket, old, bare) in PREFIXED_STATE.iter().filter(|e| has(e)) {
        if let Some(b) = owned.get_mut(*bucket).and_then(Value::as_object_mut) {
            if let Some(value) = b.remove(*old) {
                b.entry(bare.to_string()).or_insert(value);
            }
        }
    }
    Cow::Owned(owned)
}

/// Mark in `new` every prefixed state key `existing` holds as removed (`null`), the way
/// [`retire_wire_buckets`] retires a bucket: core merges a property write into the stored
/// properties and has no other way to remove a key.
pub fn retire_prefixed_state(existing: &Value, new: &mut Value) {
    for (bucket, old, _) in PREFIXED_STATE.iter() {
        let held = existing
            .get(*bucket)
            .and_then(Value::as_object)
            .is_some_and(|b| b.contains_key(*old));
        if let (true, Some(b)) = (held, new.get_mut(*bucket).and_then(Value::as_object_mut)) {
            b.insert((*old).to_string(), Value::Null);
        }
    }
}

/// Does a node's own `properties` still hold a prefixed state key (a database the build
/// before ADR-112 wrote)?
pub fn holds_prefixed_state(properties: &Value) -> bool {
    matches!(without_prefixed_state(properties), Cow::Owned(_))
}

/// The person's `auth_status` (`local` or `bound`), when it carries a usable one.
pub fn auth_status_of(properties: &Value) -> Option<&str> {
    properties
        .get(PERSON)?
        .get(AUTH_STATUS)
        .filter(|v| is_auth_status(v))?
        .as_str()
}

/// The person a private collection belongs to, when it names a usable one.
pub fn owner_person_id_of(properties: &Value) -> Option<&str> {
    properties
        .get(COLLECTION)?
        .get(OWNER_PERSON_ID)
        .filter(|v| is_owner_person_id(v))?
        .as_str()
        .map(str::trim)
}

/// Does a cloud row's `properties` name an owner at all, in either shape the workspace can
/// hold, whatever its value (JSON null aside)? That is what makes a collection private in
/// the cloud's own test (`->> IS NOT NULL`, a blank string included).
pub fn names_an_owner_on_wire(properties: &Value) -> bool {
    let present = |bucket: &str, key: &str| {
        properties
            .get(bucket)
            .and_then(|b| b.get(key))
            .is_some_and(|o| !o.is_null())
    };
    present(WIRE_SYNC_COLLECTION, "owner_person_id")
        || present(COLLECTION, OWNER_PERSON_ID)
        || present(COLLECTION, "plugin:owner_person_id")
}

/// `properties` in the one shape two rows are compared in, whichever shape each came in
/// (a device's row as it is built, a cloud row as the workspace holds it): the legacy
/// buckets, with an empty or retired bucket left out. Idempotent.
pub fn canonical_properties(properties: &Value) -> Value {
    properties_to_wire(&without_empty_subtype_buckets(properties)).into_owned()
}

/// Is `value` the mark of a retired bucket of the workspace's? `null`: the node held a core
/// bucket already. `false`: the move had to add the empty core bucket (see
/// [`retire_wire_buckets`]), which the digest must not count.
fn is_retired(value: &Value) -> bool {
    value.is_null() || *value == Value::Bool(false)
}

/// One field of Sync's per-node state and where the workspace keeps it.
struct StateField {
    /// The core bucket the state field lives in, on a device.
    core_bucket: &'static str,
    state_key: &'static str,
    /// The workspace's bucket and field for the same value.
    wire_bucket: &'static str,
    wire_field: &'static str,
    usable: fn(&Value) -> bool,
}

const STATE_FIELDS: [StateField; 2] = [
    StateField {
        core_bucket: PERSON,
        state_key: AUTH_STATUS,
        wire_bucket: WIRE_SYNC_PERSON,
        wire_field: "auth_status",
        usable: is_auth_status,
    },
    StateField {
        core_bucket: COLLECTION,
        state_key: OWNER_PERSON_ID,
        wire_bucket: WIRE_SYNC_COLLECTION,
        wire_field: "owner_person_id",
        usable: is_owner_person_id,
    },
];

/// `properties` with Sync's state fields written the way the workspace reads them: a
/// usable `auth_status` / `owner_person_id` becomes the field of the
/// `sync-person` / `sync-collection` bucket, and the state field is removed from its
/// core bucket (the bucket too, when nothing else is in it). An unusable value is not
/// sent. A bucket of the workspace's that holds `null` is the mark [`retire_wire_buckets`]
/// leaves on a node that once held one: it is dropped. Borrowed when there is nothing to
/// convert, and idempotent.
pub fn properties_to_wire(properties: &Value) -> Cow<'_, Value> {
    match without_prefixed_state(properties) {
        Cow::Borrowed(plain) => to_wire_inner(plain),
        Cow::Owned(renamed) => Cow::Owned(to_wire_inner(&renamed).into_owned()),
    }
}

fn to_wire_inner(properties: &Value) -> Cow<'_, Value> {
    let has_key = |f: &StateField| {
        properties
            .get(f.core_bucket)
            .and_then(Value::as_object)
            .is_some_and(|b| b.contains_key(f.state_key))
    };
    let retired = |f: &StateField| properties.get(f.wire_bucket).is_some_and(is_retired);
    if !STATE_FIELDS.iter().any(|f| has_key(f) || retired(f)) {
        return Cow::Borrowed(properties);
    }
    let mut owned = properties.clone();
    let Some(map) = owned.as_object_mut() else {
        return Cow::Borrowed(properties);
    };
    for f in STATE_FIELDS.iter() {
        if map.get(f.wire_bucket).is_some_and(is_retired) {
            map.remove(f.wire_bucket);
        }
        if !has_key(f) {
            continue;
        }
        let taken = map
            .get_mut(f.core_bucket)
            .and_then(Value::as_object_mut)
            .and_then(|b| b.remove(f.state_key));
        if map
            .get(f.core_bucket)
            .and_then(Value::as_object)
            .is_some_and(Map::is_empty)
        {
            map.remove(f.core_bucket);
        }
        if let Some(value) = taken.filter(f.usable) {
            let bucket = map
                .entry(f.wire_bucket)
                .or_insert_with(|| Value::Object(Map::new()));
            if !bucket.is_object() {
                *bucket = Value::Object(Map::new());
            }
            if let Some(bucket) = bucket.as_object_mut() {
                bucket.insert(f.wire_field.to_string(), value);
            }
        }
    }
    Cow::Owned(owned)
}

/// Mark in `new` every bucket of the workspace's that `existing` holds and `new` does not
/// as retired (`null`). Core merges a property write into the stored properties and has
/// no way to remove a key, so a node moved from a subtype's bucket to the state field
/// would otherwise keep the old bucket beside the new key, and a later change of the key
/// would leave the two disagreeing. A retired bucket is inert: [`properties_to_wire`]
/// drops it and the content digest ignores it. The write also carries the core bucket
/// (empty when need be), which core requires to read the properties as stored ones.
pub fn retire_wire_buckets(existing: &Value, new: &mut Value) {
    let Some(map) = new.as_object_mut() else {
        return;
    };
    for f in STATE_FIELDS.iter() {
        if existing.get(f.wire_bucket).is_some_and(|b| !is_retired(b))
            && !map.contains_key(f.wire_bucket)
        {
            // Core reads a property write with no object under the type's own name as a
            // flat write of fields, and would refuse the retired key as one: the core
            // bucket is there, empty when nothing else is (an empty bucket merges nothing).
            // When the move adds it, the mark is `false` instead of `null`, so the digest
            // can leave that bucket out and the node digests as it did before the move.
            let added = !map.contains_key(f.core_bucket);
            if added {
                map.insert(f.core_bucket.to_string(), Value::Object(Map::new()));
            }
            map.insert(
                f.wire_bucket.to_string(),
                if added {
                    Value::Bool(false)
                } else {
                    Value::Null
                },
            );
        }
    }
}

/// `properties` of a row of the workspace as a device holds them: the usable field of a
/// `sync-person` / `sync-collection` bucket becomes the state field of the core
/// bucket, and the bucket is removed (its other keys are the workspace's, kept by the
/// push, which puts the workspace's own keys back before a write). Borrowed when there
/// is no such bucket.
pub fn properties_from_wire(properties: &Value) -> Cow<'_, Value> {
    match without_prefixed_state(properties) {
        Cow::Borrowed(plain) => from_wire_inner(plain),
        Cow::Owned(renamed) => Cow::Owned(from_wire_inner(&renamed).into_owned()),
    }
}

fn from_wire_inner(properties: &Value) -> Cow<'_, Value> {
    let has_bucket = |f: &StateField| properties.get(f.wire_bucket).is_some();
    if !STATE_FIELDS.iter().any(has_bucket) {
        return Cow::Borrowed(properties);
    }
    let mut owned = properties.clone();
    let Some(map) = owned.as_object_mut() else {
        return Cow::Borrowed(properties);
    };
    for f in STATE_FIELDS.iter().filter(|f| has_bucket(f)) {
        let theirs = map.remove(f.wire_bucket);
        let value = theirs
            .as_ref()
            .and_then(|b| b.get(f.wire_field))
            .filter(|v| (f.usable)(v))
            .cloned();
        if let Some(value) = value {
            let bucket = map
                .entry(f.core_bucket)
                .or_insert_with(|| Value::Object(Map::new()));
            if let Some(bucket) = bucket.as_object_mut() {
                bucket.insert(f.state_key.to_string(), value);
            }
        }
    }
    Cow::Owned(owned)
}

/// `properties` without the empty (or retired, `null`) buckets of the workspace's
/// subtypes: a row of the workspace may carry an empty one, which is not content. A bucket with a field in it
/// is content and stays. Borrowed when there is nothing to remove.
pub fn without_empty_subtype_buckets(properties: &Value) -> Cow<'_, Value> {
    let is_empty_bucket = |key: &str, value: &Value| {
        (key == WIRE_SYNC_PERSON || key == WIRE_SYNC_COLLECTION)
            && (is_retired(value) || value.as_object().is_some_and(|o| o.is_empty()))
    };
    // The core bucket a move added beside a `false` mark is not content, when empty.
    let added_core_bucket = |key: &str, value: &Value| {
        STATE_FIELDS.iter().any(|f| {
            f.core_bucket == key
                && value.as_object().is_some_and(Map::is_empty)
                && properties.get(f.wire_bucket) == Some(&Value::Bool(false))
        })
    };
    match properties.as_object() {
        Some(map)
            if map
                .iter()
                .any(|(k, v)| is_empty_bucket(k, v) || added_core_bucket(k, v)) =>
        {
            let kept: Map<String, Value> = map
                .iter()
                .filter(|(k, v)| !is_empty_bucket(k, v) && !added_core_bucket(k, v))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            Cow::Owned(Value::Object(kept))
        }
        _ => Cow::Borrowed(properties),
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

    #[test]
    fn state_keys_become_the_workspaces_bucket_on_the_way_out() {
        use serde_json::json;
        let local = json!({
            "collection": { "description": "d", OWNER_PERSON_ID: "p-1" },
            "person": { AUTH_STATUS: "bound", "first_name": "Ada" },
        });
        assert_eq!(
            *properties_to_wire(&local),
            json!({
                "collection": { "description": "d" },
                "person": { "first_name": "Ada" },
                "sync-collection": { "owner_person_id": "p-1" },
                "sync-person": { "auth_status": "bound" },
            })
        );
        // A core bucket left empty goes with its key; idempotent; borrowed when nothing to do.
        let only = json!({ "collection": { OWNER_PERSON_ID: "p-1" } });
        let wire = properties_to_wire(&only).into_owned();
        assert_eq!(
            wire,
            json!({ "sync-collection": { "owner_person_id": "p-1" } })
        );
        assert!(matches!(properties_to_wire(&wire), Cow::Borrowed(_)));
        // An unusable value is not sent, and its key never reaches the workspace.
        for bad in [json!(null), json!("  "), json!(3)] {
            let local = json!({ "collection": { OWNER_PERSON_ID: bad, "description": "d" } });
            assert_eq!(
                *properties_to_wire(&local),
                json!({ "collection": { "description": "d" } })
            );
        }
        assert_eq!(
            *properties_to_wire(&json!({ "person": { AUTH_STATUS: "connected" } })),
            json!({})
        );
        assert_eq!(*properties_to_wire(&json!(null)), json!(null));
    }

    #[test]
    fn a_prefixed_state_key_is_carried_to_its_bare_name_in_both_directions() {
        let old = serde_json::json!({
            "collection": { "description": "d", "plugin:owner_person_id": "p-1" },
            "person": { "plugin:auth_status": "bound" }
        });
        assert!(holds_prefixed_state(&old));
        let bare = serde_json::json!({
            "collection": { "description": "d", "owner_person_id": "p-1" },
            "person": { "auth_status": "bound" }
        });
        assert_eq!(*without_prefixed_state(&old), bare);
        assert_eq!(*properties_from_wire(&old), bare);
        assert!(!holds_prefixed_state(&bare));
        // A legacy-shape push never carries the prefixed key either.
        assert_eq!(
            properties_to_wire(&old)["sync-collection"]["owner_person_id"],
            "p-1"
        );
        assert!(names_an_owner_on_wire(&old));
        // The bare key wins over a stale prefixed one.
        let both = serde_json::json!({ "collection": { "owner_person_id": "new", "plugin:owner_person_id": "old" } });
        assert_eq!(
            without_prefixed_state(&both)["collection"]["owner_person_id"],
            "new"
        );
    }

    #[test]
    fn the_workspaces_bucket_becomes_state_keys_on_the_way_in() {
        use serde_json::json;
        let wire = json!({
            "collection": { "description": "d" },
            "sync-collection": { "owner_person_id": "p-1", "newer_key": 7 },
            "sync-person": { "auth_status": "bound" },
        });
        assert_eq!(
            *properties_from_wire(&wire),
            json!({
                "collection": { "description": "d", OWNER_PERSON_ID: "p-1" },
                "person": { AUTH_STATUS: "bound" },
            })
        );
        // An unusable field and an empty bucket leave no key and no bucket.
        for bucket in [
            json!({ "owner_person_id": "  " }),
            json!({ "owner_person_id": null }),
            json!({ "other": 1 }),
            json!({}),
        ] {
            assert_eq!(
                *properties_from_wire(&json!({ "sync-collection": bucket })),
                json!({})
            );
        }
        // No bucket of the workspace's: nothing to convert, nothing allocated.
        let plain = json!({ "collection": { "description": "d" } });
        assert!(matches!(properties_from_wire(&plain), Cow::Borrowed(_)));
        // Round trip.
        let local = json!({ "collection": { "description": "d", OWNER_PERSON_ID: "p-1" } });
        assert_eq!(*properties_from_wire(&properties_to_wire(&local)), local);
    }

    #[test]
    fn the_writers_hold_the_vocabulary_and_the_readers_ignore_unusable_values() {
        use serde_json::json;
        let base = json!({ "person": { "first_name": "Ada" } });
        for ok in ["local", "bound"] {
            let p = with_auth_status(&base, ok).unwrap();
            assert_eq!(auth_status_of(&p), Some(ok));
            assert_eq!(p["person"]["first_name"], "Ada");
        }
        for bad in ["", "connected", "Bound"] {
            assert!(with_auth_status(&base, bad).is_err(), "{bad:?}");
        }
        assert!(with_owner_person_id(&json!({}), " ").is_err());
        let c = with_owner_person_id(&json!(null), "p-1").unwrap();
        assert_eq!(owner_person_id_of(&c), Some("p-1"));
        assert!(with_auth_status(&json!(3), "bound").is_err());
        assert_eq!(
            auth_status_of(&json!({ "person": { AUTH_STATUS: "x" } })),
            None
        );
        assert_eq!(
            owner_person_id_of(&json!({ "collection": { OWNER_PERSON_ID: "" } })),
            None
        );
    }

    /// The move off the subtypes digests as it did before: a node stored with only an
    /// empty subtype bucket (digest of `{}` under the old rule) and one that also held an
    /// empty core bucket (digest of `{"collection":{}}`) keep their digests when the
    /// bucket is retired, though the write has to add the empty core bucket to the first.
    #[test]
    fn retiring_a_bucket_keeps_the_digest_of_the_node() {
        use serde_json::json;
        // What the old code made of each stored shape.
        let old_only_sub =
            without_empty_subtype_buckets(&json!({ "sync-collection": {} })).into_owned();
        assert_eq!(old_only_sub, json!({}));
        let old_with_core =
            without_empty_subtype_buckets(&json!({ "collection": {}, "sync-collection": {} }))
                .into_owned();
        assert_eq!(old_with_core, json!({ "collection": {} }));
        // What the move writes for each.
        let mut a = json!({});
        retire_wire_buckets(&json!({ "sync-collection": {} }), &mut a);
        assert_eq!(a, json!({ "collection": {}, "sync-collection": false }));
        let mut b = json!({ "collection": {} });
        retire_wire_buckets(&json!({ "collection": {}, "sync-collection": {} }), &mut b);
        assert_eq!(b, json!({ "collection": {}, "sync-collection": null }));
        assert_eq!(*without_empty_subtype_buckets(&a), old_only_sub);
        assert_eq!(*without_empty_subtype_buckets(&b), old_with_core);
        // Never sent to the workspace.
        assert_eq!(*properties_to_wire(&a), json!({ "collection": {} }));
    }

    #[test]
    fn a_row_in_either_shape_has_one_canonical_form_and_names_its_owner() {
        let legacy = serde_json::json!({
            "collection": { "description": "d" },
            "sync-collection": { "owner_person_id": "p-1" }
        });
        let plugin =
            serde_json::json!({ "collection": { "description": "d", "owner_person_id": "p-1" } });
        assert_eq!(canonical_properties(&legacy), canonical_properties(&plugin));
        assert_eq!(
            canonical_properties(&canonical_properties(&plugin)),
            canonical_properties(&plugin),
            "idempotent"
        );
        // A retired mark and an empty bucket are not content in either shape.
        let retired =
            serde_json::json!({ "collection": { "description": "d" }, "sync-collection": null });
        assert_eq!(
            canonical_properties(&retired),
            canonical_properties(&serde_json::json!({ "collection": { "description": "d" } }))
        );
        assert!(names_an_owner_on_wire(&legacy));
        assert!(names_an_owner_on_wire(&plugin));
        assert!(!names_an_owner_on_wire(&retired));
        assert!(!names_an_owner_on_wire(
            &serde_json::json!({ "collection": { "owner_person_id": null } })
        ));
        assert!(!names_an_owner_on_wire(
            &serde_json::json!({ "person": { "owner_person_id": "p" } })
        ));
    }
}
