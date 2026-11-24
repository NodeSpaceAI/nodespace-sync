//! The node kinds Sync treats as a family, and where Sync keeps its per-node state
//! (ADR-105, ADR-112 section 12).
//!
//! A person is a `person` and a collection is a `collection`, on a device and on the
//! wire. Sync's state on them is two declared `system` custom fields, stored under
//! their bare names: `auth_status` in a person's `person` bucket and `owner_person_id` in
//! a collection's `collection` bucket ([`AUTH_STATUS`], [`OWNER_PERSON_ID`]).
//!
//! Earlier Sync builds held the same state as the subtypes `sync-person` /
//! `sync-collection` (a type and a bucket of that name) and, for a while, under a
//! `plugin:` prefix. Those shapes are neither sent nor accepted any more:
//! [`retired_shape`] names a row that is in one of them (a pulled row is set aside, a row
//! about to be pushed is refused). The functions marked as local-database conversions only
//! move a database an older build wrote to the declared fields at a session start.

use serde_json::{Map, Value};
use std::borrow::Cow;

/// The core person type.
pub const PERSON: &str = "person";

/// The core collection type.
pub const COLLECTION: &str = "collection";

/// The name an older Sync build gave a bound person's type and bucket. Never a type on
/// the wire or on a device now; held only to read an old local database and to refuse a row.
pub const LEGACY_SYNC_PERSON: &str = "sync-person";

/// The name an older Sync build gave a collection's type and bucket (see
/// [`LEGACY_SYNC_PERSON`]).
pub const LEGACY_SYNC_COLLECTION: &str = "sync-collection";

/// The key of a person's Sync state: `local` or `bound`.
pub const AUTH_STATUS: &str = "auth_status";

/// The key of a collection's owner: the person a private collection belongs to.
pub const OWNER_PERSON_ID: &str = "owner_person_id";

/// Every type name of the person kind.
pub const PERSON_KINDS: [&str; 1] = [PERSON];

/// Every type name of the collection kind.
pub const COLLECTION_KINDS: [&str; 1] = [COLLECTION];

/// Whether `node_type` is a person.
pub fn is_person(node_type: &str) -> bool {
    PERSON_KINDS.contains(&node_type)
}

/// Whether `node_type` is a collection.
pub fn is_collection(node_type: &str) -> bool {
    COLLECTION_KINDS.contains(&node_type)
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

/// The prefixed spellings of Sync's two state fields, as the build before ADR-112 stored them
/// on a device (and the first form of the cloud's migration 33 held them):
/// `(core bucket, prefixed key, bare key)`. They are only ever READ, to carry a value of an old
/// local database to its bare key and to name a row that still holds one ([`retired_shape`]);
/// nothing writes them.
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

/// Does a node's own `properties` hold a prefixed state value that has no bare key yet (a
/// database the build before ADR-112 wrote)? Core cannot remove a stored key, so once the bare
/// key is written the prefixed one stays behind inert and is no longer reported.
pub fn holds_prefixed_state(properties: &Value) -> bool {
    PREFIXED_STATE.iter().any(|(bucket, old, bare)| {
        let b = properties.get(*bucket).and_then(Value::as_object);
        b.is_some_and(|b| b.contains_key(*old) && !b.contains_key(*bare))
    })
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

/// Does a cloud row's `properties` name an owner in the `collection` bucket, whatever its
/// value (JSON null aside)? That is what makes a collection private in the cloud's own
/// test (`->> IS NOT NULL`, a blank string included).
pub fn names_an_owner(properties: &Value) -> bool {
    properties
        .get(COLLECTION)
        .and_then(|b| b.get(OWNER_PERSON_ID))
        .is_some_and(|o| !o.is_null())
}

/// Why a row is in a shape Sync no longer sends or accepts, or `None` when it is not: its
/// type is one of the retired subtype names, it carries a bucket of one, or it holds Sync's
/// state under the `plugin:` prefix. A workspace at `typed_wire_level() >= 3` refuses such a
/// row and never sends one.
pub fn retired_shape(node_type: &str, properties: &Value) -> Option<&'static str> {
    if node_type == LEGACY_SYNC_PERSON || node_type == LEGACY_SYNC_COLLECTION {
        return Some("a retired Sync subtype name");
    }
    if STATE_FIELDS.iter().any(|f| {
        properties
            .get(f.legacy_bucket)
            .is_some_and(|b| !is_retired(b))
    }) {
        return Some("a retired Sync subtype bucket");
    }
    if holds_prefixed_key(properties) {
        return Some("a plugin-prefixed Sync state key");
    }
    None
}

/// `properties` without the retired marks (`null` or `false`) a database converted by an
/// older build keeps in place of a `sync-person` / `sync-collection` bucket (core cannot
/// remove a stored key). They are inert on the device and never sent. Borrowed when there is
/// none.
pub fn without_retired_marks(properties: &Value) -> Cow<'_, Value> {
    let is_mark = |f: &StateField| properties.get(f.legacy_bucket).is_some_and(is_retired);
    if !STATE_FIELDS.iter().any(is_mark) {
        return Cow::Borrowed(properties);
    }
    let mut owned = properties.clone();
    if let Some(map) = owned.as_object_mut() {
        for f in STATE_FIELDS.iter().filter(|f| is_mark(f)) {
            map.remove(f.legacy_bucket);
        }
    }
    Cow::Owned(owned)
}

/// Does `properties` hold a prefixed state key in its core bucket (whatever else is there)?
fn holds_prefixed_key(properties: &Value) -> bool {
    PREFIXED_STATE.iter().any(|(bucket, old, _)| {
        properties
            .get(*bucket)
            .and_then(Value::as_object)
            .is_some_and(|b| b.contains_key(*old))
    })
}

/// Is `value` the mark of a retired bucket? `null`: the node held a core bucket already.
/// `false`: the move had to add the empty core bucket (see [`retire_legacy_buckets`]).
fn is_retired(value: &Value) -> bool {
    value.is_null() || *value == Value::Bool(false)
}

/// One field of Sync's per-node state and where an older build kept it.
struct StateField {
    /// The core bucket the state field lives in.
    core_bucket: &'static str,
    state_key: &'static str,
    /// The older build's bucket and field for the same value.
    legacy_bucket: &'static str,
    legacy_field: &'static str,
    usable: fn(&Value) -> bool,
}

const STATE_FIELDS: [StateField; 2] = [
    StateField {
        core_bucket: PERSON,
        state_key: AUTH_STATUS,
        legacy_bucket: LEGACY_SYNC_PERSON,
        legacy_field: "auth_status",
        usable: is_auth_status,
    },
    StateField {
        core_bucket: COLLECTION,
        state_key: OWNER_PERSON_ID,
        legacy_bucket: LEGACY_SYNC_COLLECTION,
        legacy_field: "owner_person_id",
        usable: is_owner_person_id,
    },
];

/// Local-database conversion (session start only): mark in `new` every bucket of the workspace's that `existing` holds and `new` does not
/// as retired (`null`). Core merges a property write into the stored properties and has
/// no way to remove a key, so a node moved from a subtype's bucket to the state field
/// would otherwise keep the old bucket beside the new key, and a later change of the key
/// would leave the two disagreeing. The write also carries the core bucket
/// (empty when need be), which core requires to read the properties as stored ones.
pub fn retire_legacy_buckets(existing: &Value, new: &mut Value) {
    let Some(map) = new.as_object_mut() else {
        return;
    };
    for f in STATE_FIELDS.iter() {
        if existing
            .get(f.legacy_bucket)
            .is_some_and(|b| !is_retired(b))
            && !map.contains_key(f.legacy_bucket)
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
                f.legacy_bucket.to_string(),
                if added {
                    Value::Bool(false)
                } else {
                    Value::Null
                },
            );
        }
    }
}

/// Local-database conversion (session start only): `properties` of a node an older build
/// stored, where the usable field of a `sync-person` / `sync-collection` bucket becomes the
/// state field of the core bucket and the bucket is removed. Borrowed when there is no
/// such bucket.
pub fn properties_from_legacy_buckets(properties: &Value) -> Cow<'_, Value> {
    match without_prefixed_state(properties) {
        Cow::Borrowed(plain) => from_legacy_inner(plain),
        Cow::Owned(renamed) => Cow::Owned(from_legacy_inner(&renamed).into_owned()),
    }
}

fn from_legacy_inner(properties: &Value) -> Cow<'_, Value> {
    let has_bucket = |f: &StateField| properties.get(f.legacy_bucket).is_some();
    if !STATE_FIELDS.iter().any(has_bucket) {
        return Cow::Borrowed(properties);
    }
    let mut owned = properties.clone();
    let Some(map) = owned.as_object_mut() else {
        return Cow::Borrowed(properties);
    };
    for f in STATE_FIELDS.iter().filter(|f| has_bucket(f)) {
        let theirs = map.remove(f.legacy_bucket);
        let value = theirs
            .as_ref()
            .and_then(|b| b.get(f.legacy_field))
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

/// The type a content digest is taken over: the core type, whichever of the retired subtype
/// names a node of an old local database still carries (earlier builds digested a subtype as its
/// base type, and a digest recorded then must still match).
pub fn digest_node_type(node_type: &str) -> &str {
    match node_type {
        LEGACY_SYNC_PERSON => PERSON,
        LEGACY_SYNC_COLLECTION => COLLECTION,
        other => other,
    }
}

/// The form of a node's properties that a content digest is computed over (the one place
/// the old subtype buckets still exist as a SHAPE, never on the wire): Sync's state
/// fields are held under the `sync-person` / `sync-collection` bucket, a retired or empty
/// bucket is left out. Digests recorded as "what was last synced" by earlier builds were
/// computed over this form, so it stays the form the digest is taken over: a node that
/// has not changed keeps its digest across the upgrade, and a peer's edit arriving after
/// it is not mistaken for a local edit. Borrowed when nothing changes.
pub fn digest_properties(properties: &Value) -> Cow<'_, Value> {
    match without_empty_subtype_buckets(properties) {
        Cow::Borrowed(plain) => legacy_shape(plain),
        Cow::Owned(trimmed) => Cow::Owned(legacy_shape(&trimmed).into_owned()),
    }
}

/// `properties` with Sync's state fields written the way the workspace reads them: a
/// usable `auth_status` / `owner_person_id` becomes the field of the
/// `sync-person` / `sync-collection` bucket, and the state field is removed from its
/// core bucket (the bucket too, when nothing else is in it). An unusable value is not
/// sent. A bucket of the workspace's that holds `null` is the mark [`retire_legacy_buckets`]
/// leaves on a node that once held one: it is dropped. Borrowed when there is nothing to
/// convert, and idempotent.
fn legacy_shape(properties: &Value) -> Cow<'_, Value> {
    match without_prefixed_state(properties) {
        Cow::Borrowed(plain) => legacy_shape_inner(plain),
        Cow::Owned(renamed) => Cow::Owned(legacy_shape_inner(&renamed).into_owned()),
    }
}

fn legacy_shape_inner(properties: &Value) -> Cow<'_, Value> {
    let has_key = |f: &StateField| {
        properties
            .get(f.core_bucket)
            .and_then(Value::as_object)
            .is_some_and(|b| b.contains_key(f.state_key))
    };
    let retired = |f: &StateField| properties.get(f.legacy_bucket).is_some_and(is_retired);
    if !STATE_FIELDS.iter().any(|f| has_key(f) || retired(f)) {
        return Cow::Borrowed(properties);
    }
    let mut owned = properties.clone();
    let Some(map) = owned.as_object_mut() else {
        return Cow::Borrowed(properties);
    };
    for f in STATE_FIELDS.iter() {
        if map.get(f.legacy_bucket).is_some_and(is_retired) {
            map.remove(f.legacy_bucket);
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
                .entry(f.legacy_bucket)
                .or_insert_with(|| Value::Object(Map::new()));
            if !bucket.is_object() {
                *bucket = Value::Object(Map::new());
            }
            if let Some(bucket) = bucket.as_object_mut() {
                bucket.insert(f.legacy_field.to_string(), value);
            }
        }
    }
    Cow::Owned(owned)
}

/// `properties` without the empty (or retired, `null`) buckets of the workspace's
/// subtypes: a row of the workspace may carry an empty one, which is not content. A bucket with a field in it
/// is content and stays. Borrowed when there is nothing to remove.
fn without_empty_subtype_buckets(properties: &Value) -> Cow<'_, Value> {
    let is_empty_bucket = |key: &str, value: &Value| {
        (key == LEGACY_SYNC_PERSON || key == LEGACY_SYNC_COLLECTION)
            && (is_retired(value) || value.as_object().is_some_and(|o| o.is_empty()))
    };
    // The core bucket a move added beside a `false` mark is not content, when empty.
    let added_core_bucket = |key: &str, value: &Value| {
        STATE_FIELDS.iter().any(|f| {
            f.core_bucket == key
                && value.as_object().is_some_and(Map::is_empty)
                && properties.get(f.legacy_bucket) == Some(&Value::Bool(false))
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
    use serde_json::json;

    #[test]
    fn the_kinds_are_the_core_types_and_nothing_else() {
        assert!(is_person("person"));
        assert!(is_collection("collection"));
        for other in ["", "sync-person", "sync-collection", "Person", "persons"] {
            assert!(!is_person(other), "{other:?}");
        }
        for other in ["", "sync-collection", "sync-person", "Collection", "task"] {
            assert!(!is_collection(other), "{other:?}");
        }
    }

    #[test]
    fn a_prefixed_state_key_is_carried_to_its_bare_name() {
        let old = json!({
            "collection": { "description": "d", "plugin:owner_person_id": "p-1" },
            "person": { "plugin:auth_status": "bound" }
        });
        assert!(holds_prefixed_state(&old));
        let bare = json!({
            "collection": { "description": "d", "owner_person_id": "p-1" },
            "person": { "auth_status": "bound" }
        });
        assert_eq!(*without_prefixed_state(&old), bare);
        assert_eq!(*properties_from_legacy_buckets(&old), bare);
        assert!(!holds_prefixed_state(&bare));
        // The bare key wins over a stale prefixed one.
        let both =
            json!({ "collection": { "owner_person_id": "new", "plugin:owner_person_id": "old" } });
        assert_eq!(
            without_prefixed_state(&both)["collection"]["owner_person_id"],
            "new"
        );
    }

    #[test]
    fn an_older_builds_bucket_becomes_state_keys_in_a_local_database_only() {
        let old = json!({
            "collection": { "description": "d" },
            "sync-collection": { "owner_person_id": "p-1", "newer_key": 7 },
            "sync-person": { "auth_status": "bound" },
        });
        assert_eq!(
            *properties_from_legacy_buckets(&old),
            json!({
                "collection": { "description": "d", OWNER_PERSON_ID: "p-1" },
                "person": { AUTH_STATUS: "bound" },
            })
        );
        for bucket in [
            json!({ "owner_person_id": "  " }),
            json!({ "owner_person_id": null }),
            json!({ "other": 1 }),
            json!({}),
        ] {
            assert_eq!(
                *properties_from_legacy_buckets(&json!({ "sync-collection": bucket })),
                json!({})
            );
        }
        let plain = json!({ "collection": { "description": "d" } });
        assert!(matches!(
            properties_from_legacy_buckets(&plain),
            Cow::Borrowed(_)
        ));
    }

    /// A row in an older shape is named, whatever else it holds; a row in the bare shape is
    /// not. This is what the push refuses and the pull sets aside.
    #[test]
    fn a_row_in_a_retired_shape_is_named_and_a_bare_row_is_not() {
        let bare = json!({ "collection": { "description": "d", "owner_person_id": "p" } });
        assert_eq!(retired_shape("collection", &bare), None);
        assert_eq!(
            retired_shape("person", &json!({ "person": { "auth_status": "bound" } })),
            None
        );
        assert_eq!(retired_shape("text", &json!({})), None);
        assert_eq!(retired_shape("text", &json!(null)), None);
        assert!(retired_shape("sync-collection", &json!({})).is_some());
        assert!(retired_shape("sync-person", &json!({})).is_some());
        assert!(retired_shape(
            "collection",
            &json!({ "sync-collection": { "owner_person_id": "p" } })
        )
        .is_some());
        assert!(retired_shape(
            "person",
            &json!({ "sync-person": { "auth_status": "bound" } })
        )
        .is_some());
        assert!(retired_shape(
            "collection",
            &json!({ "collection": { "plugin:owner_person_id": "p" } })
        )
        .is_some());
        assert!(retired_shape(
            "person",
            &json!({ "person": { "plugin:auth_status": "bound" } })
        )
        .is_some());
        // A retired-bucket mark a converted local database keeps is inert, not a shape, and
        // is never sent.
        for mark in [json!(null), json!(false)] {
            let marked = json!({ "collection": { "description": "d" }, "sync-collection": mark });
            assert_eq!(retired_shape("collection", &marked), None);
            assert_eq!(
                *without_retired_marks(&marked),
                json!({ "collection": { "description": "d" } })
            );
        }
        assert!(matches!(without_retired_marks(&bare), Cow::Borrowed(_)));
    }

    #[test]
    fn only_the_collection_bucket_names_an_owner() {
        assert!(names_an_owner(
            &json!({ "collection": { "owner_person_id": "p" } })
        ));
        assert!(names_an_owner(
            &json!({ "collection": { "owner_person_id": "" } })
        ));
        assert!(!names_an_owner(
            &json!({ "collection": { "owner_person_id": null } })
        ));
        assert!(!names_an_owner(&json!({ "collection": {} })));
        assert!(!names_an_owner(
            &json!({ "person": { "owner_person_id": "p" } })
        ));
        assert!(!names_an_owner(
            &json!({ "sync-collection": { "owner_person_id": "p" } })
        ));
    }

    #[test]
    fn the_writers_hold_the_vocabulary_and_the_readers_ignore_unusable_values() {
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

    /// A move off the subtype bucket retires it, and the digest of the node is unchanged by
    /// the empty core bucket the write has to add.
    #[test]
    fn retiring_a_bucket_marks_it_and_adds_the_core_bucket_when_missing() {
        let mut a = json!({});
        retire_legacy_buckets(&json!({ "sync-collection": {} }), &mut a);
        assert_eq!(a, json!({ "collection": {}, "sync-collection": false }));
        let mut b = json!({ "collection": {} });
        retire_legacy_buckets(&json!({ "collection": {}, "sync-collection": {} }), &mut b);
        assert_eq!(b, json!({ "collection": {}, "sync-collection": null }));
    }
}
