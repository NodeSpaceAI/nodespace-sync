//! Property-level `localOnly` sync classification (ADR-061 §6/§7).
//!
//! A schema field marked `localOnly` denotes machine-bound state (a resume
//! handle, an absolute path, a device id) or content not safe to transport. Such
//! a property is persisted and read locally but must never leave the device and
//! must never be overwritten by another device's value. The classification lives
//! in the core schema (`SchemaField.local_only`); this module is where the sync
//! engine consults it.
//!
//! Two enforcement points, both routed through this one module so no push path
//! can diverge:
//! - **push** ([`strip_for_push`]): drop localOnly properties before a node's row
//!   is serialized for the cloud, so they never leave the device. Called from the
//!   single shared row builder ([`crate::migration::push::node_row`]), which backs
//!   the live push and the connect-heal sweep alike.
//! - **pull** ([`reconcile_for_pull`]): drop any localOnly property that arrives
//!   from the cloud (a peer that pushed it anyway cannot inject a machine-bound
//!   value), and carry the LOCAL node's own localOnly values forward so a pull of
//!   an edit to a *synced* field cannot clobber them.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use serde_json::Value;

/// One resolved localOnly field: the field name and the type whose schema
/// declares it. Core stores a subtype's properties in one bucket per declaring
/// type (`properties["<declaring type>"][field]`), so a field declared on a base
/// type lives in the base type's bucket even on a subtype node.
type Declared = (String, String);

/// `node_type` -> every localOnly field in its effective set, i.e. its own and
/// those of every ancestor along the `extends` chain.
type LocalOnlyMap = HashMap<String, Vec<Declared>>;

/// Build the effective localOnly map from `(type id, extends, localOnly field
/// names)` rows. A type inherits every ancestor's fields; a cyclic or dangling
/// `extends` stops the walk. Only types with a non-empty effective set appear.
fn build_map(schemas: &[(String, Option<String>, Vec<String>)]) -> LocalOnlyMap {
    let by_id: HashMap<&str, &(String, Option<String>, Vec<String>)> =
        schemas.iter().map(|s| (s.0.as_str(), s)).collect();
    let mut m = LocalOnlyMap::new();
    for (id, _, _) in schemas {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut cur = Some(id.as_str());
        let mut out: Vec<Declared> = Vec::new();
        while let Some(t) = cur {
            if !seen.insert(t) {
                break;
            }
            let Some(row) = by_id.get(t) else { break };
            for f in &row.2 {
                out.push((row.0.clone(), f.clone()));
            }
            cur = row.1.as_deref();
        }
        if !out.is_empty() {
            m.insert(id.clone(), out);
        }
    }
    m
}

/// Computed once from the core schemas, resolving `extends`.
///
/// Only *core* schemas are consulted — a user-defined schema that marks a field
/// localOnly (or extends a core type) is not yet honored; such a type falls back
/// to the exact-type behaviour (no entry, nothing stripped).
fn local_only_fields() -> &'static LocalOnlyMap {
    static MAP: OnceLock<LocalOnlyMap> = OnceLock::new();
    MAP.get_or_init(|| {
        let rows: Vec<_> = nodespace_core::models::core_schemas::get_core_schemas()
            .into_iter()
            .map(|schema| {
                let names = schema
                    .fields
                    .iter()
                    .filter(|f| f.local_only)
                    .map(|f| f.name.clone())
                    .collect();
                (schema.envelope.id.clone(), schema.extends.clone(), names)
            })
            .collect();
        build_map(&rows)
    })
}

/// Remove `name` from a node's properties: the flat key, the exact type's bucket
/// and (for an inherited field) the declaring ancestor's bucket. No-op if absent.
fn remove_prop(properties: &mut Value, node_type: &str, declaring: &str, name: &str) {
    if let Some(obj) = properties.as_object_mut() {
        obj.remove(name);
        for bucket in [node_type, declaring] {
            if let Some(inner) = obj.get_mut(bucket).and_then(|v| v.as_object_mut()) {
                inner.remove(name);
            }
        }
    }
}

/// Read `name`'s value from a node's properties (flat, exact-type bucket, or the
/// declaring ancestor's bucket). The bool is true when it came from a bucket.
fn get_prop(
    properties: &Value,
    node_type: &str,
    declaring: &str,
    name: &str,
) -> Option<(Value, bool)> {
    let obj = properties.as_object()?;
    if let Some(v) = obj.get(name) {
        return Some((v.clone(), false));
    }
    for bucket in [node_type, declaring] {
        if let Some(v) = obj
            .get(bucket)
            .and_then(|b| b.as_object())
            .and_then(|b| b.get(name))
        {
            return Some((v.clone(), true));
        }
    }
    None
}

/// Set `name` to `value` in a node's properties, mirroring where the type's other
/// values live (type-namespaced if that object exists, else flat). For an
/// inherited field the declaring type's bucket is used (created if the local
/// value came from a bucket), matching how core stores it.
fn set_prop(
    properties: &mut Value,
    node_type: &str,
    declaring: &str,
    name: &str,
    value: Value,
    from_bucket: bool,
) {
    let Some(obj) = properties.as_object_mut() else {
        return;
    };
    if declaring == node_type {
        if let Some(inner) = obj.get_mut(node_type).and_then(|v| v.as_object_mut()) {
            inner.insert(name.to_string(), value);
        } else {
            obj.insert(name.to_string(), value);
        }
    } else if let Some(inner) = obj.get_mut(declaring).and_then(|v| v.as_object_mut()) {
        inner.insert(name.to_string(), value);
    } else if from_bucket {
        let mut inner = serde_json::Map::new();
        inner.insert(name.to_string(), value);
        obj.insert(declaring.to_string(), Value::Object(inner));
    } else {
        obj.insert(name.to_string(), value);
    }
}

fn strip_with(map: &LocalOnlyMap, node_type: &str, properties: &mut Value) {
    let Some(fields) = map.get(node_type) else {
        return;
    };
    for (declaring, name) in fields {
        remove_prop(properties, node_type, declaring, name);
    }
}

fn reconcile_with(
    map: &LocalOnlyMap,
    node_type: &str,
    incoming: &mut Value,
    existing: Option<&Value>,
) {
    let Some(fields) = map.get(node_type) else {
        return;
    };
    for (declaring, name) in fields {
        remove_prop(incoming, node_type, declaring, name);
        if let Some((local, from_bucket)) =
            existing.and_then(|e| get_prop(e, node_type, declaring, name))
        {
            set_prop(incoming, node_type, declaring, name, local, from_bucket);
        }
    }
}

/// PUSH: strip every localOnly property (own and inherited through `extends`)
/// from a node's outbound properties so it is never included in a sync push.
pub fn strip_for_push(node_type: &str, properties: &mut Value) {
    strip_with(local_only_fields(), node_type, properties);
}

/// PULL: reconcile an incoming node's properties before applying them locally.
/// Drops any localOnly property that arrived from the cloud (never apply a foreign
/// machine-bound value), then re-instates the LOCAL node's own localOnly values
/// (if it already exists) so a pulled edit to a synced field cannot clobber them.
/// `existing` is the current local node's properties, if the node exists locally.
pub fn reconcile_for_pull(node_type: &str, incoming: &mut Value, existing: Option<&Value>) {
    reconcile_with(local_only_fields(), node_type, incoming, existing);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // ai-chat-pty is a localOnly-bearing type: session_id + transcript are
    // localOnly; the other keys used below are not.

    #[test]
    fn push_strips_localonly_keeps_synced() {
        let mut props = json!({
            "session_id": "sess-abc",
            "transcript": "raw scrollback",
            "summary": "a summary",
            "provider": "native",
        });
        strip_for_push("ai-chat-pty", &mut props);
        assert!(
            props.get("session_id").is_none(),
            "session_id must be stripped"
        );
        assert!(
            props.get("transcript").is_none(),
            "transcript must be stripped"
        );
        assert_eq!(props["summary"], json!("a summary"), "summary must survive");
        assert_eq!(
            props["provider"],
            json!("native"),
            "synced field must survive"
        );
    }

    #[test]
    fn push_ignores_types_without_localonly() {
        let mut props = json!({ "some": "value" });
        let before = props.clone();
        strip_for_push("text", &mut props);
        assert_eq!(props, before);
    }

    #[test]
    fn pull_drops_foreign_localonly() {
        // A peer pushed a localOnly value anyway; a fresh local node has none.
        let mut incoming = json!({
            "transcript": "someone else's transcript",
            "summary": "shared summary",
        });
        reconcile_for_pull("ai-chat-pty", &mut incoming, None);
        assert!(
            incoming.get("transcript").is_none(),
            "foreign localOnly dropped"
        );
        assert_eq!(incoming["summary"], json!("shared summary"));
    }

    #[test]
    fn pull_preserves_local_localonly() {
        // Local node owns a transcript; an incoming edit to a synced field must
        // not clobber it (the incoming carries no transcript, as push strips it).
        let existing = json!({
            "transcript": "MY local transcript",
            "summary": "old summary",
        });
        let mut incoming = json!({ "summary": "new summary" });
        reconcile_for_pull("ai-chat-pty", &mut incoming, Some(&existing));
        assert_eq!(
            incoming["transcript"],
            json!("MY local transcript"),
            "local localOnly preserved"
        );
        assert_eq!(
            incoming["summary"],
            json!("new summary"),
            "synced field takes the pulled value"
        );
    }

    #[test]
    fn pull_local_wins_over_foreign_localonly() {
        let existing = json!({ "transcript": "MINE" });
        let mut incoming = json!({ "transcript": "THEIRS" });
        reconcile_for_pull("ai-chat-pty", &mut incoming, Some(&existing));
        assert_eq!(
            incoming["transcript"],
            json!("MINE"),
            "local value wins over a foreign one"
        );
    }

    fn tool_chain() -> LocalOnlyMap {
        build_map(&[
            (
                "tool".into(),
                None,
                vec!["enabled".into(), "approved_binding".into()],
            ),
            ("tool-cli".into(), Some("tool".into()), vec!["cwd".into()]),
            ("tool-cli-x".into(), Some("tool-cli".into()), vec![]),
            ("other".into(), None, vec![]),
        ])
    }

    #[test]
    fn push_strips_base_declared_field_for_subtype() {
        let m = tool_chain();
        let mut props = json!({
            "tool": { "enabled": true, "approved_binding": "abc", "name": "t" },
            "tool-cli": { "cwd": "/x", "command": "ls" },
        });
        strip_with(&m, "tool-cli", &mut props);
        assert_eq!(props["tool"], json!({ "name": "t" }));
        assert_eq!(props["tool-cli"], json!({ "command": "ls" }));
    }

    #[test]
    fn push_strips_flat_and_two_level_chain() {
        let m = tool_chain();
        let mut props = json!({ "enabled": true, "tool": { "approved_binding": "a" }, "keep": 1 });
        strip_with(&m, "tool-cli-x", &mut props);
        assert_eq!(props, json!({ "tool": {}, "keep": 1 }));
    }

    #[test]
    fn pull_ignores_foreign_base_field_and_keeps_local_for_subtype() {
        let m = tool_chain();
        let existing = json!({ "tool": { "enabled": false, "approved_binding": "mine" } });
        let mut incoming = json!({
            "tool": { "enabled": true, "approved_binding": "abc", "name": "n" },
            "tool-cli": { "command": "ls" },
        });
        reconcile_with(&m, "tool-cli", &mut incoming, Some(&existing));
        assert_eq!(incoming["tool"]["enabled"], json!(false));
        assert_eq!(incoming["tool"]["approved_binding"], json!("mine"));
        assert_eq!(incoming["tool"]["name"], json!("n"));
        // No local node: the foreign values are dropped outright.
        let mut incoming = json!({ "tool": { "enabled": true, "name": "n" } });
        reconcile_with(&m, "tool-cli-x", &mut incoming, None);
        assert_eq!(incoming, json!({ "tool": { "name": "n" } }));
    }

    #[test]
    fn pull_restores_into_declaring_bucket_when_incoming_lacks_it() {
        let m = tool_chain();
        let existing = json!({ "tool": { "enabled": false } });
        let mut incoming = json!({ "tool-cli": { "command": "ls" } });
        reconcile_with(&m, "tool-cli", &mut incoming, Some(&existing));
        assert_eq!(incoming["tool"]["enabled"], json!(false));
    }

    #[test]
    fn build_map_survives_cycles_and_unknown_parents() {
        let m = build_map(&[
            ("a".into(), Some("b".into()), vec!["x".into()]),
            ("b".into(), Some("a".into()), vec![]),
            ("c".into(), Some("missing".into()), vec!["y".into()]),
        ]);
        assert_eq!(m["b"], vec![("a".to_string(), "x".to_string())]);
        assert_eq!(m["c"].len(), 1);
        assert!(!m.contains_key("unknown"));
    }

    #[test]
    fn real_core_software_project_checkout_path_is_local() {
        // `checkout_path` is declared on `software-project` (which extends
        // `project`); it must still be stripped/kept for that subtype.
        let mut props =
            json!({ "software-project": { "checkout_path": "/Users/me/x", "title": "p" } });
        strip_for_push("software-project", &mut props);
        assert!(props["software-project"].get("checkout_path").is_none());
        assert_eq!(props["software-project"]["title"], json!("p"));
        let existing = json!({ "software-project": { "checkout_path": "/mine" } });
        let mut incoming = json!({ "software-project": { "checkout_path": "/theirs" } });
        reconcile_for_pull("software-project", &mut incoming, Some(&existing));
        assert_eq!(
            incoming["software-project"]["checkout_path"],
            json!("/mine")
        );
        // The base type declares none: unaffected.
        let mut props = json!({ "project": { "checkout_path": "kept" } });
        strip_for_push("project", &mut props);
        assert_eq!(props["project"]["checkout_path"], json!("kept"));
    }
}
