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
//!   the live push, the connect-heal sweep, and the Core→Sync migration alike.
//! - **pull** ([`reconcile_for_pull`]): drop any localOnly property that arrives
//!   from the cloud (a peer that pushed it anyway cannot inject a machine-bound
//!   value), and carry the LOCAL node's own localOnly values forward so a pull of
//!   an edit to a *synced* field cannot clobber them.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use serde_json::Value;

/// `node_type` -> set of its `localOnly` property names, from the core schemas.
/// Computed once. Only node types with at least one localOnly field appear.
///
/// Only *core* schemas are consulted — a user-defined schema that marks a field
/// localOnly is not yet honored (none exist today; ADR-061 covers built-in types).
fn local_only_fields() -> &'static HashMap<String, HashSet<String>> {
    static MAP: OnceLock<HashMap<String, HashSet<String>>> = OnceLock::new();
    MAP.get_or_init(|| {
        let mut m: HashMap<String, HashSet<String>> = HashMap::new();
        for schema in nodespace_core::models::core_schemas::get_core_schemas() {
            let names: HashSet<String> = schema
                .fields
                .iter()
                .filter(|f| f.local_only)
                .map(|f| f.name.clone())
                .collect();
            if !names.is_empty() {
                m.insert(schema.id.clone(), names);
            }
        }
        m
    })
}

/// Remove `name` from a node's properties, whether the properties are flat
/// (`{ "<field>": … }`, how PTY capture writes them) or type-namespaced
/// (`{ "<type>": { "<field>": … } }`). No-op if the key is absent.
fn remove_prop(properties: &mut Value, node_type: &str, name: &str) {
    if let Some(obj) = properties.as_object_mut() {
        obj.remove(name);
        if let Some(inner) = obj.get_mut(node_type).and_then(|v| v.as_object_mut()) {
            inner.remove(name);
        }
    }
}

/// Read `name`'s value from a node's properties (flat or type-namespaced).
fn get_prop(properties: &Value, node_type: &str, name: &str) -> Option<Value> {
    let obj = properties.as_object()?;
    if let Some(v) = obj.get(name) {
        return Some(v.clone());
    }
    obj.get(node_type)?.as_object()?.get(name).cloned()
}

/// Set `name` to `value` in a node's properties, mirroring where the type's other
/// values live (type-namespaced if that object exists, else flat).
fn set_prop(properties: &mut Value, node_type: &str, name: &str, value: Value) {
    if let Some(obj) = properties.as_object_mut() {
        if let Some(inner) = obj.get_mut(node_type).and_then(|v| v.as_object_mut()) {
            inner.insert(name.to_string(), value);
        } else {
            obj.insert(name.to_string(), value);
        }
    }
}

/// PUSH: strip every localOnly property from a node's outbound properties so it
/// is never included in a sync push.
pub fn strip_for_push(node_type: &str, properties: &mut Value) {
    let Some(names) = local_only_fields().get(node_type) else {
        return;
    };
    for name in names {
        remove_prop(properties, node_type, name);
    }
}

/// PULL: reconcile an incoming node's properties before applying them locally.
/// Drops any localOnly property that arrived from the cloud (never apply a foreign
/// machine-bound value), then re-instates the LOCAL node's own localOnly values
/// (if it already exists) so a pulled edit to a synced field cannot clobber them.
/// `existing` is the current local node's properties, if the node exists locally.
pub fn reconcile_for_pull(node_type: &str, incoming: &mut Value, existing: Option<&Value>) {
    let Some(names) = local_only_fields().get(node_type) else {
        return;
    };
    for name in names {
        remove_prop(incoming, node_type, name);
        if let Some(local) = existing.and_then(|e| get_prop(e, node_type, name)) {
            set_prop(incoming, node_type, name, local);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // ai-chat is the current localOnly-bearing type: capture:session_id +
    // capture:transcript are localOnly; capture:summary is not.

    #[test]
    fn push_strips_localonly_keeps_synced() {
        let mut props = json!({
            "capture:session_id": "sess-abc",
            "capture:transcript": "raw scrollback",
            "capture:summary": "a summary",
            "provider": "native",
        });
        strip_for_push("ai-chat", &mut props);
        assert!(
            props.get("capture:session_id").is_none(),
            "session_id must be stripped"
        );
        assert!(
            props.get("capture:transcript").is_none(),
            "transcript must be stripped"
        );
        assert_eq!(
            props["capture:summary"],
            json!("a summary"),
            "summary must survive"
        );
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
            "capture:transcript": "someone else's transcript",
            "capture:summary": "shared summary",
        });
        reconcile_for_pull("ai-chat", &mut incoming, None);
        assert!(
            incoming.get("capture:transcript").is_none(),
            "foreign localOnly dropped"
        );
        assert_eq!(incoming["capture:summary"], json!("shared summary"));
    }

    #[test]
    fn pull_preserves_local_localonly() {
        // Local node owns a transcript; an incoming edit to a synced field must
        // not clobber it (the incoming carries no transcript, as push strips it).
        let existing = json!({
            "capture:transcript": "MY local transcript",
            "capture:summary": "old summary",
        });
        let mut incoming = json!({ "capture:summary": "new summary" });
        reconcile_for_pull("ai-chat", &mut incoming, Some(&existing));
        assert_eq!(
            incoming["capture:transcript"],
            json!("MY local transcript"),
            "local localOnly preserved"
        );
        assert_eq!(
            incoming["capture:summary"],
            json!("new summary"),
            "synced field takes the pulled value"
        );
    }

    #[test]
    fn pull_local_wins_over_foreign_localonly() {
        let existing = json!({ "capture:transcript": "MINE" });
        let mut incoming = json!({ "capture:transcript": "THEIRS" });
        reconcile_for_pull("ai-chat", &mut incoming, Some(&existing));
        assert_eq!(
            incoming["capture:transcript"],
            json!("MINE"),
            "local value wins over a foreign one"
        );
    }
}
