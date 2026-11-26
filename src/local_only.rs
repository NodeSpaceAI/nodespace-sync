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
use std::sync::{OnceLock, RwLock};

use serde_json::{json, Value};

/// The property core stamps on a seeded node (versions, fingerprints, modified flags).
/// Per device on every node type, known to the core schemas or not (ADR-106).
pub const SEED_KEY: &str = "_seed";

/// One resolved localOnly field: the declaring type and the field name. Core
/// stores a subtype's properties in one bucket per declaring type
/// (`properties["<declaring type>"][field]`), so a field declared on a base
/// type lives in the base type's bucket even on a subtype node.
type Declared = (String, String);

/// A type's resolved `extends` chain (nearest first, itself included) and its
/// effective localOnly fields (own and every ancestor's).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Entry {
    chain: Vec<String>,
    fields: Vec<Declared>,
}

/// `node_type` -> its [`Entry`]. Only types with a non-empty effective set appear.
type LocalOnlyMap = HashMap<String, Entry>;

/// A chain resolved at run time for a type the core schemas do not know (a
/// user-defined or extension subtype): built from core's
/// `NodeService::resolve_field_owners` (fields, owners, chain).
pub type ResolvedChain = Entry;

/// The chains of the user-defined and extension types the daemon has resolved, shared by
/// every synchronous row builder ([`crate::migration::push::node_row`] and so every
/// fingerprint), which has no schema access of its own. A type is *known* once its chain was
/// resolved (even one with no localOnly field); only a known type may be pushed
/// ([`require_chain_known`]), so a push never builds a row from a type whose chain is
/// unresolved. Every write is stamped with a rising clock so that a full pass that started
/// before a write never overwrites it.
#[derive(Default)]
struct Registry {
    clock: u64,
    /// `node_type` -> (its chain, the stamp of the write that set it).
    known: HashMap<String, (Entry, u64)>,
}

fn registry() -> &'static RwLock<Registry> {
    static REG: OnceLock<RwLock<Registry>> = OnceLock::new();
    REG.get_or_init(|| RwLock::new(Registry::default()))
}

fn reg_write() -> std::sync::RwLockWriteGuard<'static, Registry> {
    registry()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Set once a full pass over the schemas failed and not yet cleared by one that succeeded.
static REFRESH_PENDING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Record that the last full pass did (`false`) or did not (`true`) fail.
pub fn set_refresh_pending(pending: bool) {
    REFRESH_PENDING.store(pending, std::sync::atomic::Ordering::SeqCst);
}

/// Did the last full pass over the schemas fail, so the daemon should try again?
pub fn refresh_pending() -> bool {
    REFRESH_PENDING.load(std::sync::atomic::Ordering::SeqCst)
}

/// A node of a type whose localOnly chain is not resolved is never sent: which of its fields
/// stay on the device is not known. The push is retried once the chain is resolved.
#[derive(Debug, thiserror::Error)]
#[error("the localOnly chain of node type {node_type} is not resolved; not sending the row")]
pub struct ChainUnresolved {
    pub node_type: String,
}

/// Is `node_type` one whose chain is known: a core type, or one the daemon resolved?
pub fn chain_known(node_type: &str) -> bool {
    is_core_type(node_type)
        || registry()
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .known
            .contains_key(node_type)
}

/// `Ok` for a known type, [`ChainUnresolved`] otherwise.
pub fn require_chain_known(node_type: &str) -> Result<(), ChainUnresolved> {
    if chain_known(node_type) {
        Ok(())
    } else {
        Err(ChainUnresolved {
            node_type: node_type.to_string(),
        })
    }
}

/// Record the resolved chain of `node_type` (known, with or without localOnly fields),
/// replacing what was held. `None` forgets the type (it becomes unresolved). A core type is
/// never held.
pub fn remember_chain(node_type: &str, chain: Option<ResolvedChain>) {
    if is_core_type(node_type) {
        return;
    }
    let mut reg = reg_write();
    reg.clock += 1;
    let stamp = reg.clock;
    match chain {
        Some(c) => {
            reg.known.insert(node_type.to_string(), (c, stamp));
        }
        None => {
            reg.known.remove(node_type);
        }
    }
}

/// The clock value a full pass takes before it reads the schemas; give it back to
/// [`merge_remembered_chains`].
pub fn refresh_started() -> u64 {
    registry()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clock
}

/// Fold the chains a full pass resolved into the set. A type the pass did not resolve keeps
/// the chain it had; a type written after the pass started (`started`) keeps that newer write.
pub fn merge_remembered_chains(started: u64, chains: HashMap<String, ResolvedChain>) {
    let mut reg = reg_write();
    for (node_type, chain) in chains {
        if is_core_type(&node_type) {
            continue;
        }
        if reg
            .known
            .get(&node_type)
            .is_some_and(|(_, at)| *at > started)
        {
            continue;
        }
        reg.clock += 1;
        let stamp = reg.clock;
        reg.known.insert(node_type, (chain, stamp));
    }
}

fn remembered_chain(node_type: &str) -> Option<Entry> {
    registry()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .known
        .get(node_type)
        .map(|(e, _)| e.clone())
}

/// Every (declaring type, field) of every remembered chain.
fn remembered_declared() -> Vec<Declared> {
    registry()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .known
        .values()
        .flat_map(|(e, _)| e.fields.iter().cloned())
        .collect()
}

/// Build a [`ResolvedChain`] from `resolve_field_owners`' result.
pub fn resolved_chain(
    fields: &[nodespace_core::models::SchemaField],
    owners: &HashMap<String, String>,
    chain: Vec<String>,
) -> ResolvedChain {
    let fields = fields
        .iter()
        .filter(|f| f.local_only)
        .filter_map(|f| owners.get(&f.name).map(|o| (o.clone(), f.name.clone())))
        .collect();
    Entry { chain, fields }
}

/// Build the effective localOnly map from `(type id, extends, localOnly field
/// names)` rows. A cyclic or dangling `extends` stops the walk.
fn build_map(schemas: &[(String, Option<String>, Vec<String>)]) -> LocalOnlyMap {
    let by_id: HashMap<&str, &(String, Option<String>, Vec<String>)> =
        schemas.iter().map(|s| (s.0.as_str(), s)).collect();
    let mut m = LocalOnlyMap::new();
    for (id, _, _) in schemas {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut cur = Some(id.as_str());
        let mut e = Entry::default();
        while let Some(t) = cur {
            if !seen.insert(t) {
                break;
            }
            let Some(row) = by_id.get(t) else { break };
            e.chain.push(row.0.clone());
            for f in &row.2 {
                e.fields.push((row.0.clone(), f.clone()));
            }
            cur = row.1.as_deref();
        }
        if !e.fields.is_empty() {
            m.insert(id.clone(), e);
        }
    }
    m
}

fn core_rows() -> Vec<(String, Option<String>, Vec<String>)> {
    nodespace_core::models::core_schemas::get_core_schemas()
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
        .collect()
}

/// Computed once from the core schemas, resolving `extends`.
fn local_only_fields() -> &'static LocalOnlyMap {
    static MAP: OnceLock<LocalOnlyMap> = OnceLock::new();
    MAP.get_or_init(|| build_map(&core_rows()))
}

/// True if `node_type` is a core schema id, i.e. fully covered by the built-in
/// map. Any other type (user-defined, extension) needs a run-time chain
/// ([`resolved_chain`]) to have its inherited fields honoured.
pub fn is_core_type(node_type: &str) -> bool {
    static IDS: OnceLock<HashSet<String>> = OnceLock::new();
    IDS.get_or_init(|| core_rows().into_iter().map(|r| r.0).collect())
        .contains(node_type)
}

fn bucket_mut<'a>(
    obj: &'a mut serde_json::Map<String, Value>,
    k: &str,
) -> Option<&'a mut serde_json::Map<String, Value>> {
    obj.get_mut(k).and_then(|v| v.as_object_mut())
}

/// Remove `name` wherever a type with chain `chain` can carry it: the flat key,
/// `props[s]` for every chain type `s` (own, intermediate, declaring), and the
/// nested form `props[node_type][s]` core lifts into an ancestor bucket.
fn remove_typed(properties: &mut Value, node_type: &str, chain: &[String], name: &str) {
    let Some(obj) = properties.as_object_mut() else {
        return;
    };
    obj.remove(name);
    for s in chain {
        if let Some(inner) = bucket_mut(obj, s) {
            inner.remove(name);
        }
        if s != node_type {
            if let Some(own) = bucket_mut(obj, node_type) {
                if let Some(nested) = bucket_mut(own, s) {
                    nested.remove(name);
                }
            }
        }
    }
}

/// Remove `props[declaring][name]` independent of the node's type (a dormant bucket survives
/// a retype), and the nested form `props[k][declaring][name]` core lifts into an ancestor
/// bucket under every top-level key `k` other than the node's own type: a node retyped away
/// from a subtype keeps that subtype's bucket (whether or not that type's chain is still
/// known), and its nested ancestor form must not leave the device. The node's own bucket is
/// handled precisely by [`remove_typed`]; a field of the node's own type that is named like
/// another type sits inside that bucket and is not touched.
fn remove_by_declaring(properties: &mut Value, node_type: &str, declaring: &str, name: &str) {
    let Some(obj) = properties.as_object_mut() else {
        return;
    };
    if let Some(inner) = bucket_mut(obj, declaring) {
        inner.remove(name);
    }
    for (k, v) in obj.iter_mut() {
        if k == node_type {
            continue;
        }
        if let Some(nested) = v.as_object_mut().and_then(|o| bucket_mut(o, declaring)) {
            nested.remove(name);
        }
    }
}

/// Put back the local nested value `props[k][declaring][name]` (for every top-level `k`
/// other than the node's own type) that [`remove_by_declaring`] took out of `incoming`.
fn restore_nested(
    incoming: &mut Value,
    existing: Option<&Value>,
    node_type: &str,
    declaring: &str,
    name: &str,
) {
    let Some(local) = existing.and_then(Value::as_object) else {
        return;
    };
    let Some(obj) = incoming.as_object_mut() else {
        return;
    };
    for (k, v) in local {
        if k == node_type {
            continue;
        }
        let Some(value) = v.get(declaring).and_then(|b| b.get(name)) else {
            continue;
        };
        let bucket = obj.entry(k.clone()).or_insert_with(|| json!({}));
        let Some(bucket) = bucket.as_object_mut() else {
            continue;
        };
        let nested = bucket
            .entry(declaring.to_string())
            .or_insert_with(|| json!({}));
        if let Some(nested) = nested.as_object_mut() {
            nested.insert(name.to_string(), value.clone());
        }
    }
}

/// Read `name` from flat or the exact-type bucket (the forms a node's own type
/// writes). A stored ancestor-bucket value is restored by the type-independent
/// pass in [`reconcile_with`].
fn get_prop(properties: &Value, node_type: &str, name: &str) -> Option<Value> {
    let obj = properties.as_object()?;
    if let Some(v) = obj.get(name) {
        return Some(v.clone());
    }
    obj.get(node_type)?.as_object()?.get(name).cloned()
}

/// Set `name` to `value`, mirroring where the type's other values live (its own
/// bucket if it exists, else flat).
fn set_prop(properties: &mut Value, node_type: &str, name: &str, value: Value) {
    if let Some(obj) = properties.as_object_mut() {
        if let Some(inner) = bucket_mut(obj, node_type) {
            inner.insert(name.to_string(), value);
        } else {
            obj.insert(name.to_string(), value);
        }
    }
}

/// The entry for `node_type`: the built-in one merged with a run-time chain.
fn effective(map: &LocalOnlyMap, node_type: &str, extra: Option<&ResolvedChain>) -> Entry {
    let mut e = map.get(node_type).cloned().unwrap_or_default();
    if let Some(x) = extra {
        for c in &x.chain {
            if !e.chain.contains(c) {
                e.chain.push(c.clone());
            }
        }
        for f in &x.fields {
            if !e.fields.contains(f) {
                e.fields.push(f.clone());
            }
        }
    }
    e
}

/// Every (declaring type, field) known anywhere, for the type-independent scrub.
fn all_declared(map: &LocalOnlyMap, e: &Entry, also: &[Declared]) -> Vec<Declared> {
    let mut set: Vec<Declared> = Vec::new();
    for d in map
        .values()
        .flat_map(|v| v.fields.iter())
        .chain(e.fields.iter())
        .chain(also.iter())
    {
        if !set.contains(d) {
            set.push(d.clone());
        }
    }
    set
}

fn strip_with(
    map: &LocalOnlyMap,
    node_type: &str,
    properties: &mut Value,
    extra: Option<&ResolvedChain>,
) {
    strip_inner(map, node_type, properties, extra, &[]);
}

/// [`strip_with`] that also scrubs `also` (every remembered chain's fields) from whatever
/// bucket they sit in, so a node retyped from one user type to another leaves the old type's
/// localOnly bucket behind.
fn strip_inner(
    map: &LocalOnlyMap,
    node_type: &str,
    properties: &mut Value,
    extra: Option<&ResolvedChain>,
    also: &[Declared],
) {
    // A seeded item's provenance is per device whatever the node's type: each device's
    // own reconcile keeps it, so it never leaves the device.
    if let Some(obj) = properties.as_object_mut() {
        obj.remove(SEED_KEY);
    }
    let e = effective(map, node_type, extra);
    for (_, name) in &e.fields {
        remove_typed(properties, node_type, &e.chain, name);
    }
    // Independent of the node's type: a retyped node keeps its old type's bucket.
    for (declaring, name) in all_declared(map, &e, also) {
        remove_by_declaring(properties, node_type, &declaring, &name);
    }
}

/// Reconcile an incoming node's properties; scrubs `also` (every remembered chain's fields)
/// as the push scrub does.
fn reconcile_inner(
    map: &LocalOnlyMap,
    node_type: &str,
    incoming: &mut Value,
    existing: Option<&Value>,
    extra: Option<&ResolvedChain>,
    also: &[Declared],
) {
    // Seed provenance is this device's own: drop what arrived, keep the local value.
    if let Some(obj) = incoming.as_object_mut() {
        obj.remove(SEED_KEY);
        if let Some(local) = existing.and_then(|x| x.get(SEED_KEY)) {
            obj.insert(SEED_KEY.to_string(), local.clone());
        }
    }
    let e = effective(map, node_type, extra);
    for (_, name) in &e.fields {
        remove_typed(incoming, node_type, &e.chain, name);
        if let Some(local) = existing.and_then(|x| get_prop(x, node_type, name)) {
            set_prop(incoming, node_type, name, local);
        }
    }
    // Independent of the node's type (and of `existing`'s type): a foreign value
    // in any known declaring bucket is dropped, the stored local one kept.
    for (declaring, name) in all_declared(map, &e, also) {
        remove_by_declaring(incoming, node_type, &declaring, &name);
        restore_nested(incoming, existing, node_type, &declaring, &name);
        let local = existing
            .and_then(|x| x.get(&declaring))
            .and_then(|b| b.get(&name))
            .cloned();
        if let Some(v) = local {
            if let Some(obj) = incoming.as_object_mut() {
                if let Some(inner) = bucket_mut(obj, &declaring) {
                    inner.insert(name.clone(), v);
                } else {
                    obj.insert(declaring.clone(), json!({ name.clone(): v }));
                }
            }
        }
    }
}

/// PUSH: strip every localOnly property (own and inherited through `extends`)
/// from a node's outbound properties so it is never included in a sync push.
///
/// A user-defined or extension type's chain comes from the chains the daemon remembered
/// ([`remember_chain`]): this function has no schema access of its own.
pub fn strip_for_push(node_type: &str, properties: &mut Value) {
    let remembered = remembered_chain(node_type);
    strip_inner(
        local_only_fields(),
        node_type,
        properties,
        remembered.as_ref(),
        &remembered_declared(),
    );
}

/// [`strip_for_push`] with a chain resolved at run time for a non-core type.
pub fn strip_for_push_with_chain(
    node_type: &str,
    properties: &mut Value,
    resolved: Option<&ResolvedChain>,
) {
    strip_with(local_only_fields(), node_type, properties, resolved);
}

/// PULL: reconcile an incoming node's properties before applying them locally.
/// Drops any localOnly property that arrived from the cloud (never apply a foreign
/// machine-bound value), then re-instates the LOCAL node's own localOnly values
/// (if it already exists) so a pulled edit to a synced field cannot clobber them.
/// `existing` is the current local node's properties, if the node exists locally.
pub fn reconcile_for_pull(node_type: &str, incoming: &mut Value, existing: Option<&Value>) {
    let remembered = remembered_chain(node_type);
    reconcile_inner(
        local_only_fields(),
        node_type,
        incoming,
        existing,
        remembered.as_ref(),
        &remembered_declared(),
    );
}

/// [`reconcile_for_pull`] with a chain resolved at run time for a non-core type.
pub fn reconcile_for_pull_with_chain(
    node_type: &str,
    incoming: &mut Value,
    existing: Option<&Value>,
    resolved: Option<&ResolvedChain>,
) {
    reconcile_inner(
        local_only_fields(),
        node_type,
        incoming,
        existing,
        resolved,
        &remembered_declared(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn reconcile_with(
        map: &LocalOnlyMap,
        node_type: &str,
        incoming: &mut Value,
        existing: Option<&Value>,
        extra: Option<&ResolvedChain>,
    ) {
        reconcile_inner(map, node_type, incoming, existing, extra, &[]);
    }

    /// The chain the daemon resolves for a user-defined type `ty` (extending the core `task`)
    /// that declares a localOnly `secret_path` itself.
    fn user_chain(ty: &str) -> ResolvedChain {
        Entry {
            chain: vec![ty.to_string(), "task".to_string()],
            fields: vec![(ty.to_string(), "secret_path".to_string())],
        }
    }

    #[test]
    fn push_strips_a_user_types_own_localonly_field_once_its_chain_is_remembered() {
        let ty = "user-type-push-strip";
        let props = json!({ ty: { "secret_path": "/home/me/key", "label": "kept" } });
        // Nothing remembered yet: the type is unknown to the built-in map.
        let mut before = props.clone();
        strip_for_push(ty, &mut before);
        assert_eq!(before, props);

        remember_chain(ty, Some(user_chain(ty)));
        let mut after = props.clone();
        strip_for_push(ty, &mut after);
        assert_eq!(after, json!({ ty: { "label": "kept" } }));
        // The flat form is dropped too.
        let mut flat = json!({ "secret_path": "/x", "label": "kept" });
        strip_for_push(ty, &mut flat);
        assert_eq!(flat, json!({ "label": "kept" }));
        remember_chain(ty, None);
    }

    /// Two types share the bare field name `x`: A declares it localOnly, B synced. A synced
    /// field of B that happens to be named like A's id and holds an `x` is B's data, not A's
    /// bucket, and survives the push scrub (and a pull's reconcile).
    #[test]
    fn a_synced_field_named_like_another_type_keeps_its_data() {
        let (a, b) = ("user-type-nest-a", "user-type-nest-b");
        remember_chain(
            a,
            Some(Entry {
                chain: vec![a.to_string()],
                fields: vec![(a.to_string(), "x".to_string())],
            }),
        );
        remember_chain(
            b,
            Some(Entry {
                chain: vec![b.to_string()],
                fields: vec![],
            }),
        );
        let props = json!({ b: { a: { "x": "kept" }, "x": "synced" }, a: { "x": "dropped" } });
        let mut pushed = props.clone();
        strip_for_push(b, &mut pushed);
        assert_eq!(
            pushed,
            json!({ b: { a: { "x": "kept" }, "x": "synced" }, a: {} })
        );
        let mut pulled = props.clone();
        reconcile_for_pull_with_chain(b, &mut pulled, None, remembered_chain(b).as_ref());
        assert_eq!(pulled[b][a]["x"], json!("kept"));
        remember_chain(a, None);
        remember_chain(b, None);
    }

    /// A node retyped away from `tool-cli` keeps `props["tool-cli"]["tool"]` (the base type's
    /// approval state, nested under the old subtype's bucket). Whatever the new type is, it is
    /// scrubbed on push and on pull. A field of the node's own type that is named like another
    /// type is not this form (see the test of a synced field named like another type).
    #[test]
    fn a_retyped_nodes_old_nested_ancestor_state_is_scrubbed_on_push_and_pull() {
        let user = "user-type-retype-nested";
        remember_chain(
            user,
            Some(Entry {
                chain: vec![user.to_string()],
                fields: vec![],
            }),
        );
        for new_type in ["tool", "tool-rest", user] {
            let props = || json!({ "tool-cli": { "tool": { "enabled": true, "name": "n" }, "command": "ls" } });
            let mut pushed = props();
            strip_for_push(new_type, &mut pushed);
            assert_eq!(
                pushed,
                json!({ "tool-cli": { "tool": { "name": "n" }, "command": "ls" } }),
                "push as {new_type}"
            );
            let mut pulled = props();
            reconcile_for_pull_with_chain(
                new_type,
                &mut pulled,
                None,
                remembered_chain(new_type).as_ref(),
            );
            assert_eq!(
                pulled,
                json!({ "tool-cli": { "tool": { "name": "n" }, "command": "ls" } }),
                "pull as {new_type}"
            );
        }
        remember_chain(user, None);
    }

    /// The old type is a user type whose chain is no longer (or not yet) known: the nested
    /// ancestor state it left in its bucket is still scrubbed on push and on pull.
    #[test]
    fn a_retyped_nodes_nested_state_under_an_unremembered_user_type_is_scrubbed() {
        let old = "user-type-unremembered-old";
        assert!(!chain_known(old));
        let props = || json!({ old: { "tool": { "enabled": true, "name": "n" } } });
        for new_type in ["tool", "tool-rest"] {
            let mut pushed = props();
            strip_for_push(new_type, &mut pushed);
            assert_eq!(
                pushed,
                json!({ old: { "tool": { "name": "n" } } }),
                "push {new_type}"
            );
            let mut pulled = props();
            reconcile_for_pull(new_type, &mut pulled, None);
            assert_eq!(
                pulled,
                json!({ old: { "tool": { "name": "n" } } }),
                "pull {new_type}"
            );
        }
    }

    /// A pulled edit to a retyped node does not take the device's own nested approval state
    /// away, and the peer's value does not replace it.
    #[test]
    fn a_pull_keeps_the_local_nested_state_of_a_retyped_node() {
        let existing = json!({ "tool-cli": { "tool": { "enabled": true, "name": "mine" } } });
        let mut incoming =
            json!({ "tool-cli": { "tool": { "enabled": false, "name": "theirs" } } });
        reconcile_for_pull("tool", &mut incoming, Some(&existing));
        assert_eq!(
            incoming,
            json!({ "tool-cli": { "tool": { "enabled": true, "name": "theirs" } } })
        );
        // No local value: the peer's is dropped and none is invented.
        let mut incoming = json!({ "tool-cli": { "tool": { "enabled": false } } });
        reconcile_for_pull("tool", &mut incoming, Some(&json!({})));
        assert_eq!(incoming, json!({ "tool-cli": { "tool": {} } }));
    }

    /// A field only the old user type declares is scrubbed from its dormant bucket on pull
    /// after a user-to-user retype, and the device's own value is kept.
    #[test]
    fn a_pull_scrubs_a_field_only_the_old_user_type_declares() {
        let (u1, u2) = ("user-type-pull-old", "user-type-pull-new");
        remember_chain(u1, Some(user_chain(u1)));
        remember_chain(
            u2,
            Some(Entry {
                chain: vec![u2.to_string()],
                fields: vec![],
            }),
        );
        let mut incoming = json!({ u1: { "secret_path": "theirs", "label": "l" } });
        reconcile_for_pull(u2, &mut incoming, None);
        assert_eq!(incoming, json!({ u1: { "label": "l" } }));
        let mut incoming = json!({ u1: { "secret_path": "theirs" } });
        reconcile_for_pull(
            u2,
            &mut incoming,
            Some(&json!({ u1: { "secret_path": "mine" } })),
        );
        assert_eq!(incoming, json!({ u1: { "secret_path": "mine" } }));
        remember_chain(u1, None);
        remember_chain(u2, None);
    }

    #[test]
    fn a_remembered_chain_is_dropped_when_the_type_no_longer_declares_the_field() {
        let ty = "user-type-push-forget";
        remember_chain(ty, Some(user_chain(ty)));
        remember_chain(
            ty,
            Some(Entry {
                chain: vec![ty.to_string()],
                fields: vec![],
            }),
        );
        let mut props = json!({ ty: { "secret_path": "/p" } });
        strip_for_push(ty, &mut props);
        assert_eq!(props, json!({ ty: { "secret_path": "/p" } }));
    }

    #[test]
    fn a_full_pass_keeps_the_chains_it_did_not_resolve() {
        let (a, b) = ("user-type-merge-a", "user-type-merge-b");
        remember_chain(a, Some(user_chain(a)));
        let started = refresh_started();
        merge_remembered_chains(started, HashMap::from([(b.to_string(), user_chain(b))]));
        let mut pa = json!({ a: { "secret_path": "/p" } });
        strip_for_push(a, &mut pa);
        assert_eq!(pa, json!({ a: {} }), "a keeps the chain it had");
        let mut pb = json!({ b: { "secret_path": "/p" } });
        strip_for_push(b, &mut pb);
        assert_eq!(pb, json!({ b: {} }));
        remember_chain(a, None);
        remember_chain(b, None);
    }

    #[test]
    fn a_full_pass_never_overwrites_a_chain_stored_after_it_started() {
        let ty = "user-type-merge-race";
        let started = refresh_started();
        // A newer resolution (declaring the field) lands while the pass is still reading.
        remember_chain(ty, Some(user_chain(ty)));
        // The pass resolved the type before that and saw no field.
        merge_remembered_chains(
            started,
            HashMap::from([(
                ty.to_string(),
                Entry {
                    chain: vec![ty.to_string()],
                    fields: vec![],
                },
            )]),
        );
        let mut props = json!({ ty: { "secret_path": "/p" } });
        strip_for_push(ty, &mut props);
        assert_eq!(props, json!({ ty: {} }), "the newer chain stands");
        remember_chain(ty, None);
    }

    #[test]
    fn a_type_whose_chain_is_unresolved_is_refused_and_a_resolved_one_is_not() {
        let ty = "user-type-require";
        assert!(chain_known("text"));
        assert!(require_chain_known(ty).is_err());
        remember_chain(
            ty,
            Some(Entry {
                chain: vec![ty.to_string()],
                fields: vec![],
            }),
        );
        assert!(
            require_chain_known(ty).is_ok(),
            "known with no field is known"
        );
        remember_chain(ty, None);
        assert!(require_chain_known(ty).is_err());
    }

    #[test]
    fn a_node_retyped_to_another_user_type_leaves_the_old_types_local_only_bucket_behind() {
        let (old, new) = ("user-type-retype-old", "user-type-retype-new");
        remember_chain(old, Some(user_chain(old)));
        remember_chain(
            new,
            Some(Entry {
                chain: vec![new.to_string()],
                fields: vec![],
            }),
        );
        let mut props = json!({ old: { "secret_path": "/p", "label": "l" }, new: { "x": 1 } });
        strip_for_push(new, &mut props);
        assert_eq!(props, json!({ old: { "label": "l" }, new: { "x": 1 } }));
        remember_chain(old, None);
        remember_chain(new, None);
    }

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
        strip_with(&m, "tool-cli", &mut props, None);
        assert_eq!(props["tool"], json!({ "name": "t" }));
        assert_eq!(props["tool-cli"], json!({ "command": "ls" }));
    }

    #[test]
    fn push_strips_flat_and_two_level_chain() {
        let m = tool_chain();
        let mut props = json!({ "enabled": true, "tool": { "approved_binding": "a" }, "keep": 1 });
        strip_with(&m, "tool-cli-x", &mut props, None);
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
        reconcile_with(&m, "tool-cli", &mut incoming, Some(&existing), None);
        assert_eq!(incoming["tool"]["enabled"], json!(false));
        assert_eq!(incoming["tool"]["approved_binding"], json!("mine"));
        assert_eq!(incoming["tool"]["name"], json!("n"));
        // No local node: the foreign values are dropped outright.
        let mut incoming = json!({ "tool": { "enabled": true, "name": "n" } });
        reconcile_with(&m, "tool-cli-x", &mut incoming, None, None);
        assert_eq!(incoming, json!({ "tool": { "name": "n" } }));
    }

    #[test]
    fn pull_restores_into_declaring_bucket_when_incoming_lacks_it() {
        let m = tool_chain();
        let existing = json!({ "tool": { "enabled": false } });
        let mut incoming = json!({ "tool-cli": { "command": "ls" } });
        reconcile_with(&m, "tool-cli", &mut incoming, Some(&existing), None);
        assert_eq!(incoming["tool"]["enabled"], json!(false));
    }

    #[test]
    fn build_map_survives_cycles_and_unknown_parents() {
        let m = build_map(&[
            ("a".into(), Some("b".into()), vec!["x".into()]),
            ("b".into(), Some("a".into()), vec![]),
            ("c".into(), Some("missing".into()), vec!["y".into()]),
        ]);
        assert_eq!(m["b"].fields, vec![("a".to_string(), "x".to_string())]);
        assert_eq!(m["c"].fields.len(), 1);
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

    fn mid_chain() -> LocalOnlyMap {
        build_map(&[
            ("base".into(), None, vec!["enabled".into()]),
            ("mid".into(), Some("base".into()), vec![]),
            ("leaf".into(), Some("mid".into()), vec![]),
            ("text".into(), None, vec![]),
        ])
    }

    #[test]
    fn nested_ancestor_form_is_dropped_on_pull_with_and_without_local() {
        let m = tool_chain();
        let existing = json!({ "tool": { "enabled": false } });
        let mut incoming =
            json!({ "tool-cli": { "tool": { "enabled": true, "approved_binding": "fp" } } });
        reconcile_with(&m, "tool-cli", &mut incoming, Some(&existing), None);
        assert_eq!(incoming["tool-cli"]["tool"], json!({}));
        assert_eq!(incoming["tool"]["enabled"], json!(false));
        // New tool from a peer: nothing may remain anywhere.
        let mut incoming =
            json!({ "tool-cli": { "tool": { "enabled": true, "approved_binding": "fp" } } });
        reconcile_with(&m, "tool-cli", &mut incoming, None, None);
        assert_eq!(incoming, json!({ "tool-cli": { "tool": {} } }));
    }

    #[test]
    fn intermediate_bucket_is_dropped_on_three_level_chain() {
        let m = mid_chain();
        let mut incoming =
            json!({ "mid": { "enabled": true }, "leaf": { "base": { "enabled": true } } });
        reconcile_with(&m, "leaf", &mut incoming, None, None);
        assert_eq!(incoming, json!({ "mid": {}, "leaf": { "base": {} } }));
        let mut props =
            json!({ "mid": { "enabled": true }, "leaf": { "base": { "enabled": true } } });
        strip_with(&m, "leaf", &mut props, None);
        assert_eq!(props, json!({ "mid": {}, "leaf": { "base": {} } }));
    }

    #[test]
    fn nested_intermediate_form_is_dropped_and_the_own_bucket_is_left_to_its_chain() {
        let m = mid_chain();
        let mut props = json!({ "leaf": { "mid": { "enabled": true, "k": 1 } } });
        strip_with(&m, "leaf", &mut props, None);
        assert_eq!(props, json!({ "leaf": { "mid": { "k": 1 } } }));
        // Under the node's own bucket the nested form is not looked for here (the chain's own
        // pass does that): it could be the type's own synced field named like another type.
        let mut incoming = json!({ "text": { "base": { "enabled": true } } });
        reconcile_with(&m, "text", &mut incoming, None, None);
        assert_eq!(incoming, json!({ "text": { "base": { "enabled": true } } }));
    }

    #[test]
    fn flat_local_value_is_kept_for_an_inherited_field() {
        let m = tool_chain();
        let existing = json!({ "enabled": false });
        let mut incoming = json!({ "tool": { "enabled": true } });
        reconcile_with(&m, "tool-cli", &mut incoming, Some(&existing), None);
        assert_eq!(incoming["enabled"], json!(false));
        assert!(incoming["tool"].get("enabled").is_none());
    }

    #[test]
    fn nested_form_is_stripped_on_push() {
        let m = tool_chain();
        let mut props = json!({ "tool-cli": { "tool": { "enabled": true, "x": 1 } } });
        strip_with(&m, "tool-cli", &mut props, None);
        assert_eq!(props, json!({ "tool-cli": { "tool": { "x": 1 } } }));
    }

    #[test]
    fn retyped_node_push_strips_dormant_declaring_bucket() {
        let m = tool_chain();
        let mut props =
            json!({ "tool": { "enabled": true, "approved_binding": "a", "name": "n" } });
        strip_with(&m, "text", &mut props, None);
        assert_eq!(props, json!({ "tool": { "name": "n" } }));
    }

    #[test]
    fn foreign_tool_bucket_on_a_text_row_is_dropped_and_local_kept_on_pull() {
        let m = tool_chain();
        let existing = json!({ "tool": { "enabled": false, "approved_binding": "mine" } });
        let mut incoming =
            json!({ "tool": { "enabled": true, "approved_binding": "x", "name": "n" } });
        reconcile_with(&m, "text", &mut incoming, Some(&existing), None);
        assert_eq!(
            incoming["tool"],
            json!({ "enabled": false, "approved_binding": "mine", "name": "n" })
        );
        let mut incoming = json!({ "tool": { "enabled": true } });
        reconcile_with(&m, "text", &mut incoming, None, None);
        assert_eq!(incoming, json!({ "tool": {} }));
    }

    #[test]
    fn run_time_chain_covers_a_user_defined_subtype() {
        // `my-tool` is not a core type; its chain came from the database.
        let m = tool_chain();
        let rc = Entry {
            chain: vec!["my-tool".into(), "tool-cli".into(), "tool".into()],
            fields: vec![("tool".into(), "enabled".into())],
        };
        let mut props = json!({ "my-tool": { "tool": { "enabled": true } }, "tool": { "enabled": true }, "enabled": true });
        strip_with(&m, "my-tool", &mut props, Some(&rc));
        assert_eq!(props, json!({ "my-tool": { "tool": {} }, "tool": {} }));
        let existing = json!({ "tool": { "enabled": false } });
        let mut incoming = json!({ "my-tool": { "enabled": true, "tool": { "enabled": true } } });
        reconcile_with(&m, "my-tool", &mut incoming, Some(&existing), Some(&rc));
        assert_eq!(incoming["my-tool"], json!({ "tool": {} }));
        assert_eq!(incoming["tool"]["enabled"], json!(false));
        // A field declared on the user type itself, with no built-in entry at all.
        let rc2 = Entry {
            chain: vec!["mine".into()],
            fields: vec![("mine".into(), "secret".into())],
        };
        let mut incoming = json!({ "mine": { "secret": "x", "k": 1 } });
        reconcile_with(&m, "mine", &mut incoming, None, Some(&rc2));
        assert_eq!(incoming, json!({ "mine": { "k": 1 } }));
    }

    #[test]
    fn is_core_type_distinguishes_user_types() {
        assert!(is_core_type("text"));
        assert!(!is_core_type("my-custom-tool"));
    }

    #[test]
    fn push_never_carries_seed_provenance_whatever_the_type() {
        for node_type in [
            "skill",
            "play",
            "query",
            "agent-guidance",
            "text",
            "ai-chat-pty",
            "acme-widget-993", // a user-defined type no core schema knows
        ] {
            let mut props = json!({
                "_seed": {"key": "k", "config_version": "v", "config_modified": true},
                "name": "kept",
            });
            strip_for_push(node_type, &mut props);
            assert!(
                props.get("_seed").is_none(),
                "{node_type}: _seed stays local"
            );
            assert_eq!(props["name"], json!("kept"), "{node_type}: other fields go");
        }
    }

    #[test]
    fn pull_ignores_a_foreign_seed_and_keeps_the_local_one() {
        let existing = json!({"_seed": {"config_version": "mine"}, "name": "old"});
        let mut incoming = json!({"_seed": {"config_version": "theirs"}, "name": "new"});
        reconcile_for_pull("skill", &mut incoming, Some(&existing));
        assert_eq!(incoming["_seed"], json!({"config_version": "mine"}));
        assert_eq!(
            incoming["name"],
            json!("new"),
            "the synced field is applied"
        );

        // No local copy: a pulled `_seed` is dropped, so the node is not mistaken for a
        // seeded one of this device.
        let mut fresh = json!({"_seed": {"config_version": "theirs"}, "name": "new"});
        reconcile_for_pull("skill", &mut fresh, None);
        assert!(fresh.get("_seed").is_none());
        // A local node without seed state does not gain one from the cloud either.
        let plain = json!({"name": "old"});
        let mut other = json!({"_seed": {"x": 1}});
        reconcile_for_pull("text", &mut other, Some(&plain));
        assert!(other.get("_seed").is_none());
        // The same for a user-defined type with no core chain.
        assert!(!is_core_type("acme-widget-993"));
        let existing = json!({"_seed": {"config_version": "mine"}});
        let mut custom = json!({"_seed": {"config_version": "theirs"}, "name": "new"});
        reconcile_for_pull("acme-widget-993", &mut custom, Some(&existing));
        assert_eq!(custom["_seed"], json!({"config_version": "mine"}));
        let mut custom = json!({"_seed": {"config_version": "theirs"}});
        reconcile_for_pull("acme-widget-993", &mut custom, None);
        assert!(custom.get("_seed").is_none());
    }

    /// Against the REAL core schemas (not a hand-built chain): a remote tool's
    /// device-approval fields stay on this device. `enabled` and `approved_binding`
    /// are declared localOnly on core's `tool` base, so every core subtype that
    /// extends it must inherit them through the chain.
    #[test]
    fn real_core_tool_subtypes_keep_enabled_and_approved_binding_local() {
        let subtypes: Vec<String> = nodespace_core::models::core_schemas::get_core_schemas()
            .into_iter()
            .filter(|s| s.extends.as_deref() == Some("tool"))
            .map(|s| s.envelope.id)
            .collect();
        assert!(!subtypes.is_empty(), "core has tool subtypes");
        // The three remote tool types are the ones a peer's approval must never reach.
        for remote in ["tool-mcp", "tool-rest", "tool-cli"] {
            assert!(
                subtypes.iter().any(|s| s == remote),
                "{remote} is a core subtype of tool: {subtypes:?}"
            );
        }
        for ty in subtypes {
            assert!(is_core_type(&ty), "{ty} is a core type");
            let mut props = json!({
                "tool": { "enabled": true, "approved_binding": "abc", "name": "t" },
            });
            strip_for_push(&ty, &mut props);
            assert_eq!(props["tool"], json!({ "name": "t" }), "{ty}: push strips");

            let existing = json!({ "tool": { "enabled": false, "approved_binding": "mine" } });
            let mut incoming = json!({
                "tool": { "enabled": true, "approved_binding": "theirs", "name": "n" },
            });
            reconcile_for_pull(&ty, &mut incoming, Some(&existing));
            assert_eq!(
                incoming["tool"]["enabled"],
                json!(false),
                "{ty}: pull keeps local"
            );
            assert_eq!(incoming["tool"]["approved_binding"], json!("mine"), "{ty}");
            assert_eq!(
                incoming["tool"]["name"],
                json!("n"),
                "{ty}: synced field pulled"
            );

            let mut fresh = json!({ "tool": { "enabled": true, "approved_binding": "x" } });
            reconcile_for_pull(&ty, &mut fresh, None);
            assert!(
                fresh["tool"].get("enabled").is_none(),
                "{ty}: foreign dropped"
            );
            assert!(fresh["tool"].get("approved_binding").is_none(), "{ty}");
        }
    }

    /// Against the real core schemas: a nested object that merely carries a localOnly
    /// field's name under the node's own bucket is not that field, so push and pull leave
    /// it alone. Only the declaring bucket, the nested form of a chain type and the flat
    /// key hold the field.
    #[test]
    fn real_core_unrelated_nested_objects_survive_push_and_pull() {
        let declared = all_declared(local_only_fields(), &Entry::default(), &[]);
        for name in ["enabled", "transcript"] {
            assert!(
                declared.iter().any(|(_, n)| n == name),
                "{name} is localOnly somewhere in core, so the cases below are not vacuous"
            );
        }
        for (ty, props) in [
            (
                "tool-cli",
                json!({ "tool-cli": { "other": { "enabled": 1 } } }),
            ),
            ("task", json!({ "task": { "transcript": "x" } })),
        ] {
            let mut pushed = props.clone();
            strip_for_push(ty, &mut pushed);
            assert_eq!(pushed, props, "{ty}: push keeps it");

            let mut pulled = props.clone();
            reconcile_for_pull(ty, &mut pulled, None);
            assert_eq!(pulled, props, "{ty}: pull of a new node keeps it");

            let existing = json!({ ty: { "other": { "enabled": 0 }, "transcript": "mine" } });
            let mut pulled = props.clone();
            reconcile_for_pull(ty, &mut pulled, Some(&existing));
            assert_eq!(
                pulled[ty], props[ty],
                "{ty}: pull over a local node keeps it"
            );
        }
    }
}
