//! Built-in item policy: core's seeded schemas, skills, plays, queries and native
//! tools never leave the device (ADR-037, core schemas and scaffolding are excluded
//! from sync by policy). Every install seeds them identically, so they are not
//! workspace content, and the cloud holds no built-ins for an edge to point at.
//!
//! # What is built in
//!
//! A built-in **root** is a node core stamped with a `_seed` object, or a schema it
//! ships with `isCore: true`; nothing a person writes carries either
//! ([`is_built_in_root`]). Content filed **beneath** a root (a seeded item's guidance
//! text) is built in with it: it is replaced whole whenever core's template changes.
//! An edge with a built-in node at either end stays local too, so a person's own item
//! that points at a built-in one (a custom schema that extends a core one, a
//! declaration relationship) never reaches a cloud that cannot hold the target.
//!
//! # Where it is enforced
//!
//! One per-node predicate, [`is_built_in_root`], and two ways of applying it:
//! - the batch passes (first-sync count, push sweep) take the whole local snapshot
//!   and expand the roots to their descendants once;
//! - the live push judges one event at a time through [`BuiltInGate::withholds`],
//!   walking the `has_child` ancestry of the node it was handed.
//!
//! The writer asks the same gate again as its last check, so a path that reaches it
//! directly (the sweep's writes, the one-time migration push) cannot send a built-in
//! item either; the batch passes also leave such nodes and edges out before they get
//! that far.
//!
//! A live push that cannot read the local store withholds (fail closed): the push
//! sweep delivers an upsert later if it turns out to be the person's own. A delete
//! withheld that way is queued in the pending-delete outbox (the node is gone locally,
//! so nothing else would rediscover it) and re-asked on the next drain, which sends it
//! once the store can answer and drops it if the node turns out to be built in.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use nodespace_core::{Node, NodeService};
use serde_json::Value;

use crate::chat_policy::bare;

/// The filter for a scan of the whole local graph that decides what syncs.
///
/// Core's default listing leaves archived nodes out (ADR-087: an archived node takes
/// part in nothing). That is a display rule, not a sync rule: archiving crosses
/// devices (`lifecycle_status` is a synced column), so an archived node, an archived
/// document root above all, must be seen by every push scan. A scan that missed it
/// would push the root's children (read by parent, which ignores the rule) and leave
/// them in the cloud with no parent.
pub fn every_local_node() -> nodespace_core::NodeFilter {
    nodespace_core::NodeFilter {
        include_archived: true,
        ..nodespace_core::NodeFilter::default()
    }
}

/// How far up the `has_child` ancestry the gate looks for a built-in root. A deeper
/// chain is treated as unclassifiable, which withholds: a cycle must not loop.
const MAX_ANCESTRY_DEPTH: usize = 128;

/// Is `node` the root of a built-in item every install creates identically? Core
/// stamps each seeded schema, skill, play, query and native tool with a `_seed`
/// object, and ships its schemas with `isCore: true`; nothing a person writes carries
/// either. The schemas of the Sync extension itself count too (by their fixed id).
pub fn is_built_in_root(node: &Node) -> bool {
    node.properties.get("_seed").is_some_and(Value::is_object)
        || (node.node_type == "schema"
            && node.properties.get("isCore").and_then(Value::as_bool) == Some(true))
        // The schemas the Sync extension registers itself are created identically on
        // every install, so they are built in for the same reason.
        || (node.node_type == "schema" && crate::device_local::is_extension_schema_id(&node.id))
        // The cloud's erasure placeholder (`deleted_<token>`, type `deleted_person`) is
        // read-only for every client and hidden from them, so a device never receives
        // one. If one ever exists locally it is never pushed (a refused write would
        // only look like a sync failure) and never offered as a person or contact.
        || node.node_type == DELETED_PERSON_TYPE
}

/// The node type of the placeholder the cloud leaves as the creator of the people an
/// erased person added.
pub const DELETED_PERSON_TYPE: &str = "deleted_person";

/// What the gate concluded about a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Not built in and nothing above it is.
    Clear,
    /// A built-in root, or filed beneath one.
    BuiltIn,
    /// The local store could not answer. Treated as built in.
    Unknown,
}

/// Where the gate reads the local graph from.
#[derive(Clone)]
enum Local {
    Store(Arc<NodeService>),
    /// A store that fails every read, for the fail-closed tests.
    #[cfg(test)]
    Unreadable,
    /// A real store that reads only while the flag is set.
    #[cfg(test)]
    Switchable(Arc<NodeService>, Arc<std::sync::atomic::AtomicBool>),
}

impl Local {
    async fn node(&self, id: &str) -> Result<Option<Node>, ()> {
        match self {
            Local::Store(ns) => ns.get_node(id).await.map_err(|_| ()),
            #[cfg(test)]
            Local::Unreadable => Err(()),
            #[cfg(test)]
            Local::Switchable(ns, readable) => {
                if readable.load(std::sync::atomic::Ordering::SeqCst) {
                    ns.get_node(id).await.map_err(|_| ())
                } else {
                    Err(())
                }
            }
        }
    }

    async fn parent(&self, id: &str) -> Result<Option<Node>, ()> {
        match self {
            Local::Store(ns) => ns.get_parent(id).await.map_err(|_| ()),
            #[cfg(test)]
            Local::Unreadable => Err(()),
            #[cfg(test)]
            Local::Switchable(ns, readable) => {
                if readable.load(std::sync::atomic::Ordering::SeqCst) {
                    ns.get_parent(id).await.map_err(|_| ())
                } else {
                    Err(())
                }
            }
        }
    }
}

/// The built-in policy for the live push of one database.
#[derive(Clone, Default)]
pub struct BuiltInGate {
    /// The local store to classify against. `None` (tests, examples) judges nothing
    /// built in; every production gate has one.
    local: Option<Local>,
    /// Ids seen to be built in. A built-in node that has since been deleted can no
    /// longer be looked up, and its delete must still not be sent.
    known: Arc<Mutex<HashSet<String>>>,
}

impl std::fmt::Debug for BuiltInGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltInGate")
            .field("classifies", &self.local.is_some())
            .finish()
    }
}

impl BuiltInGate {
    /// The production gate over the database's local store.
    pub fn new(ns: Arc<NodeService>) -> Self {
        Self {
            local: Some(Local::Store(ns)),
            known: Arc::default(),
        }
    }

    /// A gate whose local store cannot be read: nothing it cannot classify crosses.
    #[cfg(test)]
    pub(crate) fn with_unreadable_store() -> Self {
        Self {
            local: Some(Local::Unreadable),
            known: Arc::default(),
        }
    }

    /// A gate over a real store that can be made unreadable and readable again.
    #[cfg(test)]
    pub(crate) fn with_switchable_store(
        ns: Arc<NodeService>,
    ) -> (Self, Arc<std::sync::atomic::AtomicBool>) {
        let readable = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let gate = Self {
            local: Some(Local::Switchable(ns, readable.clone())),
            known: Arc::default(),
        };
        (gate, readable)
    }

    fn remember(&self, id: &str) {
        if let Ok(mut known) = self.known.lock() {
            known.insert(id.to_string());
        }
    }

    fn forget(&self, id: &str) {
        if let Ok(mut known) = self.known.lock() {
            known.remove(id);
        }
    }

    fn knows(&self, id: &str) -> bool {
        self.known.lock().map(|k| k.contains(id)).unwrap_or(true)
    }

    /// Does node `id` exist in the local store right now? `None` when this gate has no
    /// store to ask or the store could not answer. A caller that acts on `Some(true)`
    /// or `Some(false)` therefore never acts on a guess.
    pub async fn exists_locally(&self, id: &str) -> Option<bool> {
        let local = self.local.as_ref()?;
        local.node(bare(id)).await.ok().map(|n| n.is_some())
    }

    /// Must the live push keep node `id` off the wire? True for a built-in root, for
    /// anything filed beneath one, and for anything the local store cannot classify.
    pub async fn withholds_node(&self, id: &str) -> bool {
        self.classify(bare(id)).await != Verdict::Clear
    }

    /// Must the live push keep the edge between `from` and `to` off the wire? True
    /// when either end is held back by [`Self::withholds_node`].
    pub async fn withholds_edge(&self, from: &str, to: &str) -> bool {
        self.withholds_node(from).await || self.withholds_node(to).await
    }

    /// The gate's verdict on node `id`, for the callers that tell a built-in item (final)
    /// from a store that could not answer (retried later).
    pub async fn judge_node(&self, id: &str) -> Verdict {
        self.classify(bare(id)).await
    }

    /// The verdict on the edge between `from` and `to`: built in when either end is,
    /// else unclassified when either end could not be read, else clear.
    pub async fn judge_edge(&self, from: &str, to: &str) -> Verdict {
        let (a, b) = (self.judge_node(from).await, self.judge_node(to).await);
        if a == Verdict::BuiltIn || b == Verdict::BuiltIn {
            Verdict::BuiltIn
        } else if a == Verdict::Unknown || b == Verdict::Unknown {
            Verdict::Unknown
        } else {
            Verdict::Clear
        }
    }

    /// The verdict on `child`, a child of a parent already judged clear: it is built
    /// in only if it is a built-in root itself, so a pass over many siblings does not
    /// walk every child's ancestry again.
    pub fn judge_child_of_clear_parent(&self, child: &Node) -> Verdict {
        if self.local.is_some() && is_built_in_root(child) {
            self.remember(&child.id);
            Verdict::BuiltIn
        } else {
            Verdict::Clear
        }
    }

    async fn classify(&self, id: &str) -> Verdict {
        let Some(local) = &self.local else {
            return Verdict::Clear;
        };
        // A remembered id is authoritative only once the node is gone (the delete of a
        // built-in node already removed locally). While it still exists it is
        // reclassified, so a node moved out from under a built-in root is released.
        if self.knows(id) {
            match local.node(id).await {
                Ok(None) => return Verdict::BuiltIn,
                Err(()) => return Verdict::Unknown,
                Ok(Some(_)) => self.forget(id),
            }
        }
        match local.node(id).await {
            Ok(Some(node)) if is_built_in_root(&node) => {
                self.remember(id);
                return Verdict::BuiltIn;
            }
            Ok(Some(_)) => {}
            // Not in the local store: nothing local to be built in.
            Ok(None) => return Verdict::Clear,
            Err(()) => return Verdict::Unknown,
        }
        let mut current = id.to_string();
        for _ in 0..MAX_ANCESTRY_DEPTH {
            match local.parent(&current).await {
                Ok(None) => return Verdict::Clear,
                Ok(Some(parent)) => {
                    if is_built_in_root(&parent) {
                        self.remember(id);
                        self.remember(&parent.id);
                        return Verdict::BuiltIn;
                    }
                    current = parent.id;
                }
                Err(()) => return Verdict::Unknown,
            }
        }
        Verdict::Unknown
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Builds the shapes core seeds, in a real local store.

    use nodespace_core::{CreateNodeParams, InsertPositionOwned, NodeService};

    /// Create a node of `node_type` under `parent` with `properties`; returns its id.
    pub async fn put(
        ns: &NodeService,
        node_type: &str,
        content: &str,
        parent: Option<&str>,
        properties: serde_json::Value,
    ) -> String {
        ns.create_node_with_parent(CreateNodeParams {
            id: None,
            node_type: node_type.to_string(),
            content: content.to_string(),
            parent_id: parent.map(str::to_string),
            position: InsertPositionOwned::End,
            properties,
            lifecycle_status: None,
        })
        .await
        .expect("create node")
    }

    /// A seeded root the way core stamps one.
    pub fn seed() -> serde_json::Value {
        serde_json::json!({"_seed": {"key": "k", "config_version": "v"}})
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{put, seed};
    use super::*;
    use crate::chat_policy::test_support::local_store;
    use serde_json::json;

    #[test]
    fn a_built_in_root_carries_the_seed_marker_or_is_a_core_schema() {
        let seeded = Node::new("skill".into(), "s".into(), json!({"_seed": {"key": "k"}}));
        assert!(is_built_in_root(&seeded));
        let core_schema = Node::new("schema".into(), "t".into(), json!({"isCore": true}));
        assert!(is_built_in_root(&core_schema));
        assert!(!is_built_in_root(&Node::new(
            "text".into(),
            "t".into(),
            json!({})
        )));
        // A person's own schema is not built in, and neither is a look-alike marker.
        let own_schema = Node::new("schema".into(), "t".into(), json!({"isCore": false}));
        assert!(!is_built_in_root(&own_schema));
        let not_an_object = Node::new("text".into(), "t".into(), json!({"_seed": "x"}));
        assert!(!is_built_in_root(&not_an_object));
        let placeholder = Node::new("deleted_person".into(), "deleted_ab12".into(), json!({}));
        assert!(is_built_in_root(&placeholder));
        // Only the exact type: a person, or a text that merely says so, is pushed.
        assert!(!is_built_in_root(&Node::new(
            "person".into(),
            "deleted_ab12".into(),
            json!({})
        )));
        assert!(!is_built_in_root(&Node::new(
            "text".into(),
            "deleted_person".into(),
            json!({})
        )));
        let core_flag_on_a_text = Node::new("text".into(), "t".into(), json!({"isCore": true}));
        assert!(!is_built_in_root(&core_flag_on_a_text));
    }

    #[tokio::test]
    async fn a_seeded_root_its_text_and_edges_to_them_are_withheld() {
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded item", None, seed()).await;
        let child = put(&ns, "text", "guidance", Some(&root), json!({})).await;
        let grandchild = put(&ns, "text", "deeper", Some(&child), json!({})).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let gate = BuiltInGate::new(ns);

        for id in [&root, &child, &grandchild] {
            assert!(gate.withholds_node(id).await, "{id} is built in");
        }
        // The `node:` form events carry classifies the same.
        assert!(gate.withholds_node(&format!("node:{root}")).await);
        assert!(!gate.withholds_node(&own).await);
        // An edge with a built-in end at either end stays local; one between the
        // person's own nodes does not.
        assert!(gate.withholds_edge(&own, &root).await);
        assert!(gate.withholds_edge(&root, &own).await);
        assert!(!gate.withholds_edge(&own, &own).await);
    }

    #[tokio::test]
    async fn a_core_schema_is_withheld_and_a_custom_schema_is_not() {
        let (_dir, ns) = local_store().await;
        let all = ns
            .query_nodes(nodespace_core::NodeFilter::default())
            .await
            .unwrap();
        let core = all
            .iter()
            .find(|n| is_built_in_root(n) && n.node_type == "schema")
            .expect("core ships schemas with isCore");
        let gate = BuiltInGate::new(ns);
        assert!(gate.withholds_node(&core.id).await);
    }

    /// A built-in node that is deleted locally can no longer be read; its delete event
    /// is still withheld because the gate saw it while it existed.
    #[tokio::test]
    async fn a_deleted_built_in_node_stays_withheld() {
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded item", None, seed()).await;
        let gate = BuiltInGate::new(ns.clone());
        assert!(gate.withholds_node(&root).await);
        let node = ns.get_node(&root).await.unwrap().unwrap();
        ns.delete_node(&root, node.version).await.unwrap();
        assert!(gate.withholds_node(&root).await);
        // An id never seen and not in the store is nothing local to be built in.
        assert!(
            !gate
                .withholds_node("ffffffff-0000-0000-0000-000000000000")
                .await
        );
    }

    /// A node moved out from under a built-in root is the person's own again: its
    /// events (a delete included) go out.
    #[tokio::test]
    async fn a_node_moved_out_of_a_built_in_subtree_is_released() {
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded item", None, seed()).await;
        let child = put(&ns, "text", "filed under it", Some(&root), json!({})).await;
        let gate = BuiltInGate::new(ns.clone());
        assert!(gate.withholds_node(&child).await);
        let node = ns.get_node(&child).await.unwrap().unwrap();
        ns.move_node(
            &child,
            node.version,
            None,
            nodespace_core::services::InsertPosition::End,
        )
        .await
        .expect("move to the top level");
        assert!(!gate.withholds_node(&child).await);
    }

    #[test]
    fn the_extensions_own_schema_is_built_in_but_a_look_alike_is_not() {
        let mut own = Node::new("schema".into(), "sync-database-settings".into(), json!({}));
        own.id = "sync-database-settings".into();
        assert!(is_built_in_root(&own));
        // Same id on a node that is not a schema, and another schema, are the person's.
        let mut text = Node::new("text".into(), "x".into(), json!({}));
        text.id = "sync-database-settings".into();
        assert!(!is_built_in_root(&text));
        let mut other = Node::new("schema".into(), "mine".into(), json!({}));
        other.id = "my-own-schema".into();
        assert!(!is_built_in_root(&other));
    }

    #[tokio::test]
    async fn a_store_that_cannot_be_read_withholds() {
        let gate = BuiltInGate::with_unreadable_store();
        assert!(gate.withholds_node("anything").await);
        assert!(gate.withholds_edge("a", "b").await);
    }

    #[tokio::test]
    async fn a_gate_without_a_store_withholds_nothing() {
        let gate = BuiltInGate::default();
        assert!(!gate.withholds_node("anything").await);
    }
}
