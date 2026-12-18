//! Built-in item policy (ADR-106): core's seeded items sync as ROOTS; their bodies and
//! the device's own scaffolding stay on the device.
//!
//! A seeded **root** (a skill, play, saved query, guidance node or tool a core seed
//! table creates, stamped with a `_seed` object) is workspace content like any node: its
//! name, fields and lifecycle cross, and a person who joins receives it. What does not
//! cross, because every install creates it for itself:
//!
//! - **Seed provenance.** The `_seed` property (versions, fingerprints, the modified
//!   flags) is per device; it is stripped on the way out and ignored on the way in
//!   ([`crate::local_only`]), so each device's own reconcile decides what its copy needs.
//! - **The body beneath a seeded root.** Its children (a skill's procedure, a guidance
//!   text) get fresh random ids on every install and are replaced whole whenever core's
//!   template changes, so two devices never hold the same body nodes. A body, and any
//!   user edit to it, stays per device. An edge with such a node at either end stays
//!   local too.
//! - **Device-only roots**, with everything filed beneath them: core's own schemas
//!   (`isCore: true`; core refuses a database whose core schemas are not the ones its
//!   build ships), the schemas the Sync extension registers, native tools (each bound to
//!   a handler in this build) and the cloud's `deleted_person` placeholder.
//!
//! # Where it is enforced
//!
//! One per-node classification ([`is_device_only_root`], [`is_seed_root`]) and two ways
//! of applying it:
//! - the batch passes (first-sync count, push sweep) take the whole local snapshot
//!   and expand the roots to their descendants once;
//! - the live push judges one event at a time through [`BuiltInGate::withholds_node`],
//!   walking the `has_child` ancestry of the node it was handed.
//!
//! The writer asks the same gate again as its last check, so a path that reaches it
//! directly (the sweep's writes, the one-time migration push) cannot send a withheld
//! node either; the batch passes also leave such nodes and edges out before they get
//! that far.
//!
//! A live push that cannot read the local store withholds (fail closed): the push
//! sweep delivers an upsert later if it turns out to be the person's own. A delete
//! withheld that way is queued in the pending-delete outbox (the node is gone locally,
//! so nothing else would rediscover it) and re-asked on the next drain, which sends it
//! once the store can answer and drops it if the node turns out to be withheld.
//! A seeded root that is deleted locally stays withheld (core recreates it on the next
//! open): a delete of it is never sent.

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

/// How many `reply_to` links [`comment_threads_on`] follows down from a comment. Core
/// links a reply to the comment it answers, so a thread is one step deep; the bound only
/// keeps a cycle in a damaged database from looping.
const MAX_REPLY_DEPTH: usize = 64;

/// Every comment on one of `nodes` and every reply in those threads, each once, none of
/// them already in `nodes`.
///
/// Core's node listing leaves comments out (a comment is not knowledge), so a scan built
/// on [`every_local_node`] never sees one. They are read here through their links
/// instead: the `comment_on` edges that arrive at a listed node, then the `reply_to`
/// edges that arrive at each comment found.
pub async fn comment_threads_on(ns: &NodeService, nodes: &[Node]) -> anyhow::Result<Vec<Node>> {
    let mut seen: HashSet<String> = nodes.iter().map(|n| n.id.clone()).collect();
    let targets: Vec<String> = nodes.iter().map(|n| n.id.clone()).collect();
    let mut found: Vec<String> = Vec::new();
    let mut frontier = targets;
    for kind in std::iter::once(nodespace_core::models::COMMENT_ON).chain(std::iter::repeat_n(
        nodespace_core::models::REPLY_TO,
        MAX_REPLY_DEPTH,
    )) {
        if frontier.is_empty() {
            break;
        }
        let sources = ns
            .store()
            .get_edge_sources_by_target(&frontier, kind)
            .await
            .map_err(|e| anyhow::anyhow!("read the {kind} links: {e}"))?;
        // In the order the frontier lists its targets, so a scan is the same scan whatever
        // the map order was.
        frontier = frontier
            .iter()
            .filter_map(|target| sources.get(target))
            .flatten()
            .filter(|id| seen.insert((*id).clone()))
            .cloned()
            .collect();
        found.extend(frontier.iter().cloned());
    }
    let mut by_id = ns
        .store()
        .get_nodes_by_ids(&found)
        .await
        .map_err(|e| anyhow::anyhow!("read the comments: {e}"))?;
    Ok(found.iter().filter_map(|id| by_id.remove(id)).collect())
}

/// How far up the `has_child` ancestry the gate looks for a built-in root. A deeper
/// chain is treated as unclassifiable, which withholds: a cycle must not loop.
const MAX_ANCESTRY_DEPTH: usize = 128;

/// Is `node` the root of something that never leaves the device, with everything filed
/// beneath it? Core's own schemas (`isCore: true`), the schemas the Sync extension
/// registers (by their fixed id), native tools (each is bound to a handler of this
/// build) and the cloud's erasure placeholder (`deleted_<token>`, type `deleted_person`,
/// read-only for every client and hidden from them: a refused write would only look like
/// a sync failure).
pub fn is_device_only_root(node: &Node) -> bool {
    (node.node_type == "schema"
        && (node.properties.get("isCore").and_then(Value::as_bool) == Some(true)
            || crate::device_local::is_extension_schema_id(&node.id)))
        || node.node_type == NATIVE_TOOL_TYPE
        || node.node_type == DELETED_PERSON_TYPE
        || node.node_type == crate::erased_person::LOCAL_TYPE
}

/// Is `node` the root of a seeded item whose root syncs? Core stamps each seeded root
/// with a `_seed` object; nothing a person writes carries one. What is filed beneath it
/// is the device's own body ([`BuiltInGate`]).
pub fn is_seed_root(node: &Node) -> bool {
    node.properties.get("_seed").is_some_and(Value::is_object) && !is_device_only_root(node)
}

/// Is `node` a seeded or device-only root of any kind?
pub fn is_built_in_root(node: &Node) -> bool {
    is_device_only_root(node) || is_seed_root(node)
}

/// The node type of a built-in tool a core seed table creates.
pub const NATIVE_TOOL_TYPE: &str = "tool-native";

/// The node type of the placeholder the cloud leaves as the creator of the people an
/// erased person added.
pub const DELETED_PERSON_TYPE: &str = "deleted_person";

/// What the gate concluded about a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Syncs: not withheld, and nothing above it withholds it (a seeded root is clear).
    Clear,
    /// A device-only root, or filed beneath one, or the body filed beneath a seeded root.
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
    /// Seeded roots a member's bind recorded whose workspace copy has not arrived: held
    /// back like a device-only item (nothing is sent that points at a root the cloud may
    /// not hold). Shared with the sync state, which clears a root when its pull lands.
    unconfirmed: Option<Arc<Mutex<HashSet<String>>>>,
}

impl std::fmt::Debug for BuiltInGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltInGate")
            .field("classifies", &self.local.is_some())
            .finish()
    }
}

impl BuiltInGate {
    /// The database's local store, when this gate reads one (the writer reads the schemas of
    /// a row's type from it to send the definitions the row depends on).
    pub fn store(&self) -> Option<Arc<NodeService>> {
        match &self.local {
            Some(Local::Store(ns)) => Some(ns.clone()),
            _ => None,
        }
    }

    /// The production gate over the database's local store.
    pub fn new(ns: Arc<NodeService>) -> Self {
        Self {
            local: Some(Local::Store(ns)),
            known: Arc::default(),
            unconfirmed: None,
        }
    }

    /// The production gate: [`Self::new`], with everything that is withheld or whose
    /// deletion is never sent already known. A delete is decided without a lookup (the
    /// node is gone), so a gate that had not classified an id before the node was deleted
    /// would send it: a seeded root's delete would remove it for the whole workspace. A
    /// store that cannot be scanned leaves the gate as [`Self::new`] and says so.
    pub async fn primed(ns: Arc<NodeService>) -> Self {
        let gate = Self::new(ns.clone());
        match known_ids(&ns).await {
            Ok(ids) => {
                if let Ok(mut known) = gate.known.lock() {
                    known.extend(ids);
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "built-in gate: could not read the local store to learn what is withheld")
            }
        }
        gate
    }

    /// Hold back the seeded roots in `unconfirmed` (see the field).
    pub fn with_unconfirmed_roots(mut self, unconfirmed: Arc<Mutex<HashSet<String>>>) -> Self {
        self.unconfirmed = Some(unconfirmed);
        self
    }

    fn is_unconfirmed(&self, id: &str) -> bool {
        self.unconfirmed
            .as_ref()
            .is_some_and(|u| u.lock().map(|u| u.contains(id)).unwrap_or(true))
    }

    /// A gate whose local store cannot be read: nothing it cannot classify crosses.
    #[cfg(test)]
    pub(crate) fn with_unreadable_store() -> Self {
        Self {
            local: Some(Local::Unreadable),
            known: Arc::default(),
            unconfirmed: None,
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
            unconfirmed: None,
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

    /// The ids among `ids` that exist in the local store, by the same lookup as
    /// [`Self::exists_locally`] (a date container exists whether or not its row was
    /// written). A gate with no store knows of none. `Err` when the store could not answer.
    ///
    /// A listing of the local graph is not this answer: core's listing leaves out the
    /// types its default queries exclude (comments, chat messages) and every virtual date,
    /// so a scan that read a listed id as "every note the store holds" would read those
    /// as deleted while the per-note checks found them.
    pub async fn present_among(&self, ids: &[String]) -> Result<HashSet<String>, ()> {
        let Some(local) = self.local.as_ref() else {
            return Ok(HashSet::new());
        };
        let mut present = HashSet::new();
        // Most of them are rows: read those in one batch, and ask one at a time only
        // for the rest (a missing row, or a date that is never stored).
        if let Some(ns) = self.store() {
            let bare_ids: Vec<String> = ids.iter().map(|id| bare(id).to_string()).collect();
            let rows = ns
                .store()
                .get_nodes_by_ids(&bare_ids)
                .await
                .map_err(|_| ())?;
            present.extend(ids.iter().filter(|id| rows.contains_key(bare(id))).cloned());
        }
        for id in ids
            .iter()
            .filter(|id| !present.contains(*id))
            .cloned()
            .collect::<Vec<_>>()
        {
            if local.node(bare(&id)).await?.is_some() {
                present.insert(id);
            }
        }
        Ok(present)
    }

    /// The ids in `all` this gate keeps off the wire: [`withheld_ids`] (read from `ns`)
    /// and the roots it holds back until the workspace's copy arrives. The batch form of
    /// [`Self::withholds_node`] for the passes that list the whole graph (push sweep,
    /// first-sync count, parent-edge heal), so a node the writer would refuse is never
    /// counted as owed to the cloud.
    pub async fn withheld_among(
        &self,
        ns: &NodeService,
        all: &[Node],
    ) -> Result<HashSet<String>, nodespace_core::NodeServiceError> {
        let mut ids = withheld_ids(ns, all).await?;
        ids.extend(
            all.iter()
                .filter(|n| self.is_unconfirmed(&n.id))
                .map(|n| n.id.clone()),
        );
        Ok(ids)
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

    /// The verdict on `child`, a child of a parent already judged clear and not a seeded
    /// root (a seeded root's children are all body, see [`Self::is_seed_root_id`]): it is
    /// withheld only if it is a device-only root itself, so a pass over many siblings does
    /// not walk every child's ancestry again.
    pub fn judge_child_of_clear_parent(&self, child: &Node) -> Verdict {
        if self.local.is_some() && is_device_only_root(child) {
            self.remember(&child.id);
            Verdict::BuiltIn
        } else {
            Verdict::Clear
        }
    }

    /// Is node `id` a seeded root, whose children are the device's own body? `None` when
    /// the local store cannot answer.
    pub async fn is_seed_root_id(&self, id: &str) -> Option<bool> {
        let local = self.local.as_ref()?;
        local
            .node(bare(id))
            .await
            .ok()
            .map(|n| n.is_some_and(|n| is_seed_root(&n)))
    }

    async fn classify(&self, id: &str) -> Verdict {
        let Some(local) = &self.local else {
            return Verdict::Clear;
        };
        if self.is_unconfirmed(id) {
            return Verdict::BuiltIn;
        }
        // A remembered id is authoritative only once the node is gone (the delete of a
        // withheld node already removed locally). While it still exists it is
        // reclassified, so a node moved out from under a seeded root is released.
        if self.knows(id) {
            match local.node(id).await {
                Ok(None) => return Verdict::BuiltIn,
                Err(()) => return Verdict::Unknown,
                Ok(Some(_)) => self.forget(id),
            }
        }
        let self_seed = match local.node(id).await {
            Ok(Some(node)) if is_device_only_root(&node) => {
                self.remember(id);
                return Verdict::BuiltIn;
            }
            Ok(Some(node)) => is_seed_root(&node),
            // Not in the local store: nothing local to withhold.
            Ok(None) => return Verdict::Clear,
            Err(()) => return Verdict::Unknown,
        };
        let mut current = id.to_string();
        for _ in 0..MAX_ANCESTRY_DEPTH {
            match local.parent(&current).await {
                Ok(None) => {
                    if self_seed {
                        // A seeded root syncs, but its deletion is never sent: core
                        // recreates it on the next open.
                        self.remember(id);
                    }
                    return Verdict::Clear;
                }
                Ok(Some(parent)) => {
                    // Beneath a device-only root, or beneath a seeded root and not one
                    // itself: the device's own.
                    if is_device_only_root(&parent) || (!self_seed && is_seed_root(&parent)) {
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

/// The ids of what stays on the device (ADR-106): everything beneath a device-only root,
/// those roots, and the body filed beneath a seeded root. A seeded root itself syncs, and
/// so does a seeded root nested under another.
pub async fn withheld_ids(
    ns: &NodeService,
    all: &[Node],
) -> Result<HashSet<String>, nodespace_core::NodeServiceError> {
    let mut ids = HashSet::new();
    for root in all.iter().filter(|n| is_device_only_root(n)) {
        ids.insert(root.id.clone());
        ids.extend(
            ns.get_descendants(&root.id)
                .await?
                .into_iter()
                .map(|n| n.id),
        );
    }
    let mut body = HashSet::new();
    let mut nested_roots = HashSet::new();
    for root in all.iter().filter(|n| is_seed_root(n)) {
        for n in ns.get_descendants(&root.id).await? {
            if is_seed_root(&n) {
                nested_roots.insert(n.id.clone());
            }
            body.insert(n.id);
        }
    }
    ids.extend(body.into_iter().filter(|id| !nested_roots.contains(id)));
    Ok(ids)
}

/// Every id the gate must know before a delete can reach it: what is withheld, and the
/// seeded roots (they sync, but their deletion is never sent).
async fn known_ids(ns: &NodeService) -> Result<HashSet<String>, nodespace_core::NodeServiceError> {
    let all = ns.query_nodes(every_local_node()).await?;
    let mut ids = withheld_ids(ns, &all).await?;
    ids.extend(all.iter().filter(|n| is_seed_root(n)).map(|n| n.id.clone()));
    Ok(ids)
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

    /// The properties of a native tool, a device-only root (create it as `tool-native`).
    pub fn device_only() -> serde_json::Value {
        serde_json::json!({
            "_seed": {"key": "k", "config_version": "v"},
            "tool-native": {"handler": "h"}
        })
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{device_only, put, seed};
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
    async fn a_seeded_root_syncs_but_its_body_and_edges_to_the_body_are_withheld() {
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded item", None, seed()).await;
        let child = put(&ns, "text", "guidance", Some(&root), json!({})).await;
        let grandchild = put(&ns, "text", "deeper", Some(&child), json!({})).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let gate = BuiltInGate::new(ns);

        assert!(!gate.withholds_node(&root).await, "a seeded root syncs");
        for id in [&child, &grandchild] {
            assert!(
                gate.withholds_node(id).await,
                "{id} is the device's own body"
            );
        }
        // The `node:` form events carry classifies the same.
        assert!(gate.withholds_node(&format!("node:{child}")).await);
        assert!(!gate.withholds_node(&own).await);
        // An edge to a body node stays local, in either direction; an edge between two
        // roots (or the person's own nodes) does not.
        assert!(gate.withholds_edge(&own, &child).await);
        assert!(gate.withholds_edge(&root, &child).await);
        assert!(gate.withholds_edge(&child, &own).await);
        assert!(!gate.withholds_edge(&own, &root).await);
        assert!(!gate.withholds_edge(&own, &own).await);
        assert_eq!(gate.is_seed_root_id(&root).await, Some(true));
        assert_eq!(gate.is_seed_root_id(&child).await, Some(false));
    }

    #[tokio::test]
    async fn a_native_tool_stays_on_the_device() {
        let (_dir, ns) = local_store().await;
        // A tool is a leaf and is bound to this build's handler.
        let tool = put(&ns, "tool-native", "a tool", None, device_only()).await;
        let gate = BuiltInGate::new(ns);
        assert!(gate.withholds_node(&tool).await);
    }

    #[tokio::test]
    async fn a_seeded_root_nested_under_another_still_syncs() {
        let (_dir, ns) = local_store().await;
        let outer = put(&ns, "text", "outer", None, seed()).await;
        let inner = put(&ns, "text", "inner", Some(&outer), seed()).await;
        let inner_body = put(&ns, "text", "inner body", Some(&inner), json!({})).await;
        let gate = BuiltInGate::new(ns);
        assert!(!gate.withholds_node(&inner).await);
        assert!(gate.withholds_node(&inner_body).await);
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
            .find(|n| is_device_only_root(n) && n.node_type == "schema")
            .expect("core ships schemas with isCore");
        let gate = BuiltInGate::new(ns);
        assert!(gate.withholds_node(&core.id).await);
    }

    /// A built-in node that is deleted locally can no longer be read; its delete event
    /// is still withheld because the gate saw it while it existed.
    #[tokio::test]
    async fn a_deleted_seeded_root_and_body_stay_withheld() {
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded item", None, seed()).await;
        let gate = BuiltInGate::new(ns.clone());
        // A live seeded root syncs; once deleted its delete is never sent (core
        // recreates it on the next open).
        assert!(!gate.withholds_node(&root).await);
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

    /// A gate built from the store knows the seeded roots and what stays on the device
    /// before any event for them: their deletes are decided without a lookup. A node that
    /// is the person's own is not known, and its delete goes.
    #[tokio::test]
    async fn a_primed_gate_withholds_the_delete_of_a_root_and_a_body_it_never_classified() {
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded item", None, seed()).await;
        let body = put(&ns, "text", "guidance", Some(&root), json!({})).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let primed = BuiltInGate::primed(ns.clone()).await;
        let unprimed = BuiltInGate::new(ns.clone());
        for id in [&body, &root, &own] {
            let version = ns.get_node(id).await.unwrap().unwrap().version;
            ns.delete_node(id, version).await.unwrap();
        }
        assert!(
            primed.withholds_node(&root).await,
            "a seeded root's delete is never sent"
        );
        assert!(primed.withholds_node(&body).await, "nor its body's");
        assert!(
            !primed.withholds_node(&own).await,
            "a plain node's delete goes"
        );
        // The hole being closed: a gate that never saw the root cannot tell it from a node
        // that never existed.
        assert!(!unprimed.withholds_node(&root).await);
    }

    /// A seeded root a member's bind held back is withheld, with edges to it, until the
    /// workspace's copy arrives and the state clears it.
    #[tokio::test]
    async fn an_unconfirmed_root_and_edges_to_it_are_held_until_it_is_confirmed() {
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "text", "seeded item", None, seed()).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let held: Arc<Mutex<HashSet<String>>> = Arc::default();
        let gate = BuiltInGate::new(ns).with_unconfirmed_roots(held.clone());
        assert!(
            !gate.withholds_edge(&own, &root).await,
            "nothing is held yet"
        );
        held.lock().unwrap().insert(root.clone());
        assert!(gate.withholds_node(&root).await);
        assert!(gate.withholds_edge(&own, &root).await);
        assert!(gate.withholds_edge(&root, &own).await);
        assert!(
            !gate.withholds_edge(&own, &own).await,
            "other edges are not held"
        );
        held.lock().unwrap().remove(&root);
        assert!(
            !gate.withholds_edge(&own, &root).await,
            "released once confirmed"
        );
    }
}
