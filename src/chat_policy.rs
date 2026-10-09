//! AI-chat sync policy: a chat never leaves the device, and a cloud change to a chat
//! never lands on it, unless the person switched "Sync AI chats" on (ADR-085 §3, §4).
//!
//! # What a chat is
//!
//! A chat is any node of the `ai-chat` family: the abstract base `ai-chat`, its
//! subtypes (`ai-chat-native`, `ai-chat-pty`, and any later `ai-chat-*`), and the
//! `ai-chat-message` nodes that are a native chat's messages. The family is read from
//! the core schemas (a type is a chat when its `extends` chain reaches `ai-chat`) and
//! from the `ai-chat` name prefix, so a subtype added later is covered without a code
//! change here; over-blocking a look-alike name is the safe direction.
//!
//! A chat's **descendants** follow it: a node whose `has_child` ancestry reaches a chat
//! is held back with it, and so is every edge with a chat (or chat descendant) at either
//! end. Both directions of the wire consult the same predicate, [`ChatGate::permits`].
//!
//! # The setting
//!
//! [`ChatSyncSetting`] is one value per database (a database binds to one workspace),
//! OFF by default and FAIL-CLOSED: only an explicit, readable `true` is [`On`]. A value
//! that was never read ([`Unknown`]) blocks exactly like [`Off`]. It lives in the
//! Sync-owned state (`SyncStateManager`), never in core.
//!
//! # Where it is enforced
//!
//! One predicate, [`ChatGate::permits`], and these layers around it:
//! - **the writer** ([`crate::push::postgrest::PostgrestWriter`]): every method that
//!   sends a request names its node or edge to the gate first, so a push path added
//!   later cannot skip it (a source-level test pins this);
//! - **candidate selection** (live push events, the unsynced sweep, the membership
//!   sweep, `has_child` edge passes, first-sync count, migration): the same predicate
//!   removes a chat before the writer is reached, so a chat is neither retried forever
//!   nor reported as a failure;
//! - **the pull apply** ([`ChatGate::permits`] again, from `apply_change` and the batched
//!   apply paths): a cloud change that touches a chat is settled without effect.
//!
//! [`On`]: SettingState::On
//! [`Off`]: SettingState::Off
//! [`Unknown`]: SettingState::Unknown

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use nodespace_core::{Node, NodeService};

/// The abstract base of the chat family.
pub const AI_CHAT_BASE: &str = "ai-chat";

/// One message of a native chat. It has no `extends` link to the base (it is a child of
/// a chat, not a kind of chat), so the family lists it explicitly.
pub const AI_CHAT_MESSAGE: &str = "ai-chat-message";

/// Every chat type is named `ai-chat` or `ai-chat-<kind>`. Matching the prefix means a
/// subtype core adds later is held back before this crate learns its name.
const CHAT_TYPE_PREFIX: &str = "ai-chat";

/// How far up the `has_child` ancestry the gate looks for a chat. A deeper chain is
/// treated as unclassifiable, which blocks (fail-closed): a cycle must not loop.
const MAX_ANCESTRY_DEPTH: usize = 128;

/// Types of the core schemas that belong to the chat family: the base, every type whose
/// `extends` chain reaches it, and the message type.
fn schema_chat_types() -> &'static HashSet<String> {
    static TYPES: OnceLock<HashSet<String>> = OnceLock::new();
    TYPES.get_or_init(|| {
        let schemas = nodespace_core::models::core_schemas::get_core_schemas();
        let extends: HashMap<String, String> = schemas
            .iter()
            .filter_map(|s| s.extends.clone().map(|e| (s.envelope.id.clone(), e)))
            .collect();
        chat_family_from_extends(schemas.iter().map(|s| s.envelope.id.as_str()), &extends)
    })
}

/// The chat family among `ids`, given each type's `extends` parent: the base, the
/// message type, and every type whose `extends` chain reaches the base.
fn chat_family_from_extends<'a>(
    ids: impl Iterator<Item = &'a str>,
    extends: &HashMap<String, String>,
) -> HashSet<String> {
    let mut family: HashSet<String> = HashSet::new();
    family.insert(AI_CHAT_BASE.to_string());
    family.insert(AI_CHAT_MESSAGE.to_string());
    for id in ids {
        // Walk the `extends` chain, bounded so a malformed cycle ends.
        let mut current = id;
        for _ in 0..MAX_ANCESTRY_DEPTH {
            if current == AI_CHAT_BASE {
                family.insert(id.to_string());
                break;
            }
            match extends.get(current) {
                Some(parent) => current = parent.as_str(),
                None => break,
            }
        }
    }
    family
}

/// Is `node_type` a member of the chat family? Pure and synchronous: it looks at the
/// type alone. Whether a node of some other type sits under a chat is
/// [`ChatGate::permits`]'s question.
pub fn is_chat_family_type(node_type: &str) -> bool {
    node_type.starts_with(CHAT_TYPE_PREFIX) || schema_chat_types().contains(node_type)
}

/// What the gate knows about the person's "Sync AI chats" choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingState {
    /// Never read, or unreadable. Blocks, like [`SettingState::Off`].
    Unknown,
    /// Read, and off. The default for every person.
    Off,
    /// Read, and explicitly on. The only state that lets a chat cross.
    On,
}

/// The state one database's gates share: the setting, and the ids seen to be chats.
#[derive(Debug, Default)]
struct SettingCell {
    state: AtomicU8,
    /// Ids seen to be a chat or a chat descendant. A chat that has since been deleted
    /// can no longer be looked up, and its edge and descendant deletes still must not
    /// be sent, so the set outlives the node and the process (see
    /// [`ChatSyncSetting::known_snapshot_if_changed`]).
    known: Mutex<HashSet<String>>,
    /// Bumped (under the `known` lock) whenever an id is added or the set is replaced.
    known_version: AtomicU64,
    /// The `known_version` last written to disk.
    known_saved: AtomicU64,
}

/// The shared, cheap-to-clone cell holding the setting and the known chat ids. One cell
/// belongs to one database's `SyncStateManager`; every gate built from it sees a change
/// at once.
#[derive(Debug, Clone, Default)]
pub struct ChatSyncSetting(Arc<SettingCell>);

impl ChatSyncSetting {
    const UNKNOWN: u8 = 0;
    const OFF: u8 = 1;
    const ON: u8 = 2;

    /// A cell nothing has read yet: blocks chats.
    pub fn unknown() -> Self {
        Self::default()
    }

    /// Record a value that was read: `Some(true)` is on; `Some(false)` and `None` (no
    /// value stored) are off.
    pub fn set_read(&self, value: Option<bool>) {
        let state = if value == Some(true) {
            Self::ON
        } else {
            Self::OFF
        };
        self.0.state.store(state, Ordering::SeqCst);
    }

    /// Add ids loaded from the persisted state (start-up). Not counted as a change.
    pub fn load_known(&self, ids: impl IntoIterator<Item = String>) {
        if let Ok(mut known) = self.0.known.lock() {
            known.extend(ids);
        }
    }

    /// Remember `id` as a chat or a chat descendant.
    fn insert_known(&self, id: &str) {
        if let Ok(mut known) = self.0.known.lock() {
            if known.insert(id.to_string()) {
                self.0.known_version.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    /// Has `id` been seen to be a chat? A poisoned lock answers yes (fail-closed).
    fn contains_known(&self, id: &str) -> bool {
        self.0.known.lock().map(|k| k.contains(id)).unwrap_or(true)
    }

    /// Forget every known id (the workspace was left). The next save writes the empty set.
    pub fn clear_known(&self) {
        if let Ok(mut known) = self.0.known.lock() {
            known.clear();
            self.0.known_version.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// The known ids and the version they were read at, when they changed since the
    /// last [`Self::mark_known_saved`]. The ids come back sorted so the file is stable.
    pub fn known_snapshot_if_changed(&self) -> Option<(u64, Vec<String>)> {
        let known = self.0.known.lock().ok()?;
        let version = self.0.known_version.load(Ordering::SeqCst);
        if version == self.0.known_saved.load(Ordering::SeqCst) {
            return None;
        }
        let mut ids: Vec<String> = known.iter().cloned().collect();
        ids.sort();
        Some((version, ids))
    }

    /// Record that the snapshot taken at `version` reached the disk.
    pub fn mark_known_saved(&self, version: u64) {
        self.0.known_saved.fetch_max(version, Ordering::SeqCst);
    }

    /// Forget what was read (the value became unreadable): blocks until read again.
    pub fn set_unreadable(&self) {
        self.0.state.store(Self::UNKNOWN, Ordering::SeqCst);
    }

    pub fn state(&self) -> SettingState {
        match self.0.state.load(Ordering::SeqCst) {
            Self::ON => SettingState::On,
            Self::OFF => SettingState::Off,
            _ => SettingState::Unknown,
        }
    }

    /// Only an explicit `On` lets a chat cross.
    pub fn is_on(&self) -> bool {
        self.state() == SettingState::On
    }
}

/// What the gate concluded about a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// Not a chat and nothing above it is.
    Clear,
    /// A chat, or a descendant of one.
    Chat,
    /// The local store could not answer. Treated as a chat.
    Unknown,
}

/// Why the gate answered as it did (see [`ChatGate::judge`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Judgement {
    /// Not a chat and nothing above it is, or chat sync is on.
    Permitted,
    /// A chat, a chat descendant, or an edge with such an end. Final: a retry will not
    /// change the answer while chat sync is off.
    Chat,
    /// The local store could not answer. Withheld for now; a later attempt may succeed.
    CouldNotClassify,
}

impl From<Verdict> for Judgement {
    fn from(v: Verdict) -> Self {
        match v {
            Verdict::Clear => Judgement::Permitted,
            Verdict::Chat => Judgement::Chat,
            Verdict::Unknown => Judgement::CouldNotClassify,
        }
    }
}

/// What a caller asks [`ChatGate::permits`] about.
#[derive(Debug, Clone, Copy)]
pub enum Subject<'a> {
    /// A node, by id; `node_type` when the caller already holds it (a row, an event).
    Node {
        id: &'a str,
        node_type: Option<&'a str>,
    },
    /// An edge, by its two endpoints.
    Edge { from: &'a str, to: &'a str },
    /// A bare id (a delete, a probe, a membership).
    Id(&'a str),
}

/// Where the gate reads the local graph from.
#[derive(Clone)]
enum Local {
    Store(Arc<NodeService>),
    /// A store that fails every read, for the fail-closed tests.
    #[cfg(test)]
    Unreadable,
}

impl Local {
    async fn node(&self, id: &str) -> Result<Option<Node>, ()> {
        match self {
            Local::Store(ns) => ns.get_node(id).await.map_err(|_| ()),
            #[cfg(test)]
            Local::Unreadable => Err(()),
        }
    }

    async fn parent(&self, id: &str) -> Result<Option<Node>, ()> {
        match self {
            Local::Store(ns) => ns.get_parent(id).await.map_err(|_| ()),
            #[cfg(test)]
            Local::Unreadable => Err(()),
        }
    }
}

/// The chat policy for one database: the setting, the local store to classify against,
/// and the ids it has seen to be chats.
#[derive(Clone)]
pub struct ChatGate {
    setting: ChatSyncSetting,
    /// The local store, for ancestry and for ids that carry no type. `None` for a gate
    /// that can only judge by type (tests and examples); every production gate has one.
    local: Option<Local>,
}

impl Default for ChatGate {
    fn default() -> Self {
        Self::by_type_only()
    }
}

impl std::fmt::Debug for ChatGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatGate")
            .field("setting", &self.setting.state())
            .field("classifies_ancestry", &self.local.is_some())
            .finish()
    }
}

/// Strip core's `node:` prefix from an id.
fn bare(id: &str) -> &str {
    id.strip_prefix("node:").unwrap_or(id)
}

impl ChatGate {
    /// A gate that judges by node type only, with the setting unread (blocking). The
    /// default of a [`crate::push::postgrest::PostgrestWriter`] before a production
    /// gate is attached.
    pub fn by_type_only() -> Self {
        Self {
            setting: ChatSyncSetting::unknown(),
            local: None,
        }
    }

    /// The production gate: `setting` is the database's cell, `ns` its local store.
    pub fn new(setting: ChatSyncSetting, ns: Arc<NodeService>) -> Self {
        Self {
            setting,
            local: Some(Local::Store(ns)),
        }
    }

    /// A gate whose local store cannot be read: nothing it cannot classify crosses.
    #[cfg(test)]
    pub(crate) fn with_unreadable_store(setting: ChatSyncSetting) -> Self {
        Self {
            setting,
            local: Some(Local::Unreadable),
        }
    }

    /// The same gate over a different setting cell (a test turning the setting on).
    pub fn with_setting(mut self, setting: ChatSyncSetting) -> Self {
        self.setting = setting;
        self
    }

    pub fn setting(&self) -> &ChatSyncSetting {
        &self.setting
    }

    /// Is "Sync AI chats" explicitly on?
    pub fn allows_chats(&self) -> bool {
        self.setting.is_on()
    }

    fn remember(&self, id: &str) {
        self.setting.insert_known(id);
    }

    /// Has `id` been seen to be a chat, or something under one? No lookup.
    pub fn knows_chat(&self, id: &str) -> bool {
        self.knows(bare(id))
    }

    fn knows(&self, id: &str) -> bool {
        self.setting.contains_known(id)
    }

    /// Note that `id` is a chat, from a source that needs no lookup (a pulled row, a
    /// deleted node's event). Later edge and delete judgements on it hold even once the
    /// node is gone from the local store.
    pub fn note_chat(&self, id: &str) {
        self.remember(bare(id));
    }

    /// THE predicate. May this node, edge or id cross the wire, in either direction?
    ///
    /// `true` when the person switched chat sync on; otherwise `true` only for a subject
    /// that is provably not a chat and not under one. A chat, a chat descendant, an edge
    /// with such an end, and anything the local store cannot classify are all `false`.
    pub async fn permits(&self, subject: Subject<'_>) -> bool {
        self.judge(subject).await == Judgement::Permitted
    }

    /// [`Self::permits`] with the reason spelled out: a refusal is either a chat (final)
    /// or a failure to classify (the local store could not answer; ask again later).
    pub async fn judge(&self, subject: Subject<'_>) -> Judgement {
        if self.allows_chats() {
            return Judgement::Permitted;
        }
        match subject {
            Subject::Node { id, node_type } => self.classify(bare(id), node_type).await.into(),
            Subject::Id(id) => self.classify(bare(id), None).await.into(),
            Subject::Edge { from, to } => {
                // Both ends are judged: a chat at either end is final even when the
                // other end could not be classified.
                let a = self.classify(bare(from), None).await;
                let b = self.classify(bare(to), None).await;
                if a == Verdict::Chat || b == Verdict::Chat {
                    Judgement::Chat
                } else if a == Verdict::Unknown || b == Verdict::Unknown {
                    Judgement::CouldNotClassify
                } else {
                    Judgement::Permitted
                }
            }
        }
    }

    /// A `has_child` edge from `parent` to `child` was refused on the pull because an
    /// end is a chat. A `child` that is not itself a chat is a chat descendant in the
    /// cloud even though the edge never lands locally (the orphan case): remember it,
    /// so every later change to it, its own edges and its pushes are held back with the
    /// chat it belongs under (ADR-085 §3: a chat's descendants follow it).
    ///
    /// Only a parent known to be a chat counts. One that merely could not be classified
    /// proves nothing, and a wrong note would hold a legitimate node back for good.
    pub async fn note_child_of_chat(&self, parent: &str, child: &str) {
        if self.allows_chats() {
            return;
        }
        if self.classify(bare(parent), None).await == Verdict::Chat {
            self.remember(bare(child));
        }
    }

    /// May `child`, a child of a parent already judged clear, cross? Such a child is
    /// held back only by its own type, so a pass over many siblings classifies the
    /// parent once instead of walking every child's ancestry again.
    pub fn permits_child_of_clear_parent(&self, child: &Node) -> bool {
        if self.allows_chats() {
            return true;
        }
        if is_chat_family_type(&child.node_type) {
            self.remember(&child.id);
            return false;
        }
        true
    }

    /// [`Self::permits`] for a node the caller already holds.
    pub async fn permits_node(&self, node: &Node) -> bool {
        self.permits(Subject::Node {
            id: &node.id,
            node_type: Some(&node.node_type),
        })
        .await
    }

    async fn classify(&self, id: &str, node_type: Option<&str>) -> Verdict {
        if self.knows(id) {
            return Verdict::Chat;
        }
        if node_type.is_some_and(is_chat_family_type) {
            self.remember(id);
            return Verdict::Chat;
        }
        let Some(local) = &self.local else {
            // By type only: a typeless id cannot be judged, and a typed non-chat is clear.
            return Verdict::Clear;
        };
        // The node's own type, when the caller did not bring it.
        if node_type.is_none() {
            match local.node(id).await {
                Ok(Some(node)) => {
                    if is_chat_family_type(&node.node_type) {
                        self.remember(id);
                        return Verdict::Chat;
                    }
                }
                // Not in the local store: nothing local to be a chat.
                Ok(None) => return Verdict::Clear,
                Err(()) => return Verdict::Unknown,
            }
        }
        // Walk up the `has_child` ancestry.
        let mut current = id.to_string();
        for _ in 0..MAX_ANCESTRY_DEPTH {
            match local.parent(&current).await {
                Ok(None) => return Verdict::Clear,
                Ok(Some(parent)) => {
                    if self.knows(&parent.id) || is_chat_family_type(&parent.node_type) {
                        self.remember(id);
                        self.remember(&parent.id);
                        return Verdict::Chat;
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
    //! A real local store for the tests of the paths that classify by ancestry.

    use std::sync::Arc;

    use nodespace_core::{CreateNodeParams, InsertPositionOwned, NodeService, SqliteStore};

    pub const CHAT: &str = "cccccccc-0000-0000-0000-000000000001";
    pub const MSG: &str = "cccccccc-0000-0000-0000-000000000002";
    pub const CHAT_NOTE: &str = "cccccccc-0000-0000-0000-000000000003";
    pub const CHAT_SUBNOTE: &str = "cccccccc-0000-0000-0000-000000000004";
    pub const PAGE: &str = "bbbbbbbb-0000-0000-0000-000000000001";
    pub const PAGE_NOTE: &str = "bbbbbbbb-0000-0000-0000-000000000002";

    pub async fn local_store() -> (tempfile::TempDir, Arc<NodeService>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .expect("open store"),
        );
        let ns = NodeService::new(&mut store).await.expect("node service");
        (dir, Arc::new(ns))
    }

    /// Create node `id` of `node_type`, under `parent` when given. A chat gets the
    /// `agent` its schema requires.
    pub async fn put(
        ns: &NodeService,
        id: &str,
        node_type: &str,
        content: &str,
        parent: Option<&str>,
    ) {
        let properties = if node_type.starts_with("ai-chat") && node_type != "ai-chat-message" {
            serde_json::json!({ "agent": "nodespace" })
        } else {
            serde_json::json!({})
        };
        ns.create_node_with_parent(CreateNodeParams {
            id: Some(id.to_string()),
            node_type: node_type.to_string(),
            content: content.to_string(),
            parent_id: parent.map(str::to_string),
            position: InsertPositionOwned::End,
            properties,
            lifecycle_status: None,
        })
        .await
        .expect("create node");
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{
        local_store, put, CHAT, CHAT_NOTE, CHAT_SUBNOTE, MSG, PAGE, PAGE_NOTE,
    };
    use super::*;

    #[test]
    fn the_chat_family_is_the_base_its_subtypes_and_the_message_type() {
        for t in [
            "ai-chat",
            "ai-chat-native",
            "ai-chat-pty",
            "ai-chat-message",
        ] {
            assert!(is_chat_family_type(t), "{t}");
        }
        // A subtype core adds later is held back before this crate learns its name.
        assert!(is_chat_family_type("ai-chat-acp"));
        assert!(is_chat_family_type("ai-chat-future-kind"));
        for t in ["text", "page", "collection", "person", "task", "schema", ""] {
            assert!(!is_chat_family_type(t), "{t:?}");
        }
    }

    /// The family comes from the schemas, not only from the name: every core schema
    /// whose `extends` chain reaches the base is in it.
    #[test]
    fn every_core_subtype_of_the_base_is_in_the_family() {
        let mut seen_subtypes = 0;
        for schema in nodespace_core::models::core_schemas::get_core_schemas() {
            if schema.extends.as_deref() == Some(AI_CHAT_BASE) {
                assert!(is_chat_family_type(&schema.envelope.id));
                assert!(schema_chat_types().contains(&schema.envelope.id));
                seen_subtypes += 1;
            }
        }
        assert!(seen_subtypes >= 2, "native and pty at least");
    }

    /// A subtype whose name does not start with `ai-chat` is still a chat when its
    /// `extends` chain reaches the base: the family follows the schemas.
    #[test]
    fn a_differently_named_subtype_is_in_the_family_through_extends() {
        let extends: HashMap<String, String> = [
            ("conversation".to_string(), "ai-chat".to_string()),
            ("deep-conversation".to_string(), "conversation".to_string()),
            ("task".to_string(), "text".to_string()),
        ]
        .into_iter()
        .collect();
        let family = chat_family_from_extends(
            ["conversation", "deep-conversation", "task", "text"].into_iter(),
            &extends,
        );
        assert!(family.contains("conversation"));
        assert!(family.contains("deep-conversation"));
        assert!(family.contains(AI_CHAT_BASE) && family.contains(AI_CHAT_MESSAGE));
        assert!(!family.contains("task") && !family.contains("text"));
    }

    #[test]
    fn the_setting_is_off_until_read_and_only_an_explicit_true_is_on() {
        let s = ChatSyncSetting::unknown();
        assert_eq!(s.state(), SettingState::Unknown);
        assert!(!s.is_on());
        s.set_read(None);
        assert_eq!(s.state(), SettingState::Off);
        s.set_read(Some(false));
        assert!(!s.is_on());
        s.set_read(Some(true));
        assert!(s.is_on());
        // A value that became unreadable blocks again.
        s.set_unreadable();
        assert_eq!(s.state(), SettingState::Unknown);
        assert!(!s.is_on());
    }

    #[tokio::test]
    async fn a_gate_that_judges_by_type_blocks_chats_and_clears_the_rest() {
        let gate = ChatGate::by_type_only();
        assert!(
            !gate
                .permits(Subject::Node {
                    id: "c1",
                    node_type: Some("ai-chat-native"),
                })
                .await
        );
        assert!(
            gate.permits(Subject::Node {
                id: "n1",
                node_type: Some("text"),
            })
            .await
        );
        // Once seen as a chat, an edge or a bare id naming it is held back too.
        assert!(!gate.permits(Subject::Id("c1")).await);
        assert!(
            !gate
                .permits(Subject::Edge {
                    from: "node:n1",
                    to: "node:c1",
                })
                .await
        );
        assert!(
            gate.permits(Subject::Edge {
                from: "n1",
                to: "n2",
            })
            .await
        );
    }

    #[tokio::test]
    async fn the_setting_on_lets_everything_through() {
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::by_type_only().with_setting(setting.clone());
        let chat = Subject::Node {
            id: "c1",
            node_type: Some("ai-chat-pty"),
        };
        assert!(!gate.permits(chat).await);
        setting.set_read(Some(true));
        assert!(gate.permits(chat).await);
        setting.set_read(Some(false));
        assert!(!gate.permits(chat).await);
    }

    /// A local store with a native chat holding a message and a note (with a sub-note),
    /// and an ordinary page holding a note.
    async fn graph() -> (tempfile::TempDir, Arc<NodeService>) {
        let (dir, ns) = local_store().await;
        put(&ns, CHAT, "ai-chat-native", "Private plans", None).await;
        put(&ns, MSG, "ai-chat-message", "hello", Some(CHAT)).await;
        put(&ns, CHAT_NOTE, "text", "filed under the chat", Some(CHAT)).await;
        put(&ns, CHAT_SUBNOTE, "text", "deeper", Some(CHAT_NOTE)).await;
        put(&ns, PAGE, "text", "A page", None).await;
        put(&ns, PAGE_NOTE, "text", "under a page", Some(PAGE)).await;
        (dir, ns)
    }

    /// The policy by ancestry: a chat, its messages and everything filed under it are
    /// held back; an ordinary page and what is under it cross.
    #[tokio::test]
    async fn a_chat_and_everything_under_it_is_held_back_and_the_rest_crosses() {
        let (_dir, ns) = graph().await;
        let gate = ChatGate::new(ChatSyncSetting::unknown(), ns.clone());
        for id in [CHAT, MSG, CHAT_NOTE, CHAT_SUBNOTE] {
            assert!(!gate.permits(Subject::Id(id)).await, "{id} must stay local");
        }
        for id in [PAGE, PAGE_NOTE] {
            assert!(gate.permits(Subject::Id(id)).await, "{id} must cross");
        }
        // Edges: any edge with a held-back end is held back, in either direction.
        let edge = |from, to| Subject::Edge { from, to };
        assert!(!gate.permits(edge(CHAT, MSG)).await);
        assert!(!gate.permits(edge(PAGE, CHAT)).await, "page -> chat");
        assert!(!gate.permits(edge(CHAT, PAGE)).await, "chat -> page");
        assert!(!gate.permits(edge(CHAT_NOTE, CHAT_SUBNOTE)).await);
        assert!(gate.permits(edge(PAGE, PAGE_NOTE)).await);
    }

    /// Turning the setting on opens the same graph; turning it off closes it again.
    #[tokio::test]
    async fn the_same_graph_opens_and_closes_with_the_setting() {
        let (_dir, ns) = graph().await;
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::new(setting.clone(), ns);
        assert!(!gate.permits(Subject::Id(CHAT_SUBNOTE)).await);
        setting.set_read(Some(true));
        assert!(gate.permits(Subject::Id(CHAT_SUBNOTE)).await);
        assert!(gate.permits(Subject::Id(CHAT)).await);
        setting.set_read(Some(false));
        assert!(!gate.permits(Subject::Id(CHAT)).await);
    }

    const MENTIONER: &str = "bbbbbbbb-0000-0000-0000-000000000003";

    /// A note that merely mentions a chat is an ordinary note: it crosses, and its
    /// content is the only place the chat's id appears.
    #[tokio::test]
    async fn a_note_mentioning_a_chat_crosses() {
        let (_dir, ns) = graph().await;
        put(
            &ns,
            MENTIONER,
            "text",
            &format!("see nodespace://{CHAT}"),
            Some(PAGE),
        )
        .await;
        let gate = ChatGate::new(ChatSyncSetting::unknown(), ns);
        assert!(gate.permits(Subject::Id(MENTIONER)).await);
    }

    /// A chat that was deleted can no longer be looked up, but its id was seen: the
    /// edge deletes its removal produces are still held back.
    #[tokio::test]
    async fn a_deleted_chat_stays_held_back_once_seen() {
        let (_dir, ns) = graph().await;
        let gate = ChatGate::new(ChatSyncSetting::unknown(), ns.clone());
        assert!(!gate.permits(Subject::Id(CHAT)).await);
        ns.delete_node_unchecked(CHAT).await.expect("delete chat");
        assert!(ns.get_node(CHAT).await.expect("read").is_none());
        assert!(!gate.permits(Subject::Id(CHAT)).await);
        assert!(
            !gate
                .permits(Subject::Edge {
                    from: CHAT,
                    to: MSG,
                })
                .await
        );
    }

    /// Fail-closed on a store that cannot be read: a node the gate cannot classify
    /// does not cross, whether it is judged by id, by edge or with its type in hand; a
    /// chat-typed subject is held back without any read at all.
    #[tokio::test]
    async fn an_unreadable_store_holds_everything_it_cannot_classify_back() {
        let gate = ChatGate::with_unreadable_store(ChatSyncSetting::unknown());
        assert!(!gate.permits(Subject::Id("n-1")).await, "by id");
        assert!(
            !gate
                .permits(Subject::Node {
                    id: "n-1",
                    node_type: Some("text"),
                })
                .await,
            "an ordinary type still needs its ancestry read"
        );
        assert!(
            !gate
                .permits(Subject::Edge {
                    from: "n-1",
                    to: "n-2",
                })
                .await,
            "by edge"
        );
        // Turning chat sync on is the only way through, and it needs no read.
        let on = ChatSyncSetting::unknown();
        on.set_read(Some(true));
        assert!(
            ChatGate::with_unreadable_store(on)
                .permits(Subject::Id("n-1"))
                .await
        );
    }

    /// Fail-closed on a lookup that cannot finish: an ancestry deeper than the bound is
    /// unclassifiable, and an unclassifiable node does not cross.
    #[tokio::test]
    async fn an_ancestry_too_deep_to_classify_is_held_back() {
        let (_dir, ns) = local_store().await;
        let id = |i: usize| uuid::Uuid::from_u128(i as u128 + 1).to_string();
        put(&ns, &id(0), "text", "root", None).await;
        for i in 1..=(MAX_ANCESTRY_DEPTH + 2) {
            put(&ns, &id(i), "text", "deeper", Some(&id(i - 1))).await;
        }
        let gate = ChatGate::new(ChatSyncSetting::unknown(), ns);
        assert!(!gate.permits(Subject::Id(&id(MAX_ANCESTRY_DEPTH + 2))).await);
        assert!(gate.permits(Subject::Id(&id(3))).await);
    }

    /// A refusal says why: a chat is final, a store that could not answer is not. A
    /// chat at either end of an edge makes it a chat even when the other end is unclear.
    #[tokio::test]
    async fn a_refusal_separates_a_chat_from_a_failure_to_classify() {
        let blind = ChatGate::with_unreadable_store(ChatSyncSetting::unknown());
        assert_eq!(
            blind.judge(Subject::Id("n-1")).await,
            Judgement::CouldNotClassify
        );
        assert_eq!(
            blind
                .judge(Subject::Edge {
                    from: "n-1",
                    to: "n-2"
                })
                .await,
            Judgement::CouldNotClassify
        );
        // A chat-typed subject needs no read, so it is a chat even with a blind store.
        assert_eq!(
            blind
                .judge(Subject::Node {
                    id: "c-1",
                    node_type: Some("ai-chat-native"),
                })
                .await,
            Judgement::Chat
        );
        blind.note_chat("c-1");
        assert_eq!(
            blind
                .judge(Subject::Edge {
                    from: "c-1",
                    to: "n-2"
                })
                .await,
            Judgement::Chat,
            "a chat end is final although the other end could not be read"
        );

        let (_dir, ns) = graph().await;
        let gate = ChatGate::new(ChatSyncSetting::unknown(), ns);
        assert_eq!(gate.judge(Subject::Id(CHAT)).await, Judgement::Chat);
        assert_eq!(gate.judge(Subject::Id(PAGE)).await, Judgement::Permitted);
    }

    /// A row the cloud files under a chat is a chat descendant even if the edge never
    /// lands here and the row is not in the local store; a parent that merely could not
    /// be classified proves nothing and notes nothing.
    #[tokio::test]
    async fn a_child_of_a_chat_follows_it_even_without_its_edge() {
        let (_dir, ns) = graph().await;
        let gate = ChatGate::new(ChatSyncSetting::unknown(), ns);
        let orphan = "dddddddd-0000-0000-0000-000000000001";
        assert!(
            gate.permits(Subject::Id(orphan)).await,
            "unknown to the store: clear"
        );
        gate.note_child_of_chat(PAGE, orphan).await;
        assert!(
            gate.permits(Subject::Id(orphan)).await,
            "a clear parent notes nothing"
        );
        gate.note_child_of_chat(CHAT, orphan).await;
        assert_eq!(gate.judge(Subject::Id(orphan)).await, Judgement::Chat);

        let blind = ChatGate::with_unreadable_store(ChatSyncSetting::unknown());
        blind.note_child_of_chat("n-1", "n-2").await;
        assert!(
            !blind.knows_chat("n-2"),
            "an unclassified parent is not a chat"
        );
    }

    /// The known ids reach disk only when they changed, and a snapshot is marked saved
    /// by version, so an id noted while a save was in flight is not lost.
    #[test]
    fn known_ids_are_snapshotted_only_when_changed() {
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::by_type_only().with_setting(setting.clone());
        assert!(setting.known_snapshot_if_changed().is_none());
        gate.note_chat("node:b");
        gate.note_chat("a");
        gate.note_chat("a");
        let (v1, ids) = setting.known_snapshot_if_changed().expect("changed");
        assert_eq!(ids, ["a", "b"], "bare ids, sorted");
        gate.note_chat("c"); // noted while the save of v1 was in flight
        setting.mark_known_saved(v1);
        let (_, ids) = setting
            .known_snapshot_if_changed()
            .expect("the late id is still owed");
        assert_eq!(ids, ["a", "b", "c"]);
        let fresh = ChatSyncSetting::unknown();
        fresh.load_known(ids);
        assert!(
            fresh.known_snapshot_if_changed().is_none(),
            "a load is not a change"
        );
        assert!(ChatGate::by_type_only().with_setting(fresh).knows_chat("c"));
    }
}
