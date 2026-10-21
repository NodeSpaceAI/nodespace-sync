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

/// Every node type of the chat family known from the core schemas, sorted: the base, its
/// subtypes and the message type. For listing local chats by type.
pub fn chat_family_types() -> Vec<String> {
    let mut v: Vec<String> = schema_chat_types().iter().cloned().collect();
    v.sort();
    v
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

/// The ids a database's gates have classified, persisted with the sync state.
#[derive(Debug, Default)]
struct IdSets {
    /// Ids seen to be a chat or a chat descendant. A chat that has since been deleted
    /// can no longer be looked up, and its edge and descendant deletes still must not
    /// be sent, so the set outlives the node and the process. For an id that still
    /// exists locally the live type and ancestry check wins over this set (a node moved
    /// out of a chat is clear again and is dropped from it).
    known: HashSet<String>,
    /// Ids the CLOUD files under a chat although the edge never lands here (the orphan
    /// case). Nothing local shows it, so the live check cannot confirm or clear it; it
    /// ends when an edge from a clear parent arrives.
    cloud_children: HashSet<String>,
    /// Ids of chats (and what sits under them) that were created in THIS database: the
    /// only ones a device first-uploads (ADR-085 §5). A chat received from the cloud is
    /// never recorded, so it can only return to the cloud from the database where it
    /// was created, under its creator's setting.
    created_here: HashSet<String>,
    /// Ids of chats the pull applied from the cloud. Kept across an unbind (the local
    /// copies stay), so a chat that came from a workspace can never be taken for one this
    /// database created, whatever happens to the sync marks.
    received: HashSet<String>,
    /// The member's private collection in the workspace, once known (ADR-085 §2). A chat
    /// is filed into it on its first push; with none known no chat can cross.
    private_collection: Option<String>,
    /// The id the member's private collection has (or will have) in the workspace, derived
    /// from the bound person. Not persisted: it is recomputed from the bound person. The
    /// pull leaves this one collection, and the edges on it, out of the local store.
    own_collection: Option<String>,
}

/// The state one database's gates share: the setting, and the classified ids.
#[derive(Debug, Default)]
struct SettingCell {
    state: AtomicU8,
    ids: Mutex<IdSets>,
    /// Bumped (under the `ids` lock) whenever either set changes.
    ids_version: AtomicU64,
    /// The `ids_version` last written to disk.
    ids_saved: AtomicU64,
}

/// What reaches the sync state file: both sets, sorted so the file is stable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChatIdSnapshot {
    pub known: Vec<String>,
    pub cloud_children: Vec<String>,
    pub created_here: Vec<String>,
    pub received: Vec<String>,
    pub private_collection: Option<String>,
}

/// The shared, cheap-to-clone cell holding the setting and the classified chat ids. One
/// cell belongs to one database's `SyncStateManager`; every gate built from it sees a
/// change at once.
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
    pub fn load_ids(&self, snapshot: ChatIdSnapshot) {
        if let Ok(mut ids) = self.0.ids.lock() {
            ids.known.extend(snapshot.known);
            ids.cloud_children.extend(snapshot.cloud_children);
            ids.created_here.extend(snapshot.created_here);
            ids.received.extend(snapshot.received);
            if snapshot.private_collection.is_some() {
                ids.private_collection = snapshot.private_collection;
            }
        }
    }

    /// Change the sets under the lock; bump the version when `f` reports a change. A
    /// poisoned lock changes nothing.
    fn with_ids<R>(&self, f: impl FnOnce(&mut IdSets) -> (R, bool)) -> Option<R> {
        let mut ids = self.0.ids.lock().ok()?;
        let (out, changed) = f(&mut ids);
        if changed {
            self.0.ids_version.fetch_add(1, Ordering::SeqCst);
        }
        Some(out)
    }

    /// Remember `id` as a chat or a chat descendant.
    fn insert_known(&self, id: &str) {
        self.with_ids(|s| ((), s.known.insert(id.to_string())));
    }

    /// `id` is clear again (a live check said so): stop pinning it.
    fn forget_known(&self, id: &str) {
        self.with_ids(|s| ((), s.known.remove(id)));
    }

    fn insert_cloud_child(&self, id: &str) {
        self.with_ids(|s| ((), s.cloud_children.insert(id.to_string())));
    }

    fn remove_cloud_child(&self, id: &str) -> bool {
        self.with_ids(|s| {
            let had = s.cloud_children.remove(id);
            (had, had)
        })
        .unwrap_or(false)
    }

    /// Has `id` been seen to be a chat? A poisoned lock answers yes (fail-closed).
    fn contains_known(&self, id: &str) -> bool {
        self.0
            .ids
            .lock()
            .map(|s| s.known.contains(id))
            .unwrap_or(true)
    }

    fn contains_cloud_child(&self, id: &str) -> bool {
        self.0
            .ids
            .lock()
            .map(|s| s.cloud_children.contains(id))
            .unwrap_or(true)
    }

    /// Forget every id (the workspace was left). The next save writes empty sets.
    pub fn clear_known(&self) {
        self.with_ids(|s| {
            s.known.clear();
            s.cloud_children.clear();
            s.created_here.clear();
            s.private_collection = None;
            ((), true)
        });
    }

    /// Record `id` as created in this database (a chat, or something under one). Returns
    /// whether it was new.
    pub fn record_created_here(&self, id: &str) -> bool {
        self.with_ids(|s| {
            // A chat that came from the cloud is never one this database created.
            if s.received.contains(bare(id)) {
                return (false, false);
            }
            let new = s.created_here.insert(bare(id).to_string());
            (new, new)
        })
        .unwrap_or(false)
    }

    /// Note that the pull applied `id` from the cloud: it can never be recorded as created
    /// here. A chat this database already created and uploaded comes back through the pull
    /// as its own echo (the switch-on fetch reads it again); that stays its own.
    pub fn record_received(&self, id: &str) {
        self.with_ids(|s| {
            let id = bare(id);
            if s.created_here.contains(id) {
                return ((), false);
            }
            let new = s.received.insert(id.to_string());
            ((), new)
        });
    }

    /// Did the pull apply `id` from the cloud?
    pub fn is_received(&self, id: &str) -> bool {
        self.0
            .ids
            .lock()
            .map(|s| s.received.contains(bare(id)))
            .unwrap_or(true)
    }

    /// Was `id` created in this database? A poisoned lock answers no (fail-closed: the
    /// chat is then not admitted to the wire).
    pub fn is_created_here(&self, id: &str) -> bool {
        self.0
            .ids
            .lock()
            .map(|s| s.created_here.contains(bare(id)))
            .unwrap_or(false)
    }

    /// Every id recorded as created here, sorted.
    pub fn created_here_ids(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .0
            .ids
            .lock()
            .map(|s| s.created_here.iter().cloned().collect())
            .unwrap_or_default();
        v.sort();
        v
    }

    /// The member's private collection, when known.
    pub fn private_collection(&self) -> Option<String> {
        self.0
            .ids
            .lock()
            .ok()
            .and_then(|s| s.private_collection.clone())
    }

    /// Record the id the member's private collection has in the workspace (`None` when no
    /// person is bound). Derived, not persisted, and not a claim that it exists.
    pub fn set_own_collection(&self, id: Option<&str>) {
        if let Ok(mut ids) = self.0.ids.lock() {
            ids.own_collection = id.map(str::to_string);
        }
    }

    /// The id the member's private collection has (or will have), when a person is bound.
    pub fn own_collection(&self) -> Option<String> {
        self.0
            .ids
            .lock()
            .ok()
            .and_then(|s| s.own_collection.clone())
    }

    /// Record the member's private collection (`None` forgets it).
    pub fn set_private_collection(&self, id: Option<&str>) {
        self.with_ids(|s| {
            let new = id.map(str::to_string);
            let changed = s.private_collection != new;
            s.private_collection = new;
            ((), changed)
        });
    }

    /// The ids and the version they were read at, when they changed since the last
    /// [`Self::mark_known_saved`].
    pub fn known_snapshot_if_changed(&self) -> Option<(u64, ChatIdSnapshot)> {
        let ids = self.0.ids.lock().ok()?;
        let version = self.0.ids_version.load(Ordering::SeqCst);
        if version == self.0.ids_saved.load(Ordering::SeqCst) {
            return None;
        }
        let sorted = |set: &HashSet<String>| {
            let mut v: Vec<String> = set.iter().cloned().collect();
            v.sort();
            v
        };
        Some((
            version,
            ChatIdSnapshot {
                known: sorted(&ids.known),
                cloud_children: sorted(&ids.cloud_children),
                created_here: sorted(&ids.created_here),
                received: sorted(&ids.received),
                private_collection: ids.private_collection.clone(),
            },
        ))
    }

    /// Record that the snapshot taken at `version` reached the disk.
    pub fn mark_known_saved(&self, version: u64) {
        self.0.ids_saved.fetch_max(version, Ordering::SeqCst);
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
pub(crate) fn bare(id: &str) -> &str {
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
        let id = bare(id);
        self.knows(id) || self.setting.contains_cloud_child(id)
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

    /// THE predicate. May this node, edge or id be SENT to the cloud?
    ///
    /// Chat sync off or unreadable: `true` only for a subject that is provably not a chat
    /// and not under one; a chat, a chat descendant, an edge with such an end, and
    /// anything the local store cannot classify are all `false`.
    ///
    /// Chat sync on: a chat still crosses only when it was created in this database and
    /// the member's private collection is known (ADR-085 §5, §2); a chat received from
    /// the cloud, or one this database cannot show it created, is withheld. The pull side
    /// asks the setting alone (`allows_chats`): a cloud change to a chat lands once chat
    /// sync is on.
    pub async fn permits(&self, subject: Subject<'_>) -> bool {
        self.judge(subject).await == Judgement::Permitted
    }

    /// [`Self::permits`] with the reason spelled out: a refusal is either a chat (final)
    /// or a failure to classify (the local store could not answer; ask again later).
    pub async fn judge(&self, subject: Subject<'_>) -> Judgement {
        self.judge_detail(subject).await.0
    }

    /// [`Self::judge`], plus whether the subject is a chat (or under one) that is
    /// admitted to the wire and therefore must be filed into the member's private
    /// collection on its first push.
    pub async fn judge_detail(&self, subject: Subject<'_>) -> (Judgement, bool) {
        let on = self.allows_chats();
        match subject {
            Subject::Node { id, node_type } => {
                let id = bare(id);
                let verdict = self.classify(id, node_type).await;
                self.verdict_to_judgement(verdict, id, on)
            }
            Subject::Id(id) => {
                let id = bare(id);
                let verdict = self.classify(id, None).await;
                self.verdict_to_judgement(verdict, id, on)
            }
            Subject::Edge { from, to } => {
                // Both ends are judged: a chat at either end is final even when the
                // other end could not be classified.
                let (from, to) = (bare(from), bare(to));
                let a = self.classify(from, None).await;
                let b = self.classify(to, None).await;
                let ja = self.verdict_to_judgement(a, from, on);
                let jb = self.verdict_to_judgement(b, to, on);
                if ja.0 == Judgement::Chat || jb.0 == Judgement::Chat {
                    (Judgement::Chat, false)
                } else if ja.0 == Judgement::CouldNotClassify || jb.0 == Judgement::CouldNotClassify
                {
                    (Judgement::CouldNotClassify, false)
                } else if (ja.1 || jb.1) && !self.edge_stays_in_the_chat(from, to, ja.1, jb.1) {
                    // An admitted chat's edge may only lead into the member's private
                    // collection or to another part of the same chat: anything else
                    // (a membership of a shared collection, a has_child under a shared
                    // page, a mention of a note) would show the chat to other members.
                    (Judgement::Chat, false)
                } else {
                    (Judgement::Permitted, ja.1 || jb.1)
                }
            }
        }
    }

    /// May an edge with an admitted-chat end cross? `a_admitted` / `b_admitted` say which
    /// ends are admitted chats (or under one). Yes when both ends are (an edge inside
    /// the chat: root to message), or when the other end is the member's private
    /// collection (the chat's filing).
    fn edge_stays_in_the_chat(
        &self,
        from: &str,
        to: &str,
        a_admitted: bool,
        b_admitted: bool,
    ) -> bool {
        if a_admitted && b_admitted {
            return true;
        }
        match self.setting.private_collection() {
            Some(c) => from == c || to == c,
            None => false,
        }
    }

    /// One id's verdict as a judgement. With chat sync off a chat is final; with it on a
    /// chat passes only if this database created it and the private collection is known.
    fn verdict_to_judgement(&self, verdict: Verdict, id: &str, on: bool) -> (Judgement, bool) {
        match verdict {
            Verdict::Clear => (Judgement::Permitted, false),
            Verdict::Unknown => (Judgement::CouldNotClassify, false),
            Verdict::Chat => {
                if on
                    && self.setting.is_created_here(id)
                    && self.setting.private_collection().is_some()
                {
                    (Judgement::Permitted, true)
                } else {
                    (Judgement::Chat, false)
                }
            }
        }
    }

    /// The id the member's private collection has (or will have) in the workspace.
    pub fn own_private_collection_id(&self) -> Option<String> {
        self.setting.own_collection()
    }

    /// The member's private collection, when known: where an admitted chat is filed.
    pub fn private_collection(&self) -> Option<String> {
        self.setting.private_collection()
    }

    /// The pull is about to apply a node of `node_type` while chat sync is on: if it is a
    /// chat-family row it is a chat that came from the cloud.
    pub fn note_received_if_chat(&self, id: &str, node_type: &str) {
        if is_chat_family_type(node_type) {
            self.setting.record_received(id);
        }
    }

    /// Record `id` as created in this database when the gate has just classified it as a
    /// chat or something under one (no lookup), and report whether it was newly recorded. For
    /// the live event path, which judges the event first.
    pub fn note_created_here_if_chat(&self, id: &str) -> bool {
        let id = bare(id);
        self.knows(id) && self.setting.record_created_here(id)
    }

    /// Record a node as created in this database when it is a chat or sits under one. A
    /// store that cannot answer records nothing (a later connect-time sweep covers it).
    /// Called for local creations only; a node the pull applied is never recorded.
    pub async fn record_created_here(&self, id: &str, node_type: Option<&str>) {
        let id = bare(id);
        if self.classify(id, node_type).await == Verdict::Chat {
            self.setting.record_created_here(id);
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
            self.setting.insert_cloud_child(bare(child));
        }
    }

    /// The cloud files `child` under `parent`. When `child` was noted as a cloud child
    /// of a chat and `parent` is provably clear, the note ends: the node moved out.
    pub async fn release_child_of_clear_parent(&self, parent: &str, child: &str) {
        if self.allows_chats() || !self.setting.contains_cloud_child(bare(child)) {
            return;
        }
        if self.classify(bare(parent), None).await == Verdict::Clear {
            self.setting.remove_cloud_child(bare(child));
        }
    }

    /// Note `child` as filed under a chat by the cloud, for a caller that already
    /// knows the parent is a chat (the cold edge sweep).
    pub fn note_cloud_child_of_chat(&self, child: &str) {
        self.setting.insert_cloud_child(bare(child));
    }

    /// May `child`, a child of a parent already judged clear, cross? Such a child is
    /// held back only by its own type, so a pass over many siblings classifies the
    /// parent once instead of walking every child's ancestry again.
    pub fn permits_child_of_clear_parent(&self, child: &Node) -> bool {
        if is_chat_family_type(&child.node_type) {
            // The chat itself may be admitted, but its edge to this clear (shared)
            // parent never crosses: only the private collection holds an admitted chat.
            self.remember(&child.id);
            return false;
        }
        true
    }

    /// Is `node` an admitted chat (or under one): permitted to cross, and to be filed in
    /// the member's private collection?
    pub async fn admits_chat(&self, node: &Node) -> bool {
        let (j, in_private) = self
            .judge_detail(Subject::Node {
                id: &node.id,
                node_type: Some(&node.node_type),
            })
            .await;
        j == Judgement::Permitted && in_private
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
        if self.setting.contains_cloud_child(id) {
            return Verdict::Chat;
        }
        let was_known = self.knows(id);
        if node_type.is_some_and(is_chat_family_type) {
            self.remember(id);
            return Verdict::Chat;
        }
        let Some(local) = &self.local else {
            // By type only: a typeless id cannot be judged, and a typed non-chat is clear.
            return if was_known {
                Verdict::Chat
            } else {
                Verdict::Clear
            };
        };
        // The node's own type, when the caller did not bring it, or when the id was
        // pinned: a pinned id that still exists is judged live; only one that no longer
        // exists keeps the pin (a deleted chat).
        if node_type.is_none() || was_known {
            match local.node(id).await {
                Ok(Some(node)) => {
                    if is_chat_family_type(&node.node_type) {
                        self.remember(id);
                        return Verdict::Chat;
                    }
                }
                Ok(None) => {
                    return if was_known {
                        Verdict::Chat
                    } else {
                        // Not in the local store: nothing local to be a chat.
                        Verdict::Clear
                    };
                }
                Err(()) => {
                    return if was_known {
                        Verdict::Chat
                    } else {
                        Verdict::Unknown
                    };
                }
            }
        }
        // Walk up the `has_child` ancestry.
        let mut current = id.to_string();
        for _ in 0..MAX_ANCESTRY_DEPTH {
            match local.parent(&current).await {
                Ok(None) => {
                    if was_known {
                        self.setting.forget_known(id);
                    }
                    return Verdict::Clear;
                }
                Ok(Some(parent)) => {
                    if self.setting.contains_cloud_child(&parent.id)
                        || is_chat_family_type(&parent.node_type)
                    {
                        self.remember(id);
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

    /// Chat sync on is not enough: a chat crosses only when it was created in this
    /// database AND the member's private collection is known (ADR-085 §2, §5).
    #[tokio::test]
    async fn the_setting_on_admits_only_a_chat_created_here_with_a_private_collection() {
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::by_type_only().with_setting(setting.clone());
        let chat = Subject::Node {
            id: "c1",
            node_type: Some("ai-chat-pty"),
        };
        // Unread, then off: withheld.
        assert!(!gate.permits(chat).await);
        setting.set_read(Some(false));
        assert!(!gate.permits(chat).await);
        // On, but the chat was not created here (it came from the cloud): withheld, and
        // final, not a failure to classify.
        setting.set_read(Some(true));
        setting.set_private_collection(Some("coll-1"));
        assert_eq!(gate.judge(chat).await, Judgement::Chat);
        // Created here, but no private collection to file it into: withheld.
        gate.record_created_here("c1", Some("ai-chat-pty")).await;
        assert!(setting.is_created_here("c1"));
        setting.set_private_collection(None);
        assert!(!gate.permits(chat).await);
        // Created here and the collection is known: admitted, and it is to be filed
        // into the private collection.
        setting.set_private_collection(Some("coll-1"));
        assert_eq!(gate.judge_detail(chat).await, (Judgement::Permitted, true));
        assert_eq!(gate.private_collection().as_deref(), Some("coll-1"));
        // An ordinary node needs neither and is not filed privately.
        let note = Subject::Node {
            id: "n1",
            node_type: Some("text"),
        };
        assert_eq!(gate.judge_detail(note).await, (Judgement::Permitted, false));
        // Off again, or unreadable again: withheld.
        setting.set_read(Some(false));
        assert!(!gate.permits(chat).await);
        setting.set_read(Some(true));
        setting.set_unreadable();
        assert!(!gate.permits(chat).await);
    }

    /// An edge with a chat end crosses only when that chat is admitted; the other end
    /// may be an ordinary node (the private collection, a page).
    #[tokio::test]
    async fn an_edge_crosses_with_an_admitted_chat_and_not_with_a_foreign_one() {
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::by_type_only().with_setting(setting.clone());
        setting.set_read(Some(true));
        setting.set_private_collection(Some("coll-1"));
        gate.record_created_here("mine", Some("ai-chat-native"))
            .await;
        gate.note_chat("theirs"); // seen as a chat, never created here
        let edge = |from, to| Subject::Edge { from, to };
        assert!(gate.permits(edge("mine", "coll-1")).await);
        assert!(gate.permits(edge("coll-1", "mine")).await);
        // An admitted chat under a shared page, or filed anywhere but the private
        // collection, would show the chat to the other members.
        assert!(!gate.permits(edge("page-1", "mine")).await);
        assert!(!gate.permits(edge("mine", "page-1")).await);
        assert!(!gate.permits(edge("mine", "coll-2")).await);
        assert!(!gate.permits(edge("page-1", "theirs")).await);
        assert!(!gate.permits(edge("mine", "theirs")).await);
        assert!(gate.permits(edge("page-1", "page-2")).await);
    }

    /// The child-of-a-clear-parent shortcut (migration, edge passes) applies the same
    /// admission to a chat-typed child.
    #[tokio::test]
    async fn a_chat_typed_child_of_a_clear_parent_needs_admission_too() {
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::by_type_only().with_setting(setting.clone());
        let chat = Node::new(
            "ai-chat-native".to_string(),
            "a chat".to_string(),
            serde_json::json!({}),
        );
        let note = Node::new(
            "text".to_string(),
            "a note".to_string(),
            serde_json::json!({}),
        );
        assert!(gate.permits_child_of_clear_parent(&note));
        assert!(!gate.permits_child_of_clear_parent(&chat));
        setting.set_read(Some(true));
        setting.record_created_here(&chat.id);
        setting.set_private_collection(Some("coll-1"));
        assert!(
            !gate.permits_child_of_clear_parent(&chat),
            "an admitted chat's edge to a clear parent never crosses"
        );
        assert!(gate.permits_child_of_clear_parent(&note));
    }

    /// A chat the pull applied is never recorded as created here, before or after an
    /// unbind; a chat this database created stays its own when the pull reads it back.
    #[tokio::test]
    async fn a_received_chat_is_never_taken_for_one_created_here() {
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::by_type_only().with_setting(setting.clone());
        gate.note_received_if_chat("theirs", "ai-chat-native");
        gate.note_received_if_chat("note", "text");
        assert!(setting.is_received("theirs"));
        assert!(!setting.is_received("note"), "only chat-family rows");
        assert!(!setting.record_created_here("theirs"));
        assert!(!setting.is_created_here("theirs"));
        // The unbind forgets what was created here, not what was received.
        setting.record_created_here("mine");
        setting.clear_known();
        assert!(setting.is_received("theirs"));
        // Our own upload read back by the switch-on fetch stays ours.
        setting.record_created_here("mine");
        gate.note_received_if_chat("mine", "ai-chat-native");
        assert!(setting.is_created_here("mine"));
        assert!(!setting.is_received("mine"));
    }

    /// The live event path records a creation after it has classified the node, and only
    /// what the gate saw to be a chat.
    #[tokio::test]
    async fn only_a_node_the_gate_saw_to_be_a_chat_is_recorded_as_created_here() {
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::by_type_only().with_setting(setting.clone());
        // Not yet classified: nothing to record.
        gate.note_created_here_if_chat("c1");
        assert!(!setting.is_created_here("c1"));
        let _ = gate
            .permits(Subject::Node {
                id: "c1",
                node_type: Some("ai-chat-native"),
            })
            .await;
        let _ = gate
            .permits(Subject::Node {
                id: "n1",
                node_type: Some("text"),
            })
            .await;
        gate.note_created_here_if_chat("c1");
        gate.note_created_here_if_chat("n1");
        assert!(setting.is_created_here("c1"));
        assert!(!setting.is_created_here("n1"));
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

    /// Turning the setting on opens the part of the graph this database created (and only
    /// that part); turning it off closes it again.
    #[tokio::test]
    async fn the_same_graph_opens_and_closes_with_the_setting() {
        let (_dir, ns) = graph().await;
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::new(setting.clone(), ns);
        assert!(!gate.permits(Subject::Id(CHAT_SUBNOTE)).await);
        setting.set_read(Some(true));
        setting.set_private_collection(Some("coll-1"));
        // On, but nothing was created here: still closed.
        assert!(!gate.permits(Subject::Id(CHAT_SUBNOTE)).await);
        assert!(!gate.permits(Subject::Id(CHAT)).await);
        // The chat and what is under it were created here.
        for id in [CHAT, MSG, CHAT_NOTE, CHAT_SUBNOTE] {
            gate.record_created_here(id, None).await;
        }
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
        // Even with chat sync on, a node the store cannot classify does not cross.
        let on = ChatSyncSetting::unknown();
        on.set_read(Some(true));
        on.set_private_collection(Some("coll-1"));
        assert!(
            !ChatGate::with_unreadable_store(on)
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
        assert_eq!(ids.known, ["a", "b"], "bare ids, sorted");
        gate.note_chat("c"); // noted while the save of v1 was in flight
        setting.mark_known_saved(v1);
        let (_, ids) = setting
            .known_snapshot_if_changed()
            .expect("the late id is still owed");
        assert_eq!(ids.known, ["a", "b", "c"]);
        let fresh = ChatSyncSetting::unknown();
        fresh.load_ids(ids);
        assert!(
            fresh.known_snapshot_if_changed().is_none(),
            "a load is not a change"
        );
        assert!(ChatGate::by_type_only().with_setting(fresh).knows_chat("c"));
    }

    /// A node moved out of a chat is clear again, and so is its subtree: the live
    /// check wins over the remembered id for a node that still exists, and the stale
    /// note is dropped.
    #[tokio::test]
    async fn a_node_moved_out_of_a_chat_is_clear_again_with_its_subtree() {
        let (_dir, ns) = graph().await;
        let setting = ChatSyncSetting::unknown();
        let gate = ChatGate::new(setting.clone(), ns.clone());
        assert!(!gate.permits(Subject::Id(CHAT_NOTE)).await);
        assert!(!gate.permits(Subject::Id(CHAT_SUBNOTE)).await);
        ns.move_node_unchecked(CHAT_NOTE, Some(PAGE), nodespace_core::InsertPosition::End)
            .await
            .expect("move");
        // The deeper node is judged first: its parent is the moved, pinned id.
        assert_eq!(
            gate.judge(Subject::Id(CHAT_SUBNOTE)).await,
            Judgement::Permitted
        );
        assert_eq!(
            gate.judge(Subject::Id(CHAT_NOTE)).await,
            Judgement::Permitted
        );
        assert!(!gate.knows_chat(CHAT_NOTE), "the stale note was dropped");
        // The chat itself, and a pinned id whose node is gone, stay held.
        assert!(!gate.permits(Subject::Id(CHAT)).await);
        ns.delete_node_unchecked(MSG).await.expect("delete");
        gate.note_chat(MSG);
        assert!(!gate.permits(Subject::Id(MSG)).await);
        assert_eq!(
            gate.judge(Subject::Node {
                id: MSG,
                node_type: Some("text"),
            })
            .await,
            Judgement::Chat,
            "a deleted pinned id stays held whatever type a caller claims"
        );
    }

    /// The note on a row the cloud files under a chat ends when the cloud files it
    /// under a clear parent, and only then.
    #[tokio::test]
    async fn a_cloud_child_is_released_by_a_clear_parent_only() {
        let (_dir, ns) = graph().await;
        let gate = ChatGate::new(ChatSyncSetting::unknown(), ns);
        let orphan = "dddddddd-0000-0000-0000-000000000001";
        gate.note_child_of_chat(CHAT, orphan).await;
        assert_eq!(gate.judge(Subject::Id(orphan)).await, Judgement::Chat);
        gate.release_child_of_clear_parent(CHAT, orphan).await;
        assert_eq!(gate.judge(Subject::Id(orphan)).await, Judgement::Chat);
        gate.release_child_of_clear_parent(PAGE, orphan).await;
        assert_eq!(gate.judge(Subject::Id(orphan)).await, Judgement::Permitted);
        assert!(!gate.knows_chat(orphan));
    }
}
