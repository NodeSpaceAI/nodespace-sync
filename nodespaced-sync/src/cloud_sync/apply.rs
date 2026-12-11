//! Pull-apply engine: writes decoded [`RemoteApply`] changes to the local DB.
//!
//! Owns the has_child sibling-order cache, the orphan-edge buffer, the
//! conflict-journal recording, and the LWW/stale-echo gate that decides
//! whether an incoming cloud upsert should actually be written locally.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use nodespace_core::services::node_service::extract_mentions;
use nodespace_core::{InsertPosition, NodeService, NodeServiceError, NodeUpdate};
use nodespace_sync::chat_policy::{is_chat_family_type, ChatGate, Subject};
use nodespace_sync::conflict_journal::{ConflictCause, ConflictJournal, SupersededEdit};
use nodespace_sync::pull::supabase::{synced_mark_version, ApplySupabase, RemoteApply};
use nodespace_sync::state::{HeldItem, PushedEdit, SyncStateManager, TypedEdge, TypedEdgeState};

use super::retained_text::RetainedTextReader;
use tokio::sync::{Mutex, Notify};
use tracing::{debug, error, info, warn};

/// Safety cap on the live orphan-edge buffer (see [`DaemonApply::pending_edges`]).
/// An edge whose endpoint node never arrives (e.g. the node is outside this user's
/// access, or was deleted) would otherwise sit buffered for the daemon's lifetime.
/// Bounded well above any realistic in-flight backlog; on overflow the oldest is
/// dropped with a warning rather than growing without limit.
pub(super) const MAX_PENDING_EDGES: usize = 50_000;

/// Safety cap on the unresolved-mention buffer (see [`PendingMentions`]), for the
/// same reason as [`MAX_PENDING_EDGES`]: a link to a note that never arrives (outside
/// this user's access, deleted) must not be remembered without limit. A link dropped
/// at the cap is still created by the next reconnect replay's mentions sweep or the
/// next content sync of its source.
const MAX_PENDING_MENTIONS: usize = 50_000;

/// Links from a note to a note that had not landed yet, keyed by the missing target.
///
/// Mentions are re-derived from a note's content as it lands, and `create_mention`
/// needs both ends. A document whose link points at a later one (an import's documents
/// reach a device in the order the cloud stored them) therefore finds no target. The
/// link is remembered here and made when the target lands, so a device that follows
/// the live stream ends with the same links as the one that made them. In memory only:
/// after a restart the reconnect replay's mentions sweep covers the notes it replays.
#[derive(Default)]
struct PendingMentions {
    by_target: HashMap<String, HashSet<String>>,
    /// The same links keyed by source, so a source that no longer wants a link, or is
    /// gone, is forgotten without scanning every target.
    by_source: HashMap<String, HashSet<String>>,
    len: usize,
    /// Links by arrival order (oldest first), so eviction at the cap is deterministic.
    order: BTreeMap<u64, (String, String)>,
    /// Arrival number of each link, keyed by (target, source).
    seq_of: HashMap<(String, String), u64>,
    next_seq: u64,
    /// Set while the buffer sits at its cap, so the warning is logged once per fill.
    warned_full: bool,
}

impl PendingMentions {
    fn remove_link(&mut self, target: &str, source: &str) {
        if let Some(sources) = self.by_target.get_mut(target) {
            if sources.remove(source) {
                self.len -= 1;
                if let Some(seq) = self
                    .seq_of
                    .remove(&(target.to_string(), source.to_string()))
                {
                    self.order.remove(&seq);
                }
            }
            if sources.is_empty() {
                self.by_target.remove(target);
            }
        }
        if let Some(targets) = self.by_source.get_mut(source) {
            targets.remove(target);
            if targets.is_empty() {
                self.by_source.remove(source);
            }
        }
        if self.len < MAX_PENDING_MENTIONS {
            self.warned_full = false;
        }
    }

    fn add(&mut self, target: &str, source: &str) {
        if self
            .by_target
            .get(target)
            .is_some_and(|sources| sources.contains(source))
        {
            return;
        }
        if self.len >= MAX_PENDING_MENTIONS {
            // Make room by dropping the oldest link: the newest event is the likeliest
            // to still matter, and a dropped link is still made by the next replay
            // sweep or content sync of its source.
            if let Some((t, s)) = self.order.values().next().cloned() {
                self.remove_link(&t, &s);
            }
            if !self.warned_full {
                self.warned_full = true;
                warn!(
                    cap = MAX_PENDING_MENTIONS,
                    "unresolved mention buffer full - older links to notes that have not landed are dropped"
                );
            }
        }
        self.by_target
            .entry(target.to_string())
            .or_default()
            .insert(source.to_string());
        self.by_source
            .entry(source.to_string())
            .or_default()
            .insert(target.to_string());
        let seq = self.next_seq;
        self.next_seq += 1;
        self.order
            .insert(seq, (target.to_string(), source.to_string()));
        self.seq_of
            .insert((target.to_string(), source.to_string()), seq);
        self.len += 1;
    }

    /// Everything waiting for these targets, each source once; the links leave the buffer.
    fn take_all<'a>(&mut self, targets: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        let mut out: HashSet<String> = HashSet::new();
        for target in targets {
            let Some(sources) = self.by_target.get(target).cloned() else {
                continue;
            };
            for source in sources {
                self.remove_link(target, &source);
                out.insert(source);
            }
        }
        out.into_iter().collect()
    }

    #[cfg(test)]
    fn take(&mut self, target: &str) -> Vec<String> {
        self.take_all([target])
    }

    /// The source waits for exactly `targets` from now on: any other link it had is
    /// forgotten.
    fn set_for_source(&mut self, source: &str, targets: &[String]) {
        let current: Vec<String> = self
            .by_source
            .get(source)
            .map(|t| t.iter().cloned().collect())
            .unwrap_or_default();
        for t in current {
            if !targets.contains(&t) {
                self.remove_link(&t, source);
            }
        }
        for t in targets {
            self.add(t, source);
        }
    }

    fn forget_source(&mut self, source: &str) {
        self.set_for_source(source, &[]);
    }
}

/// Most cloud sibling orders one generation of [`OrderMap`] holds. The map keeps at
/// most two generations, so at most twice this many entries (about 150 B each, so
/// roughly 15 MB) for the whole session, however many edges catch-up sweeps see.
const ORDER_GENERATION_CAP: usize = 50_000;

/// The cloud order of each `(parent, child)` edge seen this session, bounded: two
/// generations, the recent one and the one before. A lookup that hits the older
/// generation moves the entry to the recent one, so what is still being read or
/// written stays; when the recent generation is full the older one is dropped.
///
/// Losing an entry costs placement, never an edge: the order is only a hint for placing
/// an edge among its siblings. Without it an arriving edge is placed as `Uncertain`
/// (appended after the last sibling) and an edge already in place is left where it is;
/// the next upsert of the edge brings the order back. An edge waiting for its node
/// carries its own order (see `PendingEdge`), so eviction cannot misplace it.
#[derive(Default)]
struct OrderMap {
    recent: HashMap<(String, String), f64>,
    older: HashMap<(String, String), f64>,
    cap: Option<usize>,
}

impl OrderMap {
    fn cap(&self) -> usize {
        self.cap.unwrap_or(ORDER_GENERATION_CAP)
    }

    fn insert(&mut self, key: (String, String), order: f64) {
        if !self.recent.contains_key(&key) && self.recent.len() >= self.cap() {
            self.older = std::mem::take(&mut self.recent);
        }
        self.older.remove(&key);
        self.recent.insert(key, order);
    }

    fn get(&mut self, key: &(String, String)) -> Option<f64> {
        if let Some(o) = self.recent.get(key) {
            return Some(*o);
        }
        let o = self.older.remove(key)?;
        self.insert(key.clone(), o);
        Some(o)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.recent.len() + self.older.len()
    }
}

/// Apply-side cache for has_child edges seen on pull.
///
/// Production builds one through [`EdgeCache::persistent`] only: the cache then keeps
/// the durable sync-state handle that the apply paths write through (the edge
/// endpoints, the pushed-edit records, and the record of synced ids a note the pull
/// removed must leave: [`forget_synced_of_removed`]). A cache with no durable handle
/// exists in tests only (`EdgeCache::default()` is `cfg(test)`), so no production path
/// can silently skip those writes.
pub struct EdgeCache {
    /// Cloud `order` (fractional sibling index) keyed by `(parent, child)` (S2).
    /// Local edge orders are assigned independently by the fractional calculator,
    /// so they don't equal the sender's floats — this remembers each child's
    /// authoritative cloud order so an arriving edge is placed *after* the local
    /// sibling whose cloud order is the greatest one below it, reproducing the
    /// sender's sibling order.
    order: OrderMap,
    /// Deterministic cloud edge `id` → `(parent, child)` (S4). Supabase
    /// Realtime delivers only the PK on DELETE (REPLICA IDENTITY FULL is not
    /// reflected in its payload), so a relationship DELETE can't carry endpoints —
    /// this resolves the id (recorded on every upsert) back to them.
    ///
    /// In-memory mirror of [`Self::durable`]'s table when this is a persistent
    /// instance (see [`Self::persistent`]) — reads never need to touch the
    /// durable store, only writes do.
    endpoints: HashMap<String, (String, String)>,
    /// Durable backing for `endpoints`, so a process restart doesn't lose a
    /// mapping learned in a previous session. `None` for an ephemeral instance
    /// (tests) — for those, losing `endpoints` on drop was always fine.
    durable: Option<Arc<Mutex<SyncStateManager>>>,
    /// The AI-chat policy the pull applies (ADR-085 §3): a cloud change that touches
    /// a chat, anything under one, or an edge with such an end is settled without
    /// effect. Carried here because every apply path already receives this cache.
    /// A default cache judges by node type only and blocks chats.
    chat_gate: ChatGate,
    /// Mention links waiting for their target to land (see [`PendingMentions`]).
    pending_mentions: PendingMentions,
    /// Reads the cloud's retained text of a deleted note, for the Saved copy of an edit
    /// this device pushed. `None` (tests, a cache with no session): the copy keeps the
    /// text this device pushed.
    retained_text: Option<RetainedTextReader>,
    /// How many times in a row each typed edge (by id) could not be written because the local
    /// store failed with an error that says nothing about the edge. In memory: a restart starts
    /// the count again.
    typed_failures: HashMap<String, u32>,
}

/// An ephemeral cache with no durable handle, for tests. Judges chats by node type only.
#[cfg(test)]
impl Default for EdgeCache {
    fn default() -> Self {
        Self {
            order: OrderMap::default(),
            endpoints: HashMap::new(),
            durable: None,
            chat_gate: ChatGate::default(),
            pending_mentions: PendingMentions::default(),
            retained_text: None,
            typed_failures: HashMap::new(),
        }
    }
}

impl EdgeCache {
    /// This cache reading the cloud's retained text of deleted notes through `reader`.
    pub fn with_retained_text(mut self, reader: RetainedTextReader) -> Self {
        self.retained_text = Some(reader);
        self
    }

    /// This cache with the database's chat gate (its setting and local store).
    pub fn with_chat_gate(mut self, gate: ChatGate) -> Self {
        self.chat_gate = gate;
        self
    }

    /// Build a cache pre-seeded from `sync_state`'s durable
    /// `has_child_edge_endpoints` table, and wired to keep writing through to
    /// it. This is what makes `RelDeleteById` resolve an edge id this
    /// PROCESS never itself upserted — one pulled (live, reconnect replay, or
    /// the cold-sweep bulk path) in a session that has since restarted. A
    /// non-persistent cache (`EdgeCache::default()`) starts cold and forgets
    /// everything on drop: a peer that restarted after pulling an edge could
    /// then never resolve its later deletion, because Supabase Realtime's
    /// relationship DELETE payload carries only the edge's PK, not its
    /// endpoints, and the id is a one-way UUIDv5 hash — nothing but a
    /// previously-recorded mapping can invert it back to `(parent, child)`.
    pub async fn persistent(sync_state: &Arc<Mutex<SyncStateManager>>) -> Self {
        let endpoints = sync_state.lock().await.edge_endpoints_snapshot();
        Self {
            order: OrderMap::default(),
            endpoints,
            durable: Some(sync_state.clone()),
            chat_gate: ChatGate::by_type_only(),
            pending_mentions: PendingMentions::default(),
            retained_text: None,
            typed_failures: HashMap::new(),
        }
    }

    /// Cheap clone of the durable handle, if this is a persistent instance.
    /// Callers use this to update the durable table AFTER releasing this
    /// cache's own lock — never while holding it — so the two locks are never
    /// nested and can't deadlock against a caller that (elsewhere) takes them
    /// in the other order.
    fn durable_handle(&self) -> Option<Arc<Mutex<SyncStateManager>>> {
        self.durable.clone()
    }
}

/// A restarted process starts with an EMPTY in-memory cache. For an
/// [`EdgeCache::persistent`] instance this is not the whole story — it is
/// re-seeded from the durable `has_child_edge_endpoints` table, which every
/// upsert (live, reconnect replay, or cold-sweep) has been write-through
/// persisting to since it was first created. An `EdgeCache::default()`
/// instance (tests, and nowhere in production) has no such backing and
/// really does start cold every time.
pub type OrderCache = Arc<Mutex<EdgeCache>>;

/// What this device last synced of a node: the content both sides held and the
/// cloud's own version of that row (see `SyncStateManager::record_synced_content`).
#[derive(Debug, Clone)]
pub(super) struct SyncedBase {
    fingerprint: String,
    cloud_version: u64,
}

impl SyncedBase {
    /// Does `local` still hold exactly the content last synced? Then overwriting it with
    /// the cloud's row loses nothing the person typed, whatever the gate decides.
    ///
    /// A note whose only change is a `localOnly` property counts as unedited: the
    /// fingerprint is taken from the row as it would be pushed, which strips those
    /// properties (they never replicate), so changing one does not make the note differ
    /// from its base.
    fn is_held_by(&self, local: &nodespace_core::Node) -> bool {
        nodespace_sync::merge::same_content(
            &nodespace_sync::merge::fingerprint_of_node(local),
            &self.fingerprint,
        )
    }

    /// Should the local row yield to this incoming cloud row although the version /
    /// time gate would keep it? Yes when the cloud row is certainly a newer one than
    /// the content this device last synced (a higher cloud version of the same row,
    /// never a stale re-delivery) AND the local row still holds exactly that synced
    /// content: it carries no edit of the person's, only the bump of a move (core
    /// writes the node row for a move too), so keeping it would strand the device on
    /// text the cloud has already replaced, with nothing left to push it.
    fn yields_to(&self, local: &nodespace_core::Node, incoming: &nodespace_core::Node) -> bool {
        self.cloud_version > 0
            && incoming.version.max(0) as u64 > self.cloud_version
            && self.is_held_by(local)
            && !self.is_held_by(incoming)
    }
}

impl SyncedBase {
    /// A seeded root this device recorded at a member's bind (ADR-106) that still holds
    /// exactly that recorded content, while the workspace's row differs: the member has not
    /// edited it, so the workspace's copy replaces it whatever the version and time gate
    /// says (a database created a moment ago always has the later time, and a version tie
    /// would otherwise keep the member's own copy for good). Roots only; the body and the
    /// row's `_seed` stay.
    fn baseline_root_yields(
        &self,
        local: &nodespace_core::Node,
        incoming: &nodespace_core::Node,
    ) -> bool {
        nodespace_sync::built_in_policy::is_seed_root(local)
            && self.is_held_by(local)
            && !self.is_held_by(incoming)
    }

    /// Is the incoming cloud row still the content last synced (a move or a version
    /// bump moved its version and time, not its text or properties) while the local
    /// row carries an edit of the person's? Then the cloud row has no content to
    /// give and applying it would only replace the edit with the old text: the
    /// local row keeps its content, and the push sweep's three-way merge sends it.
    fn local_edit_survives(
        &self,
        local: &nodespace_core::Node,
        incoming: &nodespace_core::Node,
    ) -> bool {
        self.is_held_by(incoming) && !self.is_held_by(local)
    }
}

fn synced_base_of_state(state: &SyncStateManager, id: &str) -> Option<SyncedBase> {
    let entry = state.get_node_state(id)?;
    Some(SyncedBase {
        fingerprint: entry.synced_content.clone()?,
        cloud_version: entry.synced_cloud_version,
    })
}

/// The bases of `ids`, read from the durable sync state behind `order_cache` (none
/// for a cache without one: nothing yields then, the gate decides alone).
async fn synced_bases_of(order_cache: &OrderCache, ids: &[String]) -> HashMap<String, SyncedBase> {
    // Clone the handle out of the cache lock and drop it before locking the state:
    // the two locks are never nested (see `EdgeCache::durable_handle`).
    let durable = order_cache.lock().await.durable_handle();
    let Some(state) = durable else {
        return HashMap::new();
    };
    let state = state.lock().await;
    ids.iter()
        .filter_map(|id| synced_base_of_state(&state, id).map(|b| (id.clone(), b)))
        .collect()
}

/// What a soft delete (tombstone) says about the cloud row it deleted: the row's version
/// and the fingerprint of its text. The delete itself never bumps the version.
#[derive(Debug, Clone)]
pub(super) struct Tombstone {
    pub version: i64,
    pub fingerprint: String,
}

impl Tombstone {
    pub(super) fn of(node: &nodespace_sync::pull::supabase::SupabaseNode) -> Self {
        Self {
            version: node.version,
            fingerprint: nodespace_sync::merge::fingerprint_of_cloud_columns(
                &node.node_type,
                &node.content,
                &node.properties,
                &node.lifecycle_status,
            ),
        }
    }
}

/// Is this device's pushed edit (see [`PushedEdit`]) to be saved as a copy because a
/// remote delete is about to take its note away?
///
/// THE RULE (#793). The device that pushed an edit cannot see whether the device that
/// deleted the note had received it: a tombstone is written without bumping the row's
/// version and carries nothing of what the deleter had seen, so no comparison of
/// versions can prove an edit unseen (the deleting device itself can, from the row its
/// delete returns: #811). What this device can say is that the delete removed exactly
/// the text it pushed, and that nothing newer reached it:
///
/// * the record exists (this device pushed an edit to a note it had synced, and no
///   later landing of other text or a local delete of the note dropped it: see
///   `SyncStateManager::record_pushed_edit`);
/// * it was not already saved by an earlier attempt of this same delete;
/// * a tombstone row that carries a LATER version with DIFFERENT text (the text alone:
///   a property or lifecycle change does not count) means another
///   device edited after this one pushed, so the text this device pushed was
///   superseded by an edit that was made knowing it; that is not saved. A later
///   version with the same text is a peer's move and does not count.
///
/// Limit: when the deleting device had in fact received the edit and deleted the note on
/// purpose, the copy is still made (the cloud cannot tell yet). A delete this device
/// performed never reaches this rule (its record is dropped when the note is deleted
/// here, and its echo finds no local note), and a note this device only synced, never
/// edited and pushed, has no record. The copy is made only for a note this device holds
/// exactly as synced: a note it has edited since gets the ordinary `delete_wins` copy of
/// its newer text.
pub(super) fn pushed_edit_to_save(edit: &PushedEdit, tombstone: Option<&Tombstone>) -> bool {
    if edit.saved {
        return false;
    }
    match tombstone {
        Some(t) => {
            t.version <= edit.cloud_version as i64
                || nodespace_sync::merge::same_text(&t.fingerprint, &edit.fingerprint)
        }
        None => true,
    }
}

/// The journal record that saves this device's pushed text of a note a remote delete is
/// about to remove.
///
/// `cloud_text` is the text the cloud retained for the deleted note, when it has one:
/// that is what the delete took, so it is the copy's text. Without it the copy is the
/// text this device pushed. One copy per note either way.
fn pushed_edit_copy(
    edit: &PushedEdit,
    cloud_text: Option<&str>,
    winning_version: Option<i64>,
    winning_modified_at: Option<DateTime<Utc>>,
) -> SupersededEdit {
    let text = cloud_text.unwrap_or(&edit.content).to_string();
    SupersededEdit::new(edit.node_id.clone(), ConflictCause::PushedEditLost)
        .losing(Some(text), None, Some(edit.pushed_at))
        .winning(winning_version, winning_modified_at)
        .base(Some(edit.cloud_version as i64))
}

/// The pushed-edit records of `ids`, read from the durable sync state behind
/// `order_cache` (none for a cache without one).
async fn pushed_edits_of(order_cache: &OrderCache, ids: &[String]) -> HashMap<String, PushedEdit> {
    let durable = order_cache.lock().await.durable_handle();
    let Some(state) = durable else {
        return HashMap::new();
    };
    let state = state.lock().await;
    state.pushed_edits_of(ids)
}

/// The cloud's retained text of the deleted notes `ids` (see [`RetainedTextReader`]);
/// empty when this cache has no reader or the cloud has nothing. Never waits on the
/// cache's lock while the request runs.
async fn retained_text_of(order_cache: &OrderCache, ids: &[String]) -> HashMap<String, String> {
    retained_text_within(order_cache, ids, None).await
}

async fn retained_text_within(
    order_cache: &OrderCache,
    ids: &[String],
    timeout: Option<std::time::Duration>,
) -> HashMap<String, String> {
    if ids.is_empty() {
        return HashMap::new();
    }
    let reader = order_cache.lock().await.retained_text.clone();
    match reader {
        Some(reader) => reader.read_within(ids, timeout).await,
        None => HashMap::new(),
    }
}

/// [`retained_text_of`] for one note whose delete waits on the answer (the per-row apply):
/// the call is cut at the reader's single-call timeout, so a slow cloud cannot hold the
/// delete up.
async fn retained_text_of_single_note(
    order_cache: &OrderCache,
    id: &str,
) -> HashMap<String, String> {
    let reader = order_cache.lock().await.retained_text.clone();
    match reader {
        Some(reader) => {
            reader
                .read_within(&[id.to_string()], Some(reader.single_call_timeout()))
                .await
        }
        None => HashMap::new(),
    }
}

async fn mark_pushed_edits_saved(order_cache: &OrderCache, ids: &[String]) {
    if ids.is_empty() {
        return;
    }
    let durable = order_cache.lock().await.durable_handle();
    if let Some(state) = durable {
        state.lock().await.mark_pushed_edits_saved(ids);
    }
}

/// The pull took these notes away here (a cloud delete, a lost collection): their absence
/// is not a delete this device owes, so they leave the record the lost-delete recovery
/// reads. Called with the ids a drop reports it deleted, on every outcome.
pub(super) async fn forget_synced_of_removed(order_cache: &OrderCache, ids: &[String]) {
    if ids.is_empty() {
        return;
    }
    let durable = order_cache.lock().await.durable_handle();
    if let Some(state) = durable {
        state.lock().await.forget_synced_ids(ids.iter());
    }
}

/// A delete took these notes: their pushed-edit records are done with (saved, or not
/// to be saved). Only a note that is really gone locally loses its record: a note kept
/// by a held cascade, or moved out of the subtree, may still be deleted later.
async fn forget_pushed_edits_of_dropped(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    ids: impl IntoIterator<Item = String>,
) {
    let durable = order_cache.lock().await.durable_handle();
    let Some(state) = durable else {
        return;
    };
    // The notes of this delete, and every note whose copy an earlier attempt of a held
    // delete already wrote (`saved`): on the retry those were deleted by the first
    // attempt and are no longer in the subtree, but their records are done with.
    let mut candidates: Vec<String> = ids.into_iter().collect();
    {
        let st = state.lock().await;
        candidates.extend(st.saved_pushed_edit_ids());
        candidates.retain(|id| st.has_pushed_edit(id));
    }
    candidates.sort();
    candidates.dedup();
    let mut gone = Vec::new();
    for id in candidates {
        if matches!(ns.get_node(&id).await, Ok(None)) {
            gone.push(id);
        }
    }
    if !gone.is_empty() {
        state.lock().await.forget_pushed_edits(&gone);
    }
}

/// Save this device's pushed text of `existing`, a root a tombstone is about to delete
/// that this device holds exactly as synced (nothing of it would otherwise be recorded),
/// when [`pushed_edit_to_save`] says so. `false` only when a copy was due and could not
/// be written: the delete must not go ahead then.
async fn save_pushed_edit_of_root(
    order_cache: &OrderCache,
    existing: &nodespace_core::Node,
    tombstone: Option<&Tombstone>,
    winning_modified_at: Option<DateTime<Utc>>,
) -> bool {
    let id = existing.id.clone();
    let edits = pushed_edits_of(order_cache, std::slice::from_ref(&id)).await;
    let Some(edit) = edits.get(&id) else {
        return true;
    };
    if !pushed_edit_to_save(edit, tombstone) {
        return true;
    }
    let cloud = retained_text_of_single_note(order_cache, &id).await;
    let saved = record_superseded_edit(pushed_edit_copy(
        edit,
        cloud.get(&id).map(String::as_str),
        tombstone.map(|t| t.version),
        winning_modified_at,
    ));
    if saved {
        mark_pushed_edits_saved(order_cache, std::slice::from_ref(&id)).await;
    }
    saved
}

/// Record a has_child edge's cloud id → `(parent, child)` endpoints in
/// `order_cache` (this session) and, if it is a persistent instance, the
/// durable table (survives a restart) — see [`EdgeCache::persistent`].
async fn cache_edge_endpoint(order_cache: &OrderCache, id: &str, parent: &str, child: &str) {
    let durable = {
        let mut cache = order_cache.lock().await;
        cache
            .endpoints
            .insert(id.to_owned(), (parent.to_owned(), child.to_owned()));
        cache.durable_handle()
    };
    if let Some(sync_state) = durable {
        sync_state
            .lock()
            .await
            .record_edge_endpoints(id, parent, child);
    }
}

/// Is a delete of this `member_of` edge still owed to the cloud? A removal made here
/// that has not been sent yet must not be undone by a pull of the same edge (a
/// reconnect replay that starts over re-delivers it): the pull skips it, and the
/// delete settles the question. Only a persistent cache knows; a default one has none.
async fn member_removal_owed(order_cache: &OrderCache, collection: &str, member: &str) -> bool {
    let durable = order_cache.lock().await.durable_handle();
    match durable {
        Some(state) => state
            .lock()
            .await
            .has_pending_member_removal(collection, member),
        None => false,
    }
}

/// Resolve a has_child edge's cloud id to its `(parent, child)` endpoints, if
/// this cache (this session, or — for a persistent instance — a prior one)
/// has ever recorded an upsert for it.
async fn resolve_edge_endpoint(order_cache: &OrderCache, id: &str) -> Option<(String, String)> {
    order_cache.lock().await.endpoints.get(id).cloned()
}

/// Forget a has_child edge's cached endpoints once it has actually been
/// detached locally, so the durable table stays bounded to edges that
/// currently exist rather than growing for the tenant's lifetime.
async fn forget_edge_endpoint(order_cache: &OrderCache, id: &str) {
    let durable = {
        let mut cache = order_cache.lock().await;
        cache.endpoints.remove(id);
        cache.durable_handle()
    };
    if let Some(sync_state) = durable {
        sync_state.lock().await.forget_edge_endpoints(id);
    }
}

/// An edge buffered because one of its endpoint nodes hadn't landed locally yet.
/// The `nodes` and `relationships` streams are independent (and a cold sweep can
/// see an edge whose endpoint is still trickling in), so an edge can beat its
/// node. Buffered here and re-applied by [`drain_pending_edges`] when a referenced
/// node arrives, rather than dropped — a dropped edge leaves a child orphaned under
/// its parent, or a member invisible in its collection, until the source is edited
/// again.
#[derive(Clone)]
pub enum PendingEdge {
    /// `child` attaches under `parent`, placed by the cloud sibling `order` the edge
    /// carried (`None` for a legacy edge without one). Kept here, not only in the order
    /// cache, which is bounded: an entry evicted while the edge waits would otherwise
    /// append it after its siblings.
    ///
    /// `edge_at` is how old the cloud's edge is (see `SupabaseRelationship::edge_time`),
    /// kept for the check against a move made here once the edge applies.
    HasChild {
        child: String,
        parent: String,
        edge_at: Option<DateTime<Utc>>,
        order: Option<f64>,
        /// The edge names the device that wrote it, so its `order` is the value stored
        /// there and is stored here as it is (see `apply_has_child`).
        exact: bool,
    },
    /// `member` joins `collection` (collection membership).
    MemberOf { member: String, collection: String },
    /// An edge of any other kind (see `nodespace_sync::typed_edges`): `in_node` is the source,
    /// `out_node` the target, `properties` what the edge carries. The kind's own endpoints are
    /// not the parent and child of the structural kinds, so it is told apart by `kind`.
    Typed {
        in_node: String,
        out_node: String,
        kind: String,
        properties: serde_json::Value,
        /// The workspace row's `sync_seq`, the order that settles a one-valued relationship.
        seq: i64,
    },
}

impl PendingEdge {
    /// Whether either endpoint of this edge is among `landed` — i.e. a just-landed
    /// node makes the edge worth retrying.
    fn references(&self, landed: &HashSet<String>) -> bool {
        match self {
            PendingEdge::HasChild { child, parent, .. } => {
                landed.contains(child) || landed.contains(parent)
            }
            PendingEdge::MemberOf { member, collection } => {
                landed.contains(member) || landed.contains(collection)
            }
            PendingEdge::Typed {
                in_node, out_node, ..
            } => landed.contains(in_node) || landed.contains(out_node),
        }
    }

    /// The link this edge is, whatever its sibling order or age: two entries with the
    /// same key are the same link between the same two nodes.
    fn link_key(&self) -> (&str, &str, &str) {
        match self {
            PendingEdge::HasChild { child, parent, .. } => ("has_child", parent, child),
            PendingEdge::MemberOf { member, collection } => ("member_of", collection, member),
            PendingEdge::Typed {
                in_node,
                out_node,
                kind,
                ..
            } => (kind, in_node, out_node),
        }
    }
}

/// A buffered link: `(relationship type, parent / collection / source, child / member / target)`.
pub(super) type EdgeLink = (String, String, String);

/// The link a pulled `has_child` or `member_of` edge row would be buffered as, matching
/// [`PendingEdge::link_key`] (the cloud stores both as `in_node` = parent or collection,
/// `out_node` = child or member).
pub(super) fn link_of(change: &RemoteApply) -> Option<EdgeLink> {
    match change {
        RemoteApply::RelUpsert { rel }
            if rel.relationship_type == "has_child"
                || rel.relationship_type == "member_of"
                || nodespace_sync::typed_edges::is_typed_edge(
                    &rel.in_node,
                    &rel.out_node,
                    &rel.relationship_type,
                ) =>
        {
            Some((
                rel.relationship_type.clone(),
                rel.in_node.clone(),
                rel.out_node.clone(),
            ))
        }
        _ => None,
    }
}

/// The link of every buffered edge (see [`link_of`]).
pub(super) async fn buffered_links(pending_edges: &Arc<Mutex<PendingEdges>>) -> HashSet<EdgeLink> {
    pending_edges
        .lock()
        .await
        .iter()
        .map(|e| {
            let (kind, from, to) = e.link_key();
            (kind.to_string(), from.to_string(), to.to_string())
        })
        .collect()
}

/// Every node the buffered edges name, each once: the nodes a catch-up can fetch to
/// let the edges apply.
pub(super) async fn buffered_edge_endpoints(
    pending_edges: &Arc<Mutex<PendingEdges>>,
) -> Vec<String> {
    let buf = pending_edges.lock().await;
    let mut seen = HashSet::new();
    let mut ids = Vec::new();
    for edge in buf.iter() {
        let (a, b) = match edge {
            PendingEdge::HasChild { child, parent, .. } => (child, parent),
            PendingEdge::MemberOf { member, collection } => (member, collection),
            PendingEdge::Typed {
                in_node, out_node, ..
            } => (in_node, out_node),
        };
        for id in [a, b] {
            if seen.insert(id.clone()) {
                ids.push(id.clone());
            }
        }
    }
    ids
}

/// Drop every buffered edge that names one of `gone`: nodes the cloud holds as deleted,
/// so the edge can never attach (a delete wins over a concurrent edit). Reports how many
/// were dropped. Not a loss at the cap: the buffer's dropped count is left alone.
pub(super) async fn settle_buffered_edges_naming(
    pending_edges: &Arc<Mutex<PendingEdges>>,
    gone: &HashSet<String>,
) -> usize {
    if gone.is_empty() {
        return 0;
    }
    let mut buf = pending_edges.lock().await;
    let before = buf.len();
    buf.retain(|held| !held.references(gone));
    before - buf.len()
}

/// The workspace deleted the edge `edge_id`: forget it if it is kept waiting (see the sync
/// state's `waiting_edges`), and drop its buffered link, so it never applies. The id names
/// the link through the kept record, so this works for every kind, whether or not the
/// edge's endpoints were ever recorded here.
async fn forget_waiting_edge_deleted(
    order_cache: &OrderCache,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    edge_id: &str,
) {
    let durable = order_cache.lock().await.durable_handle();
    let Some(sync_state) = durable else {
        return;
    };
    let kept = sync_state.lock().await.waiting_edge(edge_id);
    if let Some(w) = kept {
        purge_buffered_link(
            pending_edges,
            (w.rel_type.as_str(), w.in_node.as_str(), w.out_node.as_str()),
        )
        .await;
        sync_state.lock().await.forget_waiting_edges(&[w.edge_id]);
    }
}

/// Drop the buffered edge for `link`, if any: the cloud has since deleted that edge, so
/// the landing of its missing endpoint must not create it. Reports whether one was held.
pub(super) async fn purge_buffered_link(
    pending_edges: &Arc<Mutex<PendingEdges>>,
    link: (&str, &str, &str),
) -> bool {
    let mut buf = pending_edges.lock().await;
    let before = buf.len();
    buf.retain(|held| held.link_key() != link);
    buf.len() != before
}

/// Drop every buffered `member_of` edge whose deterministic cloud id is `edge_id`: a
/// delete that carries only the edge id names a buffered edge by this id, which no cache
/// of applied edges holds because the edge never applied.
async fn purge_buffered_member_of_by_id(pending_edges: &Arc<Mutex<PendingEdges>>, edge_id: &str) {
    pending_edges.lock().await.retain(|held| match held {
        PendingEdge::MemberOf { member, collection } => {
            nodespace_sync::push::postgrest::member_of_edge_id(collection, member) != edge_id
        }
        PendingEdge::HasChild { .. } | PendingEdge::Typed { .. } => true,
    });
}

/// The buffer of edges waiting for their nodes, with how many it has dropped at the
/// cap. The count lives with the buffer, under its mutex, so a catch-up can tell
/// whether an edge it held back may have been dropped rather than attached, without
/// another buffer's drops (or another test's) being able to change the answer.
/// Derefs to the plain list.
#[derive(Default)]
pub struct PendingEdges {
    edges: Vec<PendingEdge>,
    dropped: u64,
    drop_report: DropReport,
}

impl PendingEdges {
    /// Edges dropped from this buffer at the cap, ever.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }
}

impl std::ops::Deref for PendingEdges {
    type Target = Vec<PendingEdge>;
    fn deref(&self) -> &Vec<PendingEdge> {
        &self.edges
    }
}

impl std::ops::DerefMut for PendingEdges {
    fn deref_mut(&mut self) -> &mut Vec<PendingEdge> {
        &mut self.edges
    }
}

/// How many dropped links a drop summary names; the rest are only counted.
const DROP_SAMPLE: usize = 5;

/// The shortest time between two drop summaries from one-edge calls.
const DROP_REPORT_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

/// What an overflowing buffer has dropped and not yet reported: a cold sweep that
/// overflows the cap drops edge after edge, and one warning line each would bury the
/// log. Drops are counted and a bounded sample of the links is kept, and a summary
/// (count plus sample) is given instead; the first drop is reported at once.
#[derive(Default)]
struct DropReport {
    unreported: u64,
    sample: Vec<String>,
    last: Option<std::time::Instant>,
}

impl DropReport {
    /// Count `gone`. Returns the summary to log when one is due: always when `force`,
    /// otherwise for the first drop and then at most once per [`DROP_REPORT_EVERY`].
    fn note(
        &mut self,
        gone: &[PendingEdge],
        now: std::time::Instant,
        force: bool,
    ) -> Option<(u64, Vec<String>)> {
        self.unreported += gone.len() as u64;
        for edge in gone {
            if self.sample.len() >= DROP_SAMPLE {
                break;
            }
            let (kind, from, to) = edge.link_key();
            self.sample.push(format!("{kind}:{from}->{to}"));
        }
        let due = force
            || self
                .last
                .is_none_or(|last| now.duration_since(last) >= DROP_REPORT_EVERY);
        if !due || self.unreported == 0 {
            return None;
        }
        self.last = Some(now);
        Some((
            std::mem::take(&mut self.unreported),
            std::mem::take(&mut self.sample),
        ))
    }
}

/// Log edges pushed out of a full buffer: they are dropped, and the log is the only
/// trace of which links they were. One warning with the count and a bounded sample;
/// each edge is named at debug level.
fn warn_edges_dropped(buf: &mut PendingEdges, gone: &[PendingEdge], force: bool) {
    for edge in gone {
        let (kind, from, to) = edge.link_key();
        debug!(
            kind,
            from, to, "apply: pending-edge buffer full — dropped an orphan edge"
        );
    }
    if let Some((count, sample)) = buf.drop_report.note(gone, std::time::Instant::now(), force) {
        warn!(
            cap = MAX_PENDING_EDGES,
            count,
            total_dropped = buf.dropped,
            sample = ?sample,
            "apply: pending-edge buffer full — dropped the oldest orphan edges (sample names the links)"
        );
    }
}

/// Put `edge` into the buffer. The same link is held once: a catch-up that pulls an
/// edge again (its cursor is held while the edge cannot apply) replaces the entry
/// instead of adding another, so repeated catch-ups never grow the buffer.
fn buffer_edge(buf: &mut PendingEdges, edge: PendingEdge) {
    // One pass, no allocation: this runs once per buffered edge, under the buffer lock.
    buf.retain(|held| held.link_key() != edge.link_key());
    if buf.len() >= MAX_PENDING_EDGES {
        let gone = buf.edges.remove(0);
        buf.dropped += 1;
        warn_edges_dropped(buf, std::slice::from_ref(&gone), false);
    }
    buf.push(edge);
}

/// Put `edges` into the buffer in one pass over it. With `replace` an edge already
/// held for the same link is replaced by the incoming one: it is what the cloud holds
/// now, even where a live-buffered entry of the same link looks newer. Without it the
/// held entry stays (a retry that failed again must not undo an edge buffered while
/// it ran). With `replace` a re-pulled link moves to the back; at the cap the oldest
/// entries go first, with a warning.
fn buffer_edges(buf: &mut PendingEdges, edges: Vec<PendingEdge>, replace: bool) {
    if edges.is_empty() {
        return;
    }
    // Which of the incoming edges to keep: the last of each link within the batch, and
    // (when not replacing) none whose link is already held.
    let keep: Vec<bool> = {
        let mut last: HashMap<(&str, &str, &str), usize> = HashMap::new();
        for (i, e) in edges.iter().enumerate() {
            last.insert(e.link_key(), i);
        }
        let mut keep: Vec<bool> = edges
            .iter()
            .enumerate()
            .map(|(i, e)| last[&e.link_key()] == i)
            .collect();
        if replace {
            buf.retain(|h| !last.contains_key(&h.link_key()));
        } else {
            let held: HashSet<(&str, &str, &str)> = buf.iter().map(|h| h.link_key()).collect();
            for (i, e) in edges.iter().enumerate() {
                if held.contains(&e.link_key()) {
                    keep[i] = false;
                }
            }
        }
        keep
    };
    let mut fresh: Vec<PendingEdge> = edges
        .into_iter()
        .zip(keep)
        .filter_map(|(e, k)| k.then_some(e))
        .collect();
    let excess = (buf.len() + fresh.len()).saturating_sub(MAX_PENDING_EDGES);
    if excess > 0 {
        // Drop the oldest rather than grow without bound — their nodes have
        // almost certainly never coming (inaccessible/deleted).
        let from_buf = excess.min(buf.len());
        let gone: Vec<PendingEdge> = buf
            .drain(..from_buf)
            .chain(fresh.drain(..(excess - from_buf)))
            .collect();
        buf.dropped += excess as u64;
        warn_edges_dropped(buf, &gone, true);
    }
    buf.extend(fresh);
}

/// The edge state a session's live apply path and its catch-up cycles share: the
/// buffer of edges that arrived ahead of their nodes, and the cloud sibling orders
/// those edges carry. Separate copies would leave an edge buffered by one path to
/// nodes landed by the other (it would wait for good) and an edge placed among
/// siblings whose orders only the other path knows (it would land at the end).
#[derive(Clone)]
pub struct LiveEdges {
    pub pending_edges: Arc<Mutex<PendingEdges>>,
    pub order_cache: OrderCache,
    /// Nodes a catch-up asked the cloud for by id (to let buffered edges apply) and
    /// that did not land, with when: deleted, not readable by this person, or late.
    /// They are asked for again only after [`UNRESOLVED_RETRY_AFTER`], so a buffer
    /// full of edges to them costs no repeated fetch.
    pub unresolved: Arc<Mutex<HashMap<String, std::time::Instant>>>,
    /// Nodes a catch-up asked the cloud for by id (to let buffered edges apply) that came
    /// back deleted. An edge naming one can never attach, so it is settled instead of
    /// waiting, and the node is not asked for again this session when an edge re-read in
    /// the overlap window names it again.
    pub deleted_in_cloud: Arc<Mutex<HashSet<String>>>,
    /// Whether a catch-up this session has checked every kept waiting edge against the
    /// workspace (see `reconnect::settle_waiting_edges`): until then the next one reads them
    /// all by id, puts the ones still there back in the buffer and forgets the rest.
    pub waiting_checked: Arc<std::sync::atomic::AtomicBool>,
    /// What catch-up cycles found new since [`Self::take_pulled`] last looked: nodes
    /// and edges past the highest sync_seq a cycle saw before. A
    /// bulk change is still being written to the cloud while the first cycle runs, so
    /// a cycle that found something is followed by another until one finds nothing.
    /// Every catch-up task (startup, gap, bulk change) feeds it and the bulk-change
    /// task reads it, so another task's cycle can start or end its chain: at most one
    /// extra cheap cycle, and a session's first cycle always counts (nothing was seen
    /// before it).
    pulled: Arc<std::sync::atomic::AtomicU64>,
    last_node_max: Arc<std::sync::atomic::AtomicU64>,
    last_rel_max: Arc<std::sync::atomic::AtomicU64>,
}

/// How long a node the cloud did not give is left alone before it is asked for again.
pub(super) const UNRESOLVED_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(600);

/// Remember the cloud order of an edge, as the first (failed) attempt to apply it does.
#[cfg(test)]
pub(super) async fn note_cloud_order(cache: &OrderCache, parent: &str, child: &str, order: f64) {
    cache
        .lock()
        .await
        .order
        .insert((parent.to_string(), child.to_string()), order);
}

impl LiveEdges {
    /// The live path's state, shared with the catch-up cycles.
    pub fn new(pending_edges: Arc<Mutex<PendingEdges>>, order_cache: OrderCache) -> Self {
        Self {
            pending_edges,
            order_cache,
            unresolved: Arc::new(Mutex::new(HashMap::new())),
            deleted_in_cloud: Arc::new(Mutex::new(HashSet::new())),
            waiting_checked: Arc::default(),
            pulled: Arc::default(),
            last_node_max: Arc::default(),
            last_rel_max: Arc::default(),
        }
    }

    /// A cycle saw node rows up to `node_max` and edges up to `rel_max`. A cycle that
    /// only re-pulls what an earlier one saw (a held cursor) finds nothing new.
    pub(super) fn note_pulled(&self, node_max: Option<u64>, rel_max: Option<u64>) {
        use std::sync::atomic::Ordering::Relaxed;
        let mut found = 0;
        for (max, seen) in [
            (node_max, &self.last_node_max),
            (rel_max, &self.last_rel_max),
        ] {
            if let Some(max) = max {
                if max > seen.fetch_max(max, Relaxed) {
                    found += 1;
                }
            }
        }
        self.pulled.fetch_add(found, Relaxed);
    }

    /// Whether any cycle found something new since the last call.
    pub(super) fn take_pulled(&self) -> bool {
        self.pulled.swap(0, std::sync::atomic::Ordering::Relaxed) > 0
    }

    /// An empty buffer and cache, for a caller with no live path to share with.
    #[cfg(test)]
    pub fn empty() -> Self {
        Self::new(
            Arc::new(Mutex::new(PendingEdges::default())),
            Arc::new(Mutex::new(EdgeCache::default())),
        )
    }
}

tokio::task_local! {
    /// The conflict journal for the current task. Production sets the process-wide
    /// journal below; a test scopes its own around the call it exercises, so
    /// concurrently running tests never share (or fight over) one.
    static TASK_JOURNAL: Arc<ConflictJournal>;
}

/// The Sync app's local conflict journal for the signed-in user (ADR-068 §6). The
/// free-function apply path records through this instead of threading a handle
/// through every call site. Replaced on each orchestrator session start, so a
/// database switch keeps the journal pointed at the current user's file.
static PROCESS_JOURNAL: std::sync::RwLock<Option<Arc<ConflictJournal>>> =
    std::sync::RwLock::new(None);

/// Install `journal` as the process-wide conflict journal.
pub fn set_process_journal(journal: Arc<ConflictJournal>) {
    *PROCESS_JOURNAL.write().unwrap_or_else(|p| p.into_inner()) = Some(journal);
}

tokio::task_local! {
    /// The sync state for the current task; a test scopes its own (see `TASK_JOURNAL`).
    static TASK_SYNC_STATE: Arc<Mutex<SyncStateManager>>;
}

/// The signed-in session's sync state, for the free-function pull-apply path to ask
/// whether a local row has changed since it last held the cloud's content. Replaced on
/// each orchestrator session start, like [`set_process_journal`].
static PROCESS_SYNC_STATE: std::sync::RwLock<Option<Arc<Mutex<SyncStateManager>>>> =
    std::sync::RwLock::new(None);

/// Install `state` as the process-wide sync state.
pub fn set_process_sync_state(state: Arc<Mutex<SyncStateManager>>) {
    *PROCESS_SYNC_STATE
        .write()
        .unwrap_or_else(|p| p.into_inner()) = Some(state);
}

/// Run `fut` with `state` as the current task's sync state (tests).
#[cfg(test)]
pub(super) async fn with_task_sync_state<F: Future>(
    state: Arc<Mutex<SyncStateManager>>,
    fut: F,
) -> F::Output {
    TASK_SYNC_STATE.scope(state, fut).await
}

/// Is `node` still exactly what this device last held of the cloud's row, i.e. has it
/// not been edited since a pull landed it (or a push was acknowledged)?
///
/// The local version counter and the cloud's run independently, and a pull that lands
/// a row can leave the local one a step above the cloud's. A later cloud edit then
/// arrives at the same number as the untouched local row, and the version-tie rule
/// reads the row as a concurrent local edit that lost: it would file the cloud's own
/// previous text as a "superseded edit" of this person. `confirmed_local_version`
/// is the evidence that separates the two. Unknown (no state handle, no entry, lock
/// busy) answers `false`, which keeps the old behaviour of recording the text.
fn local_row_unchanged_since_cloud(node: &nodespace_core::Node) -> bool {
    let state = TASK_SYNC_STATE.try_with(Arc::clone).ok().or_else(|| {
        PROCESS_SYNC_STATE
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    });
    let Some(state) = state else { return false };
    let Ok(guard) = state.try_lock() else {
        return false;
    };
    guard.get_node_state(&node.id).is_some_and(|s| {
        s.confirmed_local_version > 0 && node.version.max(0) as u64 <= s.confirmed_local_version
    })
}

/// A version tie that the local row wins on time but that only carries the cloud's
/// archive of a row this device still holds as the cloud's own insert.
///
/// An archived root is inserted by the atomic RPC (which writes no lifecycle state) and
/// then updated to archived at the SAME version (the pushing device keeps one version
/// number for it), so the update reaches a device that already holds the insert as a
/// version tie that this device's row wins. When only the lifecycle state differs and
/// the row is exactly what was last pulled from the cloud there is nothing local to
/// defend: the state applies. Only the direction that exact sequence makes: a row the
/// insert left active becomes archived. A late copy of the insert (active) over an
/// archived row is a stale re-delivery and keeps the gate's answer.
fn lifecycle_only_tie(existing: &nodespace_core::Node, incoming: &nodespace_core::Node) -> bool {
    existing.version == incoming.version
        && existing.lifecycle_status == "active"
        && incoming.lifecycle_status != "active"
        && existing.content == incoming.content
        && local_row_unchanged_since_cloud(existing)
}

fn current_journal() -> Option<Arc<ConflictJournal>> {
    TASK_JOURNAL.try_with(Arc::clone).ok().or_else(|| {
        PROCESS_JOURNAL
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    })
}

/// The conflict journal of `user_id` for a caller that has no orchestrator session at
/// hand (an unbind or a bind finishing a removal wipe): the process-wide one when it
/// is this user's file, so every writer shares one rotation and duplicate book,
/// otherwise a handle on the same file.
pub(super) fn journal_for_user(
    state_root: &std::path::Path,
    user_id: &str,
    notices: &tokio::sync::broadcast::Sender<nodespace_sync::conflict_journal::ConflictNotice>,
) -> Arc<ConflictJournal> {
    let path = ConflictJournal::path_for(state_root, user_id);
    if let Some(j) = current_journal() {
        if j.path() == path {
            return j;
        }
    }
    Arc::new(ConflictJournal::for_user(
        state_root,
        user_id,
        notices.clone(),
    ))
}

/// Run `fut` with `journal` as the current task's conflict journal (tests).
#[cfg(test)]
pub(super) async fn with_task_journal<F: Future>(
    journal: Arc<ConflictJournal>,
    fut: F,
) -> F::Output {
    TASK_JOURNAL.scope(journal, fut).await
}

/// Record one superseded local edit in the conflict journal. Best-effort: a journal
/// failure (or no journal installed, e.g. a unit test that does not care) must never
/// break sync.
///
/// Called when a pull is about to overwrite or delete a local edit that lost: the
/// connect-heal sweep, the version-tie overwrite, and a tombstone (delete wins). The
/// pull replay's own snapshot fires only on an exact version tie, which an offline
/// edit never has, so the sweep records its losers itself before the replay writes
/// the cloud content over them.
///
/// Returns `false` only when a journal IS installed and the append failed. Callers
/// that go on to DELETE the local node (a tombstone) must treat that as "do not
/// destroy an edit that is not on disk" and retry later; the overwrite paths stay
/// best-effort because the winning row is itself the record that something changed.
pub(super) fn record_superseded_edit(edit: SupersededEdit) -> bool {
    match current_journal() {
        Some(journal) => journal.record(&edit).is_ok(),
        None => true,
    }
}

/// Does a node carry anything a person typed? Content, or any property value that
/// is not an empty container / empty string / null (a task's status, a date, a
/// person field live ONLY in properties, and are lost just the same).
pub(super) fn has_user_data(content: &str, properties: &serde_json::Value) -> bool {
    fn props_have_data(v: &serde_json::Value) -> bool {
        match v {
            serde_json::Value::Null => false,
            serde_json::Value::String(s) => !s.is_empty(),
            serde_json::Value::Array(a) => !a.is_empty(),
            serde_json::Value::Object(m) => m.values().any(props_have_data),
            _ => true,
        }
    }
    // `_seed` is the seeder's provenance flag (which seed, which config version), not
    // anything a person typed.
    let typed = match properties {
        serde_json::Value::Object(m) => m.iter().any(|(k, v)| k != "_seed" && props_have_data(v)),
        other => props_have_data(other),
    };
    !content.is_empty() || typed
}

/// Every local descendant of `root_id` (`has_child`), parents before children,
/// EXCLUDING the root. `Err` when a level cannot be read: callers must then not
/// delete, because they cannot say what they would destroy.
pub(super) async fn collect_subtree(
    ns: &Arc<NodeService>,
    root_id: &str,
) -> Result<Vec<nodespace_core::Node>, NodeServiceError> {
    let mut out = Vec::new();
    let mut seen = HashSet::from([root_id.to_string()]);
    let mut queue = std::collections::VecDeque::from([root_id.to_string()]);
    while let Some(id) = queue.pop_front() {
        for child in ns.get_children(&id).await? {
            if seen.insert(child.id.clone()) {
                queue.push_back(child.id.clone());
                out.push(child);
            }
        }
    }
    Ok(out)
}

/// Before a delete removes `root_id`'s `has_child` subtree, move every AI chat in it
/// to the root, so the delete does not take a chat with it (ADR-085 §3). A chat that
/// sits under another chat stays there: its messages and children follow it. `false`
/// when a chat could not be moved or the subtree could not be read: the caller must
/// then keep the subtree, because it cannot say what it would destroy.
pub(super) async fn move_chats_to_root(ns: &Arc<NodeService>, root_id: &str) -> bool {
    let Ok(descendants) = collect_subtree(ns, root_id).await else {
        return false;
    };
    for chat in descendants
        .iter()
        .filter(|d| is_chat_family_type(&d.node_type))
    {
        let under_chat = match ns.get_parent(&chat.id).await {
            Ok(Some(parent)) => is_chat_family_type(&parent.node_type),
            Ok(None) => false,
            Err(_) => return false,
        };
        if under_chat {
            continue;
        }
        if let Err(e) = ns
            .move_node_unchecked(&chat.id, None, InsertPosition::End)
            .await
        {
            error!(node_id = %chat.id, error = %e, "apply: could not move an AI chat out of a subtree about to be deleted");
            return false;
        }
    }
    true
}

use nodespace_sync::conflict_handling::{Journaled, MAX_JOURNAL_PASSES};

/// When each journaled node was created (node id -> `created_at`), taken with the
/// [`Journaled`] versions: a node deleted and created again under the same id restarts
/// at the same version, and only its creation time says it is not the one recorded.
pub(super) type Created = HashMap<String, DateTime<Utc>>;

#[cfg(test)]
type PassHook = Arc<dyn Fn(usize) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[cfg(test)]
tokio::task_local! {
    /// Test seam: runs after a pass that journaled something and before the next
    /// enumeration, i.e. exactly where a person's write lands during the journaling
    /// window. The argument is the 1-based pass that just finished.
    static AFTER_JOURNAL_PASS: PassHook;
}

/// Journal every descendant of `root_id` that carries data, and keep going until a
/// whole pass finds nothing new, so that the delete the caller issues RIGHT AFTER
/// this returns `true` removes only nodes whose current content is on disk.
///
/// One pass is not enough: journaling costs an fsync per record, so a child created
/// (or a descendant edited) under the root while the pass runs is missed by a single
/// enumeration, and the cascade would then delete it unrecorded. A node is "done"
/// when it was journaled at its CURRENT version, so an edit re-journals it. The
/// final, empty pass is the verification: it is the last read before the delete.
///
/// The journaled set (id -> version) on success, which the delete must then honour;
/// `None` (keep the whole subtree) when a level cannot be read, an append fails, or
/// the subtree is still changing after [`MAX_JOURNAL_PASSES`] passes.
///
/// With `skip_unedited`, a descendant the device holds exactly as last synced with the cloud (see
/// [`SyncedBase::is_held_by`]) has no edit to lose: it is not recorded, only accounted for
/// at its current version so the delete accepts it, and an edit landing on it before
/// the delete changes the version and sends it round again.
async fn journal_subtree_until_stable(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    root_id: &str,
    cause: ConflictCause,
    skip_unedited: bool,
) -> Option<(Journaled, Created)> {
    // A descendant held exactly as synced is not journaled when a tombstone deletes it,
    // unless this device pushed an edit to it that the delete may have taken unseen
    // (#793, see `pushed_edit_to_save`): such a node is not "settled", and the record
    // closure below swaps the copy of its local text for the copy of the pushed text
    // (they are the same text for a node this pass holds as synced; the map holds only
    // the running pass's copies).
    let pushed_copies: Arc<std::sync::Mutex<HashMap<String, SupersededEdit>>> = Arc::default();
    let saved: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
    let result = journal_subtree_until_stable_with(
        root_id,
        cause,
        || collect_subtree(ns, root_id),
        |nodes| {
            let held: Vec<(String, String)> = nodes
                .iter()
                .map(|n| (n.id.clone(), nodespace_sync::merge::fingerprint_of_node(n)))
                .collect();
            let pushed_copies = pushed_copies.clone();
            async move {
                // Only this pass's copies: one put in on an earlier pass may belong to a
                // node edited since, and recording it in place of that node's current text
                // would let the delete take the edit unsaved.
                pushed_copies
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clear();
                if !skip_unedited {
                    return HashSet::new();
                }
                let ids: Vec<String> = held.iter().map(|(id, _)| id.clone()).collect();
                let bases = synced_bases_of(order_cache, &ids).await;
                let mut settled: HashSet<String> = held
                    .into_iter()
                    .filter(|(id, fp)| {
                        bases.get(id).is_some_and(|b| {
                            nodespace_sync::merge::same_content(&b.fingerprint, fp)
                        })
                    })
                    .map(|(id, _)| id)
                    .collect();
                let held_ids: Vec<String> = settled.iter().cloned().collect();
                let due: Vec<PushedEdit> = pushed_edits_of(order_cache, &held_ids)
                    .await
                    .into_values()
                    .filter(|edit| pushed_edit_to_save(edit, None))
                    .collect();
                let due_ids: Vec<String> = due.iter().map(|e| e.node_id.clone()).collect();
                let cloud = retained_text_of(order_cache, &due_ids).await;
                for edit in due {
                    settled.remove(&edit.node_id);
                    let copy = pushed_edit_copy(
                        &edit,
                        cloud.get(&edit.node_id).map(String::as_str),
                        None,
                        None,
                    );
                    pushed_copies
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(edit.node_id.clone(), copy);
                }
                settled
            }
        },
        |edit| {
            let swapped = pushed_copies
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&edit.node_id);
            match swapped {
                Some(copy) => {
                    let id = copy.node_id.clone();
                    let ok = record_superseded_edit(copy);
                    if ok {
                        saved.lock().unwrap_or_else(|p| p.into_inner()).push(id);
                    }
                    ok
                }
                None => record_superseded_edit(edit),
            }
        },
    )
    .await;
    let saved = std::mem::take(&mut *saved.lock().unwrap_or_else(|p| p.into_inner()));
    mark_pushed_edits_saved(order_cache, &saved).await;
    result
}

async fn journal_subtree_until_stable_with<E, F, U, UF>(
    root_id: &str,
    cause: ConflictCause,
    mut enumerate: E,
    mut unedited: U,
    mut record: impl FnMut(SupersededEdit) -> bool,
) -> Option<(Journaled, Created)>
where
    E: FnMut() -> F,
    F: Future<Output = Result<Vec<nodespace_core::Node>, NodeServiceError>>,
    U: FnMut(&[nodespace_core::Node]) -> UF,
    UF: Future<Output = HashSet<String>>,
{
    let mut journaled = Journaled::new();
    let mut created = Created::new();
    for pass in 1..=MAX_JOURNAL_PASSES {
        let descendants = match enumerate().await {
            Ok(d) => d,
            Err(e) => {
                warn!(node_id = %root_id, error = %e, "apply: cannot enumerate the subtree to journal — keeping it");
                return None;
            }
        };
        let mut found_new = false;
        let settled = unedited(&descendants).await;
        for d in descendants
            .iter()
            .filter(|d| has_user_data(&d.content, &d.properties))
        {
            // A node deleted and created again under the same id and version is another
            // node: its creation time tells it apart from the one recorded.
            if journaled.get(&d.id) == Some(&d.version) && created.get(&d.id) == Some(&d.created_at)
            {
                continue;
            }
            if settled.contains(&d.id) {
                // Nothing of the person's to record; accounted for at this version.
                journaled.insert(d.id.clone(), d.version);
                created.insert(d.id.clone(), d.created_at);
                found_new = true;
                continue;
            }
            let edit = SupersededEdit::new(d.id.clone(), cause).losing(
                Some(d.content.clone()),
                Some(d.properties.clone()),
                Some(d.modified_at),
            );
            if !record(edit) {
                return None;
            }
            journaled.insert(d.id.clone(), d.version);
            created.insert(d.id.clone(), d.created_at);
            found_new = true;
        }
        if !found_new {
            return Some((journaled, created));
        }
        #[cfg(test)]
        if let Ok(hook) = AFTER_JOURNAL_PASS.try_with(Arc::clone) {
            hook(pass).await;
        }
        #[cfg(not(test))]
        let _ = pass;
    }
    warn!(node_id = %root_id, "apply: the subtree kept changing while it was journaled — keeping it");
    None
}

/// A tombstone cascade removes the journaled nodes one by one, so once it starts the
/// journal holds their only copy until it completes: keep them through journal
/// rotation. Taken BEFORE the first delete; [`release_tombstone`] lifts it.
/// `false` when the protection could not be made durable: nothing may be deleted.
fn protect_held_tombstone(root_id: &str, journaled: &Journaled) -> bool {
    match current_journal() {
        Some(j) => j
            .protect(
                &ConflictJournal::tombstone_group(root_id),
                journaled.keys().cloned().chain([root_id.to_string()]),
            )
            .is_ok(),
        None => true,
    }
}

/// The tombstone completed, or its held entry was released without completing (the cloud
/// row is live again or gone): its records may rotate out like any other.
pub(super) fn release_tombstone(root_id: &str) {
    if let Some(j) = current_journal() {
        j.release(&ConflictJournal::tombstone_group(root_id));
    }
}

/// The tenant refused a node of the cascade and the removal is held: part of the subtree
/// may already be deleted, and the journal holds the only copy of its text. Mark the
/// protection taken before the first delete as HELD, so it is exempt from the age limit
/// and from eviction for as long as the removal is held, and renew its age. Called on
/// every refusal, so each retry renews it; [`release_tombstone`] lifts it.
fn hold_tombstone_protection(root_id: &str) {
    if let Some(j) = current_journal() {
        if let Err(e) = j.hold(&ConflictJournal::tombstone_group(root_id)) {
            error!(node_id = %root_id, error = %e, "apply: the held removal's journal protection could not be marked held — it expires after 30 days");
        }
    }
}

/// The journal record for a local node that is about to be overwritten or deleted by
/// a winning cloud row.
pub(super) fn superseded_local_edit(
    local: &nodespace_core::Node,
    cause: ConflictCause,
    winning_version: i64,
    winning_modified_at: DateTime<Utc>,
) -> SupersededEdit {
    SupersededEdit::new(local.id.clone(), cause)
        .losing(
            Some(local.content.clone()),
            Some(local.properties.clone()),
            Some(local.modified_at),
        )
        .winning(Some(winning_version), Some(winning_modified_at))
}

/// Remove the local node `existing` and its subtree because the cloud deleted it
/// (a tombstone, or a hard `nodes` DELETE): the delete wins, but each node holding an
/// edit the cloud has not seen (data that differs from what was last synced, or that
/// was never synced) is journaled first so the text is recoverable. A node still held
/// exactly as synced loses nothing and is dropped silently when the cloud still holds it (a
/// tombstone); a hard DELETE journals it too. `winning_*` describe the cloud
/// row when there is one (a hard DELETE carries none). `what` names the change in the
/// log lines. On `Err` nothing further is deleted and the next replay retries.
async fn drop_local_subtree_journaled(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    existing: &nodespace_core::Node,
    winning_version: Option<i64>,
    winning_modified_at: Option<DateTime<Utc>>,
    tombstone: Option<&Tombstone>,
    what: &str,
) -> Result<LocalDrop, ()> {
    let id = &existing.id;
    // A local AI chat under the node leaves it first: the cascade must
    // not take a chat that exists only on this device.
    if !move_chats_to_root(ns, id).await {
        error!(node_id = %id, "apply: {what} not applied — an AI chat in the subtree could not be moved out");
        return Err(());
    }
    // The delete cascades over the local subtree, including children the cloud never
    // deleted: journal the node AND each descendant that carries data before anything
    // is deleted.
    let root_base = synced_bases_of(order_cache, std::slice::from_ref(id))
        .await
        .remove(id);
    // Only a tombstone proves the cloud still holds the text: its row keeps the content
    // and cannot say what the deleter saw (a delete never bumps the row's version, so a
    // version at or below the synced one is no evidence). A hard DELETE (`winning_version`
    // is `None`) removes the cloud's only copy, so a note held as synced is journaled too:
    // an edit this device pushed may have been deleted by a device that never saw it.
    let skip_unedited = winning_version.is_some();
    let root_held_as_synced = root_base.as_ref().is_some_and(|b| b.is_held_by(existing));
    // A tombstone over a note this device holds exactly as synced saves nothing of the
    // note's own text, but this device may have pushed that text as an edit the deleter
    // never saw (#793): save the pushed text then.
    let root_pushed_unsaved = skip_unedited
        && root_held_as_synced
        && !save_pushed_edit_of_root(order_cache, existing, tombstone, winning_modified_at).await;
    let root_unjournaled = root_pushed_unsaved
        || (has_user_data(&existing.content, &existing.properties)
            && !(skip_unedited && root_held_as_synced)
            && !record_superseded_edit(
                SupersededEdit::new(id.clone(), ConflictCause::DeleteWins)
                    .losing(
                        Some(existing.content.clone()),
                        Some(existing.properties.clone()),
                        Some(existing.modified_at),
                    )
                    .winning(winning_version, winning_modified_at),
            ));
    let journaled = if root_unjournaled {
        None
    } else {
        journal_subtree_until_stable(
            ns,
            order_cache,
            id,
            ConflictCause::DeleteWins,
            skip_unedited,
        )
        .await
    };
    let Some((journaled, created)) = journaled else {
        // Not journaled: keep the node, retry on the next replay.
        error!(node_id = %id, "apply: {what} not applied — the superseded edit could not be journaled");
        return Err(());
    };
    if !protect_held_tombstone(id, &journaled) {
        error!(node_id = %id, "apply: {what} not applied — the journal protection could not be persisted");
        return Err(());
    }
    // Delete node by node, re-checking each against the journal right before it goes: a
    // cascade would also remove a descendant edited after the last verification (the
    // access-gate round trip alone can take seconds).
    let mut deleted = Vec::new();
    let outcome = super::reconnect::drop_journaled_subtree_reporting(
        ns,
        id,
        &journaled,
        Some(&created),
        Some(existing.version),
        Some(existing.created_at),
        false,
        &mut deleted,
    )
    .await;
    // On every outcome: a cascade that stopped part-way has still deleted these.
    forget_synced_of_removed(order_cache, &deleted).await;
    // The tenant refused the access check of a node in the subtree. For a tombstone that
    // is the tenant's own answer, not a fault: the removal is held (nothing is deleted
    // that the tenant would not let this device check), the row is settled so the catch-up
    // goes on, and every catch-up tries it again. A hard DELETE has no row to settle and
    // keeps its own retry (`held_hard_deletes`), so it is still reported as not applied.
    if outcome == super::reconnect::JournaledDrop::Denied && tombstone.is_some() {
        forget_pushed_edits_of_dropped(
            ns,
            order_cache,
            journaled.keys().cloned().chain([id.clone()]),
        )
        .await;
        hold_tombstone_protection(id);
        warn!(node_id = %id, "apply: {what} held — the tenant's access check refused a node in the subtree; the catch-up goes on and the removal is retried at each catch-up");
        return Ok(LocalDrop::Held);
    }
    if outcome != super::reconnect::JournaledDrop::Dropped {
        // A cascade that stopped part-way has already deleted some notes (their text
        // is in the journal): their pushed-edit records are done with now, not only
        // when a retry completes. A note still there keeps its record.
        forget_pushed_edits_of_dropped(
            ns,
            order_cache,
            journaled.keys().cloned().chain([id.clone()]),
        )
        .await;
        error!(node_id = %id, "apply: {what} not applied — the subtree changed or a delete failed; retried on the next replay");
        return Err(());
    }
    release_tombstone(id);
    forget_pushed_edits_of_dropped(
        ns,
        order_cache,
        journaled.keys().cloned().chain([id.clone()]),
    )
    .await;
    Ok(LocalDrop::Dropped)
}

/// What [`drop_local_subtree_journaled`] did when it did not fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalDrop {
    /// The subtree was removed.
    Dropped,
    /// A tombstone's removal the tenant's access check refused: kept, to be retried.
    Held,
}

/// Remove one root `existing` filed into a collection the person lost access to, and
/// its subtree. Unsynced text goes to the conflict journal first: the root's own
/// text unless the device holds it exactly as synced, then every descendant through
/// the same journal-until-stable pass a cloud delete uses (the cloud still holds what
/// this device holds as synced, so only the rest is recorded). The delete runs node by
/// node, each re-checked against the journal, past the access gate that the lost
/// access makes refuse it. `false` when anything was not journaled, was held back
/// because it changed, or failed: the caller keeps the collection known and retries.
pub(super) async fn drop_lost_member_root(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    existing: &nodespace_core::Node,
) -> bool {
    let id = &existing.id;
    if !move_chats_to_root(ns, id).await {
        error!(node_id = %id, "membership reconcile: an AI chat could not be moved out of a lost member — keeping it");
        return false;
    }
    let held_as_synced = synced_bases_of(order_cache, std::slice::from_ref(id))
        .await
        .remove(id)
        .is_some_and(|b| b.is_held_by(existing));
    if has_user_data(&existing.content, &existing.properties)
        && !held_as_synced
        && !record_superseded_edit(SupersededEdit::new(id.clone(), ConflictCause::Rls).losing(
            Some(existing.content.clone()),
            Some(existing.properties.clone()),
            Some(existing.modified_at),
        ))
    {
        error!(node_id = %id, "membership reconcile: a lost member could not be journaled — keeping it");
        return false;
    }
    let Some((journaled, created)) =
        journal_subtree_until_stable(ns, order_cache, id, ConflictCause::Rls, true).await
    else {
        error!(node_id = %id, "membership reconcile: a lost member's subtree could not be journaled — keeping it");
        return false;
    };
    if !protect_held_tombstone(id, &journaled) {
        error!(node_id = %id, "membership reconcile: the journal protection could not be persisted — keeping a lost member");
        return false;
    }
    let mut deleted = Vec::new();
    let outcome = super::reconnect::drop_journaled_subtree_reporting(
        ns,
        id,
        &journaled,
        Some(&created),
        Some(existing.version),
        Some(existing.created_at),
        true,
        &mut deleted,
    )
    .await;
    forget_synced_of_removed(order_cache, &deleted).await;
    forget_pushed_edits_of_dropped(
        ns,
        order_cache,
        journaled.keys().cloned().chain([id.clone()]),
    )
    .await;
    if outcome == super::reconnect::JournaledDrop::Dropped {
        release_tombstone(id);
        true
    } else {
        false
    }
}

/// Pull-apply: write a decoded [`RemoteApply`] to the local DB via a
/// `sync-service`-tagged NodeService so the resulting domain event is L1-skipped
/// on push. Also advances the in-memory `sync_seq` cursor on each applied node
/// upsert (persisted on the next reconnect — see `run_reconnect_replay`).
///
/// It is also the transport's subscription-gap observer. Realtime self-heals socket
/// drops and token rotations without the sync service ever exiting, and only
/// delivers rows committed while subscribed — so this is where the cursor is frozen
/// for the duration of a gap and where the catch-up that replays it is requested.
pub struct DaemonApply {
    pub ns: Arc<NodeService>,
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    /// has_child edges whose endpoint node hadn't landed yet when the edge
    /// arrived. The `nodes` and `relationships` realtime streams are independent,
    /// so an edge can beat its node — `create_parent_edge` then fails and (before
    /// this) the edge was dropped on the floor, leaving the child ORPHANED and
    /// invisible under its parent (e.g. a date-page line typed in the other window
    /// that never appears here). Buffered as `(child, parent)` and retried when
    /// the missing node lands. Replaces the never-implemented T10 sweep.
    pub pending_edges: Arc<Mutex<PendingEdges>>,
    /// Authoritative cloud sibling order for has_child edges (S2).
    pub order_cache: OrderCache,
    /// Raised when the realtime subscription is fully restored after an
    /// interruption, so the orchestrator's catch-up task replays the window
    /// Realtime could not deliver. `Notify::notify_one` stores a single permit, so
    /// a flapping connection coalesces into one catch-up rather than queueing one
    /// per reconnect, and a signal raised while a catch-up is mid-flight is
    /// retained instead of lost.
    pub gap_catch_up: Arc<Notify>,
}

impl ApplySupabase for DaemonApply {
    fn apply(
        &self,
        change: RemoteApply,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<Option<u64>>> + Send + '_>> {
        let ns = self.ns.clone();
        let sync_state = self.sync_state.clone();
        let pending_edges = self.pending_edges.clone();
        let order_cache = self.order_cache.clone();
        let gap_catch_up = self.gap_catch_up.clone();
        Box::pin(async move {
            // Steady-state apply: log-and-continue on failure rather than tearing
            // down the long-running subscription.
            let seq = change.sync_seq();
            // The id for the follow-up warnings, taken before `change` is moved into
            // `apply_change` (which reports its own error).
            let change_id = change.id().to_string();
            // Capture the pulled node's identity before `change` is moved — a
            // successful upsert must be recorded synced so the push sweep doesn't
            // re-upload it (#332 non-convergence). `None` for edges/deletes.
            let synced_node = change.synced_node();
            // The content the cloud's row holds, kept as the base of the field-wise
            // merge once the row has landed (or was recognised as our own echo).
            let synced_content = change.synced_content();
            // A hard DELETE the apply holds back is remembered by id, since nothing
            // else will bring it back (see `SyncStateManager::hold_hard_delete`).
            let hard_delete_id = match &change {
                RemoteApply::NodeDelete { id } => Some(id.clone()),
                _ => None,
            };
            // Advance the cursor only on a SUCCESSFUL apply. In-memory only
            // (monotonic); persisting per change would thrash the state file under
            // bursts — the reconnect path flushes it. `advance_live_cursor` (not
            // `set_sync_cursor`) because a LIVE row may only move the watermark
            // subject to the freezes that path carries: after a reconnect / rotation
            // gap, and above a row whose own apply failed, this row's `sync_seq` is
            // higher than rows that still need fetching, so advancing on it would
            // strand them below the cursor forever.
            // One step with the sync mark below, against a forced replace-with-cloud
            // (see `SyncStateManager::apply_gate`). Taken before the write; released
            // when this block ends, after the mark.
            let gate = sync_state.lock().await.apply_gate();
            let _apply_step = gate.lock().await;
            // A note deleted here whose delete has not reached the cloud yet stays
            // deleted: the delete push wins over the cloud's live copy. The row is
            // settled without effect; the delete's own tombstone follows it.
            if super::reconnect::local_delete_owed(&ns, &sync_state, &change).await {
                debug!(id = %change.id(), "pull: row skipped, its delete is still owed to the cloud");
                if let Some(s) = seq {
                    sync_state.lock().await.advance_live_cursor(s);
                }
                return Ok(None);
            }
            // Write-ahead: the row is about to come from the cloud. Durable BEFORE the
            // write, so a crash between the write and the sync mark below still leaves
            // evidence that the cloud holds this text (the removal journal reads it).
            if let Some((id, _)) = &synced_node {
                let mut st = sync_state.lock().await;
                st.note_incoming(&[(id.clone(), synced_content.clone())]);
                if let Err(e) = st.flush_node_marks() {
                    warn!(node_id = %id, error = %e, "pull: could not persist the incoming-row flag");
                }
            }
            let Ok(applied) = apply_change(&ns, &pending_edges, &order_cache, change).await else {
                // Nothing was written (a failed upsert writes nothing): the flag must
                // not outlive the attempt, or every later unsynced edit to this note
                // would read as the cloud's.
                if let Some((id, _)) = &synced_node {
                    let mut st = sync_state.lock().await;
                    st.settle_incoming(std::slice::from_ref(id));
                    if let Err(e) = st.flush_node_marks() {
                        warn!(node = %id, error = %e, "live apply failed: could not persist the cleared incoming-row flag");
                    }
                }
                if let Some(id) = &hard_delete_id {
                    // A hard DELETE has no `sync_seq`, so no cursor hold can bring it
                    // back and the cloud row is gone: park it for the catch-up, which
                    // applies it once the subtree can be journaled.
                    let mut st = sync_state.lock().await;
                    st.hold_hard_delete(id);
                    // A new cloud event for it: the catch-ups retry it from the start.
                    st.rearm_held_retries(HeldItem::HardDelete, id);
                    if let Err(e) = st.save() {
                        warn!(node_id = %id, error = %e, "pull: could not persist the held hard delete");
                    }
                    drop(st);
                    warn!(node_id = %id, "pull: hard delete held back — retried by the next catch-up (see the preceding apply error)");
                    gap_catch_up.notify_one();
                }
                // Skipping the advance is NOT enough on its own: the next live change
                // applies fine and carries a higher `sync_seq`, and ITS advance jumps
                // the watermark past this row — after which no `sync_seq > cursor`
                // replay can reach it and the node is stale for good. Hold the cursor
                // strictly below it until a catch-up has replayed it. Only node
                // upserts carry a seq (an edge that merely buffered carries none and
                // is retried from its own pending-edge queue), so `None` here is a
                // change no cursor tracks.
                if let Some(s) = seq {
                    match sync_state.lock().await.record_failed_live_apply(s) {
                        Some(generation) => {
                            warn!(
                                node_id = %change_id,
                                sync_seq = s,
                                generation,
                                "pull: live apply failed (see the preceding apply error) — holding the node cursor below it until a catch-up replays it"
                            );
                            // And ask for that catch-up. Without this the hold has no
                            // release: nothing else here raises the signal, so on a
                            // healthy socket the cursor would stay clamped — and the
                            // row unreplayed — until the next resubscription, which
                            // on a stable connection is the hourly token rotation.
                            gap_catch_up.notify_one();
                        }
                        // Refused because the row is already at or below the cursor,
                        // so no `sync_seq > cursor` replay can reach it. That is
                        // either benign (a concurrent catch-up already applied it and
                        // moved the cursor past) or a row stranded by a `sync_seq`
                        // assigned before an earlier-committing transaction's — a
                        // pre-existing property of the cursor, not something a floor
                        // here can repair.
                        None => warn!(
                            node_id = %change_id,
                            sync_seq = s,
                            "pull: live apply failed (see the preceding apply error) at or below the node cursor — no replay window covers it"
                        ),
                    }
                }
                return Ok(None);
            };
            let mut st = sync_state.lock().await;
            if let Some(s) = seq {
                st.advance_live_cursor(s);
            }
            // A tombstone the tenant refused to let this device remove: the row is
            // settled (the cursor passes it), and the removal is remembered so each
            // catch-up tries it again.
            if applied.held_tombstone {
                st.hold_tombstone(&change_id);
                st.rearm_held_retries(HeldItem::Tombstone, &change_id);
                if let Err(e) = st.save() {
                    warn!(node_id = %change_id, error = %e, "pull: could not persist the held tombstone");
                }
            }
            let Some((id, cloud_v)) = synced_node else {
                return Ok(None);
            };
            let local_v = applied.local_version.map(|v| v.max(0) as u64);
            // Record the pulled node synced in LOCAL version space — the space
            // `find_unsynced_nodes` compares against. The cloud number can sit ABOVE
            // the local row (one apply closes a multi-version cloud jump), and marking
            // it there hides every later local edit from the connect-heal sweep
            // forever.
            //
            // ONLY for a row that now holds the cloud content: either it was written,
            // or the gate recognised it as this device's own echo. A row the gate
            // DECLINED (local ahead, or local newer on a version tie) kept its own,
            // different content — recording it synced at the cloud version it just
            // refused would make `last_synced_cloud_version` assert a descent this
            // device never had, and the connect-heal sweep reads that assertion as
            // permission to write local content over the cloud row.
            // (The marks and the settle are `mark_pulled_row`, shared with the parked-row retry.)
            mark_pulled_row(&mut st, &id, cloud_v, synced_content, &applied);
            // The L2 local-echo key: armed only for a row we actually WROTE, and only
            // at the version that row now holds — a version no later local edit can
            // reach, which is what stops this cache from swallowing a genuine one.
            Ok(local_v)
        })
    }

    /// Held like a row whose live apply failed (see `apply`): the floor keeps the row
    /// inside the next catch-up's `sync_seq > cursor` window, the signal starts that
    /// catch-up, and its replay applies the whole row read from PostgREST. Until then
    /// the local note keeps the text it has.
    fn refetch_node(
        &self,
        sync_seq: u64,
        node_id: Option<String>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let sync_state = self.sync_state.clone();
        let gap_catch_up = self.gap_catch_up.clone();
        Box::pin(async move {
            let mut st = sync_state.lock().await;
            match st.record_failed_live_apply(sync_seq) {
                Some(generation) => {
                    warn!(
                        sync_seq,
                        generation,
                        "pull: live row arrived incomplete — holding the node cursor below it until a catch-up fetches it"
                    );
                    gap_catch_up.notify_one();
                }
                // At or below the cursor: a concurrent write with a higher `sync_seq`
                // moved it past this row, or a catch-up already fetched the row. No
                // `sync_seq > cursor` replay covers it, so keep the id and have the
                // catch-up fetch the row by id.
                None => {
                    if let Some(id) = &node_id {
                        st.hold_node_refetch(id);
                        st.rearm_held_retries(HeldItem::NodeRefetch, id);
                        if let Err(e) = st.save() {
                            warn!(node_id = %id, error = %e, "pull: could not persist the held node refetch");
                        }
                    }
                    drop(st);
                    warn!(
                        sync_seq,
                        "pull: live row arrived incomplete at or below the node cursor — fetching it by id in the next catch-up"
                    );
                    if node_id.is_some() {
                        gap_catch_up.notify_one();
                    }
                }
            }
        })
    }

    /// Freeze the node cursor for the duration of the gap, and drop the coverage
    /// mark so no catch-up running inside the gap can claim it closed. Runs on the
    /// same sequential path as `apply`, so it lands before the first row broadcast
    /// after the re-join — which is exactly the row that would otherwise advance the
    /// watermark past everything the gap swallowed.
    fn subscription_lost(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let sync_state = self.sync_state.clone();
        Box::pin(async move {
            let generation = sync_state.lock().await.open_pull_gap();
            warn!(
                generation,
                "pull: realtime subscription interrupted — holding the node cursor until the gap is replayed"
            );
        })
    }

    /// Record that the live stream is covering every table again, then ask the
    /// orchestrator's catch-up task to replay the gap. It is the catch-up — not this
    /// hook — that releases the freeze, and only once the replayed window is durable,
    /// so a failed or skipped catch-up degrades to re-replaying more next time rather
    /// than to losing the window.
    ///
    /// The coverage mark is what makes that release sound, and it is why this is
    /// recorded even for the FIRST subscription of a session (which follows no
    /// interruption): a catch-up cycle only ever replays up to the snapshot its probe
    /// took, so the rows committed after that probe are covered by nothing unless the
    /// channels were already joined when the cycle started.
    fn subscribed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let sync_state = self.sync_state.clone();
        let gap_catch_up = self.gap_catch_up.clone();
        Box::pin(async move {
            sync_state.lock().await.mark_subscription_covering();
            gap_catch_up.notify_one();
        })
    }
}

/// Does this change carry a node deletion (a soft-delete tombstone upsert or a
/// hard `nodes` DELETE)? Used by the from-0 *gained* replay to skip
/// deletes: that path is additive and RLS-wide, and `apply_change`'s delete
/// branch is ungated (delete always wins), so applying a delete there can wipe a
/// live local node still reachable via another collection. Deletes belong on the
/// cursor/live path, which gates and scopes them.
pub fn is_node_delete(change: &RemoteApply) -> bool {
    change.is_node_tombstone() || matches!(change, RemoteApply::NodeDelete { .. })
}

/// Does this cloud change concern the member's private collection (the row, or an edge
/// on it)? Such a change is settled without effect.
fn is_private_collection_change(gate: &ChatGate, change: &RemoteApply) -> bool {
    change.concerns_private_collection(gate.own_private_collection_id().as_deref())
}

/// Does this cloud change touch an AI chat, something under one, or an edge with
/// such a node at either end, while chat sync is off? A cloud `DELETE` carries only
/// an id, so a node is judged by what the local store holds under that id; an edge
/// delete carrying only the edge id resolves through the cache of applied edges.
async fn withheld_from_pull(order_cache: &OrderCache, change: &RemoteApply) -> bool {
    let gate = order_cache.lock().await.chat_gate.clone();
    // The member's private collection and the edges on it stay in the cloud, whatever the
    // setting says: the private collection is never pulled to a device, and the
    // owner's chats are filed into the collection there (ADR-085 §2).
    if is_private_collection_change(&gate, change) {
        return true;
    }
    if let RemoteApply::RelDeleteById { id } = change {
        if let Some((a, b)) = resolve_edge_endpoint(order_cache, id).await {
            let own = gate.own_private_collection_id();
            if own.as_deref() == Some(a.as_str()) || own.as_deref() == Some(b.as_str()) {
                return true;
            }
        }
    }
    if gate.allows_chats() {
        // A chat the pull is about to apply came from the cloud: it can never be one this
        // database created.
        if let RemoteApply::NodeUpsert { node } = change {
            gate.note_received_if_chat(&node.id, &node.node_type);
        }
        return false;
    }
    let permitted = match change {
        // The cloud row's type is the cloud's claim: a row retyped to `text` must not
        // overwrite a local chat, so the local node under that id is judged as well.
        RemoteApply::NodeUpsert { node } => {
            gate.permits(Subject::Node {
                id: &node.id,
                node_type: Some(&node.node_type),
            })
            .await
                && gate.permits(Subject::Id(&node.id)).await
        }
        RemoteApply::NodeDelete { id } => gate.permits(Subject::Id(id)).await,
        RemoteApply::RelUpsert { rel } | RemoteApply::RelDelete { rel } => {
            // A cloud child of a chat that the cloud now files under a clear parent
            // moved out of the chat: its note ends before the edge is judged.
            if matches!(change, RemoteApply::RelUpsert { .. })
                && rel.relationship_type == "has_child"
            {
                gate.release_child_of_clear_parent(&rel.in_node, &rel.out_node)
                    .await;
            }
            let permitted = gate
                .permits(Subject::Edge {
                    from: &rel.in_node,
                    to: &rel.out_node,
                })
                .await;
            // A row the cloud files under a chat is a chat descendant even though the
            // edge never lands here: remember it so its later changes stay out too.
            // Only an upsert files a row under a chat; the delete of the old edge of a
            // move must not pin the row again.
            if !permitted
                && matches!(change, RemoteApply::RelUpsert { .. })
                && rel.relationship_type == "has_child"
            {
                gate.note_child_of_chat(&rel.in_node, &rel.out_node).await;
            }
            permitted
        }
        RemoteApply::RelDeleteById { id } => match resolve_edge_endpoint(order_cache, id).await {
            Some((parent, child)) => {
                gate.permits(Subject::Edge {
                    from: &parent,
                    to: &child,
                })
                .await
            }
            // An edge this device never applied has nothing local to remove.
            None => true,
        },
    };
    !permitted
}

/// A chat's row has just been withheld from the pull. A `has_child` edge from it that
/// arrived earlier, while nothing yet said the parent was a chat, was buffered for the
/// parent to land (it never will): its child is a chat descendant, so it is noted as
/// one and the edge leaves the buffer.
async fn pin_children_of_arrived_chat(
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    id: &str,
) {
    let gate = order_cache.lock().await.chat_gate.clone();
    if gate.allows_chats() || !gate.knows_chat(id) {
        return;
    }
    let mut children = Vec::new();
    pending_edges.lock().await.retain(|e| match e {
        PendingEdge::HasChild { child, parent, .. } if parent == id => {
            children.push(child.clone());
            false
        }
        _ => true,
    });
    for child in children {
        gate.note_cloud_child_of_chat(&child);
    }
}

/// What applying one remote change did locally.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Applied {
    /// `true` = durably applied (a cursor may advance past it); `false` = deferred
    /// (a `has_child` edge whose endpoint hasn't landed, buffered for retry — NOT
    /// yet in the DB).
    pub durable: bool,
    /// The **local** version a node row landed at, when this change actually WROTE
    /// one. `None` for edges, deletes, and upserts the stale/LWW gate skipped.
    ///
    /// Reported rather than inferred on purpose: the caller cannot recover it by
    /// re-reading the row, because a concurrent local edit between the write and
    /// that read is indistinguishable from the write itself — and mistaking a
    /// user's own edit for a pull-applied one arms the echo cache against it.
    pub local_version: Option<i64>,
    /// Does the local row hold the CLOUD content this change carried?
    ///
    /// `true` when the upsert was written, and when the gate skipped it as this
    /// device's own echo (version tie, identical `modified_at`) — in both cases
    /// the row genuinely reflects the cloud version, so recording it as synced is
    /// an honest claim. `false` when the gate DECLINED the write because the local
    /// row is ahead of, or newer than, the cloud row: the row keeps its own
    /// content, and `last_synced_cloud_version` recorded there would assert a
    /// descent this device cannot back. That claim is exactly what the
    /// connect-heal sweep reads as permission to rebase a write onto the cloud
    /// row, so a false one puts a peer's content at risk.
    ///
    /// Always `false` for edges, deletes and tombstones — none of them is a node
    /// the pull marks synced.
    pub converged: bool,
    /// A tombstone whose local removal the tenant's access check refused: nothing
    /// the tenant would not let this device check was deleted, so the subtree (or what
    /// the refusal left of it) is still here. The row is settled for the cursor (it may
    /// advance past it, and the rows after it apply), and the caller must remember the
    /// node ([`SyncStateManager::hold_tombstone`]) so every catch-up tries the removal
    /// again. Only a tombstone sets it.
    pub held_tombstone: bool,
    /// The local version of a node row the replay left as it was because the row already
    /// held everything the cloud row carried ([`UpsertApplied::Unchanged`]). `None` for
    /// every other change. `converged` is `true` with it.
    pub held_version: Option<i64>,
    /// The row was refused by core for a key this device does not declare and set aside in
    /// the sync state (see [`park_refused_row`]); it is settled for the cursor but not applied.
    pub parked: bool,
}

impl Applied {
    /// A change that wrote no node row.
    fn no_node(durable: bool) -> Self {
        Self {
            durable,
            local_version: None,
            converged: false,
            held_tombstone: false,
            held_version: None,
            parked: false,
        }
    }

    /// A row set aside because core refused one of its keys: settled for the cursor.
    fn parked_row() -> Self {
        Self {
            parked: true,
            ..Self::no_node(true)
        }
    }

    /// A tombstone the tenant's access check refused: settled, held for a retry.
    fn held_tombstone() -> Self {
        Self {
            held_tombstone: true,
            ..Self::no_node(true)
        }
    }
}

/// Does this change concern the Sync extension's own scaffolding: a schema it
/// registers, or the text core files under it? Every install creates these itself
/// (the text under a random id of its own), so a pull never creates, overwrites or
/// deletes them, and so never journals a conflict against the local copy. Judged by
/// the change alone, with no store read: the schema by its id, its text by the
/// scaffolding content, an edge by either end.
pub(crate) fn is_extension_local(change: &RemoteApply) -> bool {
    use nodespace_sync::device_local::{is_extension_schema_id, is_extension_schema_text};
    match change {
        RemoteApply::NodeUpsert { node } => {
            is_extension_schema_id(&node.id)
                || (node.node_type == "text" && is_extension_schema_text(&node.content))
        }
        RemoteApply::NodeDelete { id } => is_extension_schema_id(id),
        RemoteApply::RelUpsert { rel } | RemoteApply::RelDelete { rel } => {
            is_extension_schema_id(&rel.in_node) || is_extension_schema_id(&rel.out_node)
        }
        RemoteApply::RelDeleteById { .. } => false,
    }
}

/// True the first time this process reports `key`: a refusal that repeats on every
/// reconnect sweep is logged once at warning level and at debug level afterwards.
/// Bounded, so a flood of distinct keys cannot grow it without limit.
fn first_report_of(key: &str) -> bool {
    use std::collections::HashSet;
    use std::sync::{Mutex as StdMutex, OnceLock};
    static SEEN: OnceLock<StdMutex<HashSet<String>>> = OnceLock::new();
    let mut seen = SEEN
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if seen.len() >= 1024 {
        seen.clear();
    }
    seen.insert(key.to_string())
}

/// The undeclared field core named in its refusal (`'f' is not a field of the type 't'`), or an
/// empty string. The text is core's, but the key in it is the peer's: a key that contains the
/// marker (`a' is not a field of the type 'b`) would make the parse name a different field. So
/// the name counts only when it is a plain identifier AND is a key the row really carries; the
/// type is the row's own, never read from the text.
fn undeclared_field(
    e: &NodeServiceError,
    node: &nodespace_sync::pull::supabase::SupabaseNode,
) -> String {
    fn plain(s: &str) -> bool {
        !s.is_empty()
            && s.len() <= 64
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':'))
    }
    fn row_has_key(props: &serde_json::Value, key: &str) -> bool {
        props.as_object().is_some_and(|top| {
            top.contains_key(key)
                || top
                    .values()
                    .any(|bucket| bucket.as_object().is_some_and(|b| b.contains_key(key)))
        })
    }
    let text = e.to_string();
    let Some((left, _)) = text.split_once(" is not a field of the type ") else {
        return String::new();
    };
    let Some(field) = left.rsplit('\'').nth(1) else {
        return String::new();
    };
    if plain(field) && row_has_key(&node.properties, field) {
        field.to_string()
    } else {
        String::new()
    }
}

/// Declare what the definitions a pulled row carries name and this device lacks, before the row
/// is applied (see `nodespace_sync::declarations`). `None`: the row can go on to core (it
/// carries none, they are all here already, or they were just declared). `Some`: a definition
/// this device could not take over; the row is set aside with that reason and nothing was changed.
/// A definition this build cannot read is not a reason to hold the row: core still decides on
/// the keys it carries, as it does for a row sent without one.
pub(super) async fn declare_from_row(
    ns: &Arc<NodeService>,
    node: &nodespace_sync::pull::supabase::SupabaseNode,
) -> Option<nodespace_sync::declarations::Problem> {
    declare_cached(ns, node, &mut HashMap::new()).await
}

/// [`declare_from_row`] with the answer kept per distinct definition, so a page of rows that
/// carry the same one reads the schemas once.
async fn declare_cached(
    ns: &Arc<NodeService>,
    node: &nodespace_sync::pull::supabase::SupabaseNode,
    seen: &mut HashMap<String, Option<nodespace_sync::declarations::Problem>>,
) -> Option<nodespace_sync::declarations::Problem> {
    use nodespace_sync::declarations;
    if node.is_deleted {
        return None;
    }
    let raw = node.properties.get(declarations::KEY)?;
    let key = if raw.to_string().len() > 4 * nodespace_sync::declarations::MAX_BYTES {
        format!("{}|oversized", node.node_type)
    } else {
        format!("{}|{raw}", node.node_type)
    };
    if let Some(done) = seen.get(&key) {
        return done.clone();
    }
    let outcome = if let Some(problem) = declarations::too_large(&node.properties) {
        Some(problem)
    } else {
        match declarations::read(&node.properties) {
            Some(Ok(d)) => {
                let done = declarations::declare(ns, &node.node_type, &d).await;
                if done.added + done.values_added > 0 {
                    info!(node_type = %node.node_type, declared = done.added, values = done.values_added, "declared the custom fields or relationships a pulled row depends on");
                }
                // A row does not depend on a relationship (its edges never sync), so a
                // relationship this device cannot take over is logged and holds nothing.
                for p in done.problems.iter().filter(|p| p.relationship) {
                    if first_report_of(&format!("rel:{key}:{}", p.name)) {
                        warn!(node_type = %node.node_type, "{}", p.status_line());
                    }
                }
                done.problems.into_iter().find(|p| !p.relationship)
            }
            Some(Err(why)) => {
                if first_report_of(&key) {
                    warn!(node_type = %node.node_type, %why, "a pulled row carries a definition this version cannot read; the row goes to core as it is");
                }
                None
            }
            None => None,
        }
    };
    seen.insert(key, outcome.clone());
    outcome
}

/// Is `e` core's refusal of a key the node's type does not declare (ADR-112 section 11)?
fn is_undeclared_key_refusal(e: &NodeServiceError) -> bool {
    let text = e.to_string();
    text.contains("is not a field of the type") && text.contains("no schema in its chain declares")
}

/// Is `e` a refusal core would give again on every attempt, whatever has landed since? These
/// are verdicts on the row: it fails validation, a play or an invariant rejects it, it would
/// break a tree rule, its type is not known here or its definition cannot be read. Every other
/// error (a store failure, a busy database, a foreign key whose parent has not landed, a version
/// conflict, a node not found) may pass on its own, so it holds the cursor and the row is pulled
/// again. Core reports store failures one way whether they are lasting or not (a trigger's
/// refusal looks like a busy database), so those are never taken as permanent here; instead
/// [`note_halt`] sets a row aside after [`MAX_CONSECUTIVE_HALTS`] failures in a row, whatever
/// the error, so no row can stop the pull for ever.
fn is_permanent_refusal(e: &NodeServiceError) -> bool {
    matches!(
        e,
        NodeServiceError::ValidationFailed(_)
            | NodeServiceError::InvalidUpdate(_)
            | NodeServiceError::PlayValidationFailed { .. }
            | NodeServiceError::PlayRuleRejected { .. }
            | NodeServiceError::UnknownNodeType { .. }
            | NodeServiceError::SerializationError(_)
            | NodeServiceError::InvariantRuleFailed { .. }
            | NodeServiceError::TreeInvariantViolation(_)
            | NodeServiceError::HierarchyViolation(_)
    )
}

/// How many times in a row one row may halt the pull before it is set aside, whatever core said.
/// Small: a transient failure (a busy store, a parent not landed yet) clears on the next try or
/// two, and a row that fails this many times in a row is not going to apply by waiting.
pub const MAX_CONSECUTIVE_HALTS: u32 = 3;

/// The same bound for a store that says it is locked or busy: that clears by itself, so the row
/// is given longer (a long import or a checkpoint can hold the store for minutes) before it is
/// set aside. Still a bound: a row cannot stop the pull for ever.
pub const MAX_CONSECUTIVE_HALTS_BUSY: u32 = 10;

/// Does `e` say the local store is locked or busy (a failure that passes on its own)?
fn is_busy_store_error(e: &NodeServiceError) -> bool {
    matches!(
        e,
        NodeServiceError::QueryFailed(_)
            | NodeServiceError::DatabaseError(_)
            | NodeServiceError::TransactionFailed { .. }
    ) && {
        let text = e.to_string().to_lowercase();
        text.contains("locked") || text.contains("busy")
    }
}

/// How many halts in a row `e` is allowed before its row is set aside.
fn halt_bound_for(e: &NodeServiceError) -> u32 {
    if is_busy_store_error(e) {
        MAX_CONSECUTIVE_HALTS_BUSY
    } else {
        MAX_CONSECUTIVE_HALTS
    }
}

/// Consecutive halts per row id in this process (the count and the last error). Cleared when the
/// row applies or is set aside.
static ROW_HALTS: std::sync::Mutex<Option<HashMap<String, (u32, String)>>> =
    std::sync::Mutex::new(None);

/// Record that the row `id` halted the pull with `error`. Returns the consecutive count and the
/// last error.
fn note_halt(id: &str, error: &str) -> (u32, String) {
    let mut guard = ROW_HALTS.lock().unwrap_or_else(|e| e.into_inner());
    let entry = guard
        .get_or_insert_with(Default::default)
        .entry(id.to_string())
        .or_insert((0, String::new()));
    entry.0 += 1;
    entry.1 = error.to_string();
    entry.clone()
}

/// Forget the halts of the row `id` (it applied, or it was set aside).
fn forget_halts(id: &str) {
    let mut guard = ROW_HALTS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(map) = guard.as_mut() {
        map.remove(id);
    }
}

/// The reason stored for a row core refused (see [`nodespace_sync::state::REFUSED_PREFIX`]).
fn refused_reason(why: impl std::fmt::Display) -> String {
    format!("{}{why}", nodespace_sync::state::REFUSED_PREFIX)
}

/// The error logged when a row cannot be set aside because the list of rows set aside is full.
fn set_aside_list_full_message(node_id: &str, node_type: &str, waiting: &str) -> String {
    format!(
        "The catch-up is stopped at row {node_id} ({node_type}): this device cannot apply it, and the list of rows it has set aside is full ({} rows or {} bytes), so this row cannot be set aside too. Fix or remove what the set-aside rows wait for, or the row in the workspace. {waiting}",
        nodespace_sync::state::MAX_PARKED_ROWS,
        nodespace_sync::state::MAX_PARKED_BYTES
    )
}

/// The keys a pulled schema row carries that are applied only when the schema is first made
/// here (see [`nodespace_sync::node_kinds::SCHEMA_DEFINITION_EXTRAS`]).
fn schema_extras_of(node: &nodespace_sync::pull::supabase::SupabaseNode) -> Vec<&'static str> {
    if node.node_type != "schema" {
        return Vec::new();
    }
    nodespace_sync::node_kinds::SCHEMA_DEFINITION_EXTRAS
        .into_iter()
        .filter(|k| node.properties.get(*k).is_some())
        .collect()
}

/// Set a pulled row aside in the durable sync state because core refused one of its keys,
/// and hold its node back from every push. Logged at warn level with the row and the reason,
/// once per row per process. Returns whether the row is parked, durably (its own table row,
/// written before this returns: no rewrite of the state file); on `false` nothing stays parked
/// and the caller must fail the row (halting the page), because a row that is not recorded
/// would be lost for good once the cursor passed it. That is also the answer when the durable
/// state is missing, the local node cannot be read, the row cannot be stored, or the limits
/// ([`nodespace_sync::state::MAX_PARKED_ROWS`] rows, [`nodespace_sync::state::MAX_PARKED_BYTES`]
/// bytes) are reached.
async fn park_refused_row(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    node: &nodespace_sync::pull::supabase::SupabaseNode,
    reason: String,
    field: String,
) -> bool {
    let durable = order_cache.lock().await.durable_handle();
    let Some(state) = durable else {
        return false;
    };
    let Ok(row) = serde_json::to_value(node) else {
        return false;
    };
    // The refused write changed nothing, so the node is here now exactly as it was before. A
    // read error is not "absent": without knowing, the row is not parked and the page halts.
    let existed = match read_local(ns, &node.id).await {
        Ok(local) => local.is_some(),
        Err(read) => {
            error!(node_id = %node.id, error = %read, "parked row: the local node could not be read; the row is not parked and the pull stops at it");
            return false;
        }
    };
    let mut state = state.lock().await;
    let core_type = node.node_type.as_str();
    let row_bytes = row.to_string().len();
    match state.park_row(
        &node.id,
        row,
        &reason,
        node.version,
        existed,
        (&field, core_type),
    ) {
        Ok(true) => {}
        Ok(false) => {
            let waiting = state.parked_fields_summary().unwrap_or_default();
            if row_bytes > nodespace_sync::state::MAX_PARKED_BYTES {
                // Never parkable, whatever else is parked: dropping it would lose it, so the
                // pull stops at it, loudly, until the row is made smaller in the workspace.
                error!(node_id = %node.id, field = %field, node_type = %node.node_type, bytes = row_bytes, limit = nodespace_sync::state::MAX_PARKED_BYTES, "parked rows: this single row is larger than the parked-rows limit, so it can never be parked and the pull stops at it");
            } else if first_report_of(&format!("park-list-full:{}", node.id)) {
                error!(node_id = %node.id, node_type = %node.node_type, "{}", set_aside_list_full_message(&node.id, &node.node_type, &waiting));
            }
            return false;
        }
        Err(store) => {
            error!(error = %store, node_id = %node.id, "parked row: it could not be stored; the row is not parked and the pull stops at it");
            return false;
        }
    }
    if first_report_of(&format!("parked:{}", node.id)) {
        warn!(
            node_id = %node.id,
            node_type = %node.node_type,
            reason = %reason,
            "a pulled row was set aside: core refused it (see the reason). It is tried again at the next session start, or once the field it names is declared; until then the workspace's copy stays untouched and this device sends nothing about the node"
        );
    }
    true
}

/// Release the parked entries of `items` (node id, the cloud version that was applied or, for
/// a delete, `i64::MAX`): an entry of that version or older goes and its node is released
/// from the push hold; a newer parked entry stays. The entry is a table row, deleted at once.
async fn unpark_applied<'a>(
    order_cache: &OrderCache,
    items: impl IntoIterator<Item = (&'a str, i64)>,
) {
    let Some(state) = order_cache.lock().await.durable_handle() else {
        return;
    };
    let mut state = state.lock().await;
    if state.parked_row_count() == 0 {
        return;
    }
    for (id, version) in items {
        state.unpark_row_up_to(id, version);
    }
}

/// The sync marks a pulled node gets once its row has been settled locally: the same step the
/// live apply and the page apply take, so the push sweep does not read the cloud's own content
/// as an unsynced local edit and send it back (bumping the cloud version for every peer), and
/// there is a merge base for later concurrent edits and a lost-delete record. `applied` is what
/// [`apply_change`] returned for the row.
fn mark_pulled_row(
    st: &mut SyncStateManager,
    id: &str,
    cloud_version: u64,
    content: Option<String>,
    applied: &Applied,
) {
    let local_v = applied.local_version.map(|v| v.max(0) as u64);
    if applied.converged {
        match local_v {
            Some(local_v) => {
                st.mark_synced_landed(id, synced_mark_version(local_v, cloud_version), local_v)
            }
            None => match applied.held_version {
                Some(held) => {
                    let held = held.max(0) as u64;
                    st.mark_synced_echo(id, synced_mark_version(held, cloud_version), held)
                }
                None => st.mark_synced_echo(id, cloud_version, cloud_version),
            },
        }
        if let Some(fingerprint) = content {
            st.record_synced_content(id, fingerprint, cloud_version);
        }
    }
    st.settle_incoming(&[id.to_string()]);
    if let Err(e) = st.flush_node_marks() {
        warn!(node_id = %id, error = %e, "pull: could not persist the sync mark");
    }
}

#[cfg(test)]
thread_local! {
    /// How many parked rows the retry actually applied or tried to apply on this test thread.
    static RETRY_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Builds the error an injected create failure returns.
#[cfg(test)]
pub(crate) type MakeError = fn() -> NodeServiceError;

#[cfg(test)]
thread_local! {
    /// Makes the create of the pulled node with this id fail with this error, as a busy store or
    /// a refusing rule would (the error is built per attempt).
    pub(crate) static FAIL_NODE_CREATES: std::cell::RefCell<Option<(String, MakeError)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Makes [`read_local`] fail on this test thread, as a store with a transient read error would.
    static FAIL_LOCAL_READS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The local node of `id`, read for the parked-row code: `Err` is a read error, which is not
/// "absent" (the caller must not take a missing node for a deleted one).
async fn read_local(
    ns: &Arc<NodeService>,
    id: &str,
) -> Result<Option<nodespace_core::Node>, NodeServiceError> {
    #[cfg(test)]
    if FAIL_LOCAL_READS.with(|f| f.get()) {
        return Err(NodeServiceError::InitializationError(
            "a transient read error".into(),
        ));
    }
    ns.get_node(id).await
}

/// Is `field` of `node_type` declared on this device now? `None` when it cannot be told (no
/// field name the refusal could be read from, a type with no schema, or a schema that cannot be
/// read): such an entry is tried only when `retry_parked_rows` runs in full (a session start, a
/// schema event), never on the tick, because a refused attempt can repeat forever.
async fn field_declared(ns: &Arc<NodeService>, node_type: &str, field: &str) -> Option<bool> {
    if field.is_empty() {
        return None;
    }
    let core_type = node_type;
    // A type with no schema node (an unknown name resolves to an empty field list) is "cannot
    // tell": never judged undeclared.
    match ns.get_schema_node(core_type).await {
        Ok(Some(_)) => {}
        _ => return None,
    }
    match ns.resolve_field_owners(core_type).await {
        Ok((fields, _, _)) => Some(fields.iter().any(|f| f.name == field)),
        Err(_) => None,
    }
}

/// Try every parked row again (at a session start and when a schema changes): a row whose
/// field has been declared applies and leaves the parked set; one whose named field is still
/// undeclared is skipped without touching anything. Each entry is handled under the pull's
/// `apply_gate` (the same one a page, a live row and a tombstone hold while they write and
/// mark), looked up by id and re-read under it, so a delete, a newer row or a release that
/// landed meanwhile is seen and a stale snapshot is never applied; the gate is held for one
/// entry at a time. Rows apply through [`apply_change`], so every gate holds, and get the same
/// sync marks a pulled row gets; the entry is released by a successful apply of that version or
/// a later one. A node that was on this device when the row was parked and has been deleted here
/// since is NOT brought back (its entry is dropped and its sync record forgotten, so the delete
/// is not pushed either); a node that cannot be read is left parked. A node holding an edit the
/// cloud row is about to overwrite (anything but the content last synced, or no record of one)
/// has that edit journaled first; if the journal cannot take it, nothing is applied and the row
/// stays parked. Returns how many were applied.
pub async fn retry_parked_rows(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
) -> usize {
    let applied = retry_parked(ns, pending_edges, order_cache, true).await;
    // A declaration that arrives with the schema node is also what a refused edge waits for.
    applied + retry_refused_typed_edges(ns, order_cache).await
}

/// [`retry_parked_rows`] for the tick and a lagged event channel: only entries whose named
/// field is now declared are tried. An entry whose field cannot be named (or whose type has no
/// schema, or whose stored row is unreadable) waits for a session start or a schema event, so a
/// row that keeps being refused is not applied, refused and re-parked every minute.
pub async fn retry_parked_rows_declared_only(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
) -> usize {
    let applied = retry_parked(ns, pending_edges, order_cache, false).await;
    applied + retry_refused_typed_edges(ns, order_cache).await
}

/// The last "N rows are parked" summary logged, so an unchanged one is not logged again.
static LAST_PARKED_SUMMARY: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

async fn retry_parked(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    full: bool,
) -> usize {
    let Some(state) = order_cache.lock().await.durable_handle() else {
        return 0;
    };
    let gate = state.lock().await.apply_gate();
    // A released row whose table delete failed is deleted now that the store may work again.
    let ids = {
        let mut st = state.lock().await;
        st.flush_parked_deletes();
        st.parked_ids()
    };
    retry_unjournaled_edits();
    let mut applied = 0;
    for id in ids {
        // Cheap checks first, outside the gate: an entry whose field is still undeclared
        // costs one schema read and no write.
        let Some(peek) = state.lock().await.parked_row(&id) else {
            continue;
        };
        // `expected_to_land`: the named field is declared, so the apply is expected to go through;
        // an entry whose field cannot be named is only tried, and may be refused again.
        let expected_to_land = match field_declared(ns, &peek.node_type, &peek.field).await {
            Some(false) => continue,
            Some(true) => true,
            None if full && !peek.row.is_null() => false,
            None => continue,
        };
        let _apply_step = gate.lock().await;
        // Re-read under the gate: gone (released by a delete or an apply) means nothing to do.
        let Some(entry) = state.lock().await.parked_row(&id) else {
            continue;
        };
        let Ok(node) = serde_json::from_value::<nodespace_sync::pull::supabase::SupabaseNode>(
            entry.row.clone(),
        ) else {
            warn!(node_id = %id, "parked row: the stored row could not be read; it stays parked");
            continue;
        };
        let local = match read_local(ns, &id).await {
            Ok(local) => local,
            Err(e) => {
                // A read error is not "absent": the entry stays parked and the node held.
                warn!(node_id = %id, error = %e, "a parked row stays parked: the local node could not be read");
                continue;
            }
        };
        if entry.existed_locally && local.is_none() {
            // Deleted on this device while parked. The delete is not pushed (the node is held
            // back, and this device never saw the field it would be deleting, so a delete would
            // take a peer's newer content from everyone): the sync record is forgotten so the
            // lost-delete recovery does not send it later, the cloud keeps its copy, and a
            // later change of it by a peer arrives as a normal pull.
            info!(node_id = %id, "a parked row is dropped: its node was deleted on this device (the delete is not pushed)");
            let mut st = state.lock().await;
            st.forget_synced_id(&id);
            st.unpark_row_up_to(&id, i64::MAX);
            continue;
        }
        // What the cloud row is about to overwrite, if anything: only when the version / time gate
        // lets the cloud row win and the local row is not simply the content last synced. For an
        // entry expected to land it is journaled BEFORE the apply (nothing else holds the edit
        // across a crash between the write and a later journal append; the journal drops an
        // identical record, so a repeat is harmless; if it cannot be journaled nothing is applied).
        // For an entry that may be refused again (its field cannot be named) nothing is journaled
        // up front, so a refused attempt journals nothing; if such a row does land, the edit is
        // journaled right after, and put back on the node if the journal cannot take it.
        let superseded = match &local {
            Some(local) => {
                let overwrites = classify_cloud_upsert(
                    local.version,
                    local.modified_at,
                    node.version,
                    node.modified_at,
                ) == UpsertGate::Apply;
                let unedited = synced_bases_of(order_cache, std::slice::from_ref(&id))
                    .await
                    .get(&id)
                    .is_some_and(|b| b.is_held_by(local));
                (overwrites && !unedited).then(|| {
                    (
                        local.clone(),
                        superseded_local_edit(
                            local,
                            ConflictCause::Occ,
                            node.version,
                            node.modified_at,
                        ),
                    )
                })
            }
            None => None,
        };
        if expected_to_land {
            if let Some((_, edit)) = &superseded {
                if !record_superseded_edit(edit.clone()) {
                    warn!(node_id = %id, "a parked row stays parked: this device's edit of the node could not be saved to the conflict journal first");
                    continue;
                }
            }
        }
        #[cfg(test)]
        RETRY_ATTEMPTS.with(|n| n.set(n.get() + 1));
        let change = RemoteApply::NodeUpsert {
            node: Box::new(node),
        };
        let synced = change.synced_node();
        let content = change.synced_content();
        // The write-ahead flag the live apply sets before the write, settled after it.
        if let Some((sid, _)) = &synced {
            let mut st = state.lock().await;
            st.note_incoming(&[(sid.clone(), content.clone())]);
            if let Err(e) = st.flush_node_marks() {
                warn!(node_id = %sid, error = %e, "parked row: could not persist the incoming-row flag");
            }
        }
        match apply_change(ns, pending_edges, order_cache, change).await {
            Ok(a) => {
                if let Some((sid, cloud_v)) = &synced {
                    let mut st = state.lock().await;
                    if a.parked {
                        st.settle_incoming(std::slice::from_ref(sid));
                    } else {
                        mark_pulled_row(&mut st, sid, *cloud_v, content, &a);
                    }
                }
                // Landed means written locally: a refused, re-parked, kept-local or already-converged
                // outcome is neither counted nor journaled after the fact.
                if let Some(landed) = a.local_version {
                    applied += 1;
                    info!(node_id = %id, "a parked row applied: its field is declared now");
                    if !expected_to_land {
                        if let Some((snapshot, edit)) = superseded {
                            journal_or_restore(ns, &id, &snapshot, edit, landed).await;
                        }
                    }
                }
            }
            Err(()) => {
                if let Some((sid, _)) = &synced {
                    state
                        .lock()
                        .await
                        .settle_incoming(std::slice::from_ref(sid));
                }
            }
        }
    }
    let waiting = state.lock().await.status_notice();
    {
        let mut last = LAST_PARKED_SUMMARY
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if *last != waiting {
            if let Some(summary) = &waiting {
                warn!("{summary}");
            }
            *last = waiting;
        }
    }
    applied
}

/// Superseded edits the journal could not take and that could not be put back on their node: kept
/// here (never in a log) and appended again at the next retry pass.
#[cfg(not(test))]
static UNJOURNALED_EDITS: std::sync::Mutex<Vec<SupersededEdit>> = std::sync::Mutex::new(Vec::new());

#[cfg(test)]
thread_local! {
    /// Per test thread, so tests running in parallel do not drain each other's edits.
    static UNJOURNALED_EDITS: std::cell::RefCell<Vec<SupersededEdit>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Run `f` on the held edits.
fn with_unjournaled<R>(f: impl FnOnce(&mut Vec<SupersededEdit>) -> R) -> R {
    #[cfg(not(test))]
    {
        f(&mut UNJOURNALED_EDITS.lock().unwrap_or_else(|p| p.into_inner()))
    }
    #[cfg(test)]
    {
        UNJOURNALED_EDITS.with(|v| f(&mut v.borrow_mut()))
    }
}

/// Append the edits [`UNJOURNALED_EDITS`] holds, keeping those the journal still refuses.
fn retry_unjournaled_edits() {
    let held: Vec<SupersededEdit> = with_unjournaled(std::mem::take);
    let still: Vec<SupersededEdit> = held
        .into_iter()
        .filter(|edit| !record_superseded_edit(edit.clone()))
        .collect();
    if !still.is_empty() {
        with_unjournaled(|v| v.extend(still));
    }
}

/// Journal the local edit an unnamed-field parked row's apply has just overwritten (a row that
/// landed). If the journal cannot take it, the edit's CONTENT is put back on the node, written
/// against the version the apply landed at, so a newer edit by the person is a version conflict
/// and is kept (properties are not written back: they would replace the cloud fields the apply
/// just brought in). If that fails too, the edit stays in memory and is appended again at the
/// next retry pass. Only the node id and a length are ever logged, never the text.
async fn journal_or_restore(
    ns: &Arc<NodeService>,
    id: &str,
    snapshot: &nodespace_core::Node,
    edit: SupersededEdit,
    landed_version: i64,
) {
    if record_superseded_edit(edit.clone()) {
        return;
    }
    error!(node_id = %id, "a parked row overwrote this device's edit and the conflict journal could not take it: the edit's content is being put back on the node");
    let restored = ns
        .update_node(
            id,
            landed_version,
            NodeUpdate {
                content: Some(snapshot.content.clone()),
                ..Default::default()
            },
        )
        .await
        .is_ok();
    if !restored {
        error!(node_id = %id, bytes = snapshot.content.len(), "the overwritten edit could not be put back either; it is kept in memory and appended to the journal at the next retry pass");
        with_unjournaled(|v| v.push(edit));
    }
}

/// Apply one remote change. `Err(())` = hard failure, returned only when a
/// **node** upsert/delete fails — so the reconnect replay can stop advancing the
/// cursor past an unapplied row (a failed row is retried next reconnect, never
/// skipped forever). Relationship-apply failures are logged but return `Ok` (they
/// carry no `sync_seq`, and an edge can legitimately race ahead of its node rows).
pub async fn apply_change(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    change: RemoteApply,
) -> Result<Applied, ()> {
    // The settings node and its `has_role` edge stay on the device (ADR-083 §2): a
    // pull never writes or deletes them. The change is settled without effect, so a
    // cursor may advance past it.
    if change.touches_device_local_state() {
        debug!(id = %change.id(), "apply: skipped, the settings node and its edges stay on the device");
        return Ok(Applied::no_node(true));
    }
    // A cloud edge delete leaves no tombstone: an edge kept waiting under that id must go
    // now, whatever else the delete does, or it would be put back and applied later.
    match &change {
        RemoteApply::RelDelete { rel } => {
            forget_waiting_edge_deleted(order_cache, pending_edges, &rel.id).await
        }
        RemoteApply::RelDeleteById { id } => {
            forget_waiting_edge_deleted(order_cache, pending_edges, id).await
        }
        _ => {}
    }
    // The extension's own schemas and what is filed under them are created by every
    // install itself; the cloud copy never replaces or removes the local one.
    if is_extension_local(&change) {
        debug!(id = %change.id(), "apply: skipped, the extension's own schema stays on the device");
        return Ok(Applied::no_node(true));
    }
    // An AI chat, anything under one and any edge touching one stays out of the
    // pull while chat sync is off: the change is settled without effect, so a
    // frozen cloud copy never overwrites what the person continued locally.
    if withheld_from_pull(order_cache, &change).await {
        debug!(id = %change.id(), "apply: skipped, AI chat sync is off");
        if let RemoteApply::NodeUpsert { node } = &change {
            pin_children_of_arrived_chat(pending_edges, order_cache, &node.id).await;
        }
        return Ok(Applied::no_node(true));
    }
    let mut local_version = None;
    // Only a node upsert whose content the local row now holds sets this — see
    // `Applied::converged`.
    let mut converged = false;
    // Set when the upsert found the local row already holding the cloud row's content.
    let mut held_version = None;
    match change {
        RemoteApply::NodeUpsert { node } => {
            // Tombstone (ADR-042): a soft-deleted cloud row arrives here as
            // an upsert (Realtime UPDATE, or a `sync_seq > cursor` catch-up row).
            // A delete WINS over any concurrent local edit, so remove the local
            // node unconditionally — no version / modified_at gate. This is the
            // only path that delivers a delete to a peer that was offline or had a
            // concurrent edit (the upsert-only catch-up never carried a hard
            // DELETE). The superseded local edit is preserved to the local-only
            // conflict journal first, so the text is recoverable (the node is
            // not).
            if node.is_deleted {
                // The workspace deleted the row: a parked copy of it must never be applied.
                unpark_applied(order_cache, [(node.id.as_str(), i64::MAX)]).await;
                // A read error is not "absent": the tombstone is reported failed, so the
                // cursor stays below it and the replay applies it again.
                let existing = ns.get_node(&node.id).await.map_err(|e| {
                    error!(node_id = %node.id, error = %e, "apply: tombstone not applied — the local node could not be read");
                })?;
                if let Some(existing) = existing {
                    let dropped = drop_local_subtree_journaled(
                        ns,
                        order_cache,
                        &existing,
                        Some(node.version),
                        Some(node.modified_at),
                        Some(&Tombstone::of(&node)),
                        "tombstone",
                    )
                    .await?;
                    if dropped == LocalDrop::Held {
                        return Ok(Applied::held_tombstone());
                    }
                }
                return Ok(Applied::no_node(true));
            }
            // A row in a shape Sync no longer reads (a retired `sync-*` type or bucket, a
            // `plugin:`-prefixed state key): the workspace does not send one at the level
            // this build requires, so one that arrives is not applied as it is. It is set
            // aside like a row core refused, held back from every push, and the cursor goes on.
            if let Some(why) =
                nodespace_sync::node_kinds::retired_shape(&node.node_type, &node.properties)
            {
                let reason = refused_reason(format!(
                    "the row is in a shape this version of Sync does not accept: {why}"
                ));
                if park_refused_row(ns, order_cache, &node, reason, String::new()).await {
                    return Ok(Applied::parked_row());
                }
                error!(node_id = %node.id, "apply: a row in a retired shape could not be parked");
                return Err(());
            }
            // A schema row's parent, relationships and description are applied only when the
            // schema is first made here: they are left out of the row's digest, so a later row
            // changing only those looks unchanged. Said once, rather than ignored silently.
            let extras = schema_extras_of(&node);
            if !extras.is_empty()
                && ns.get_node(&node.id).await.ok().flatten().is_some()
                && first_report_of(&format!("schema-extras:{}:{}", node.id, node.version))
            {
                info!(node_id = %node.id, keys = ?extras, "apply: a pulled schema row carries keys that are only applied when the schema is first made here; a change to them is not applied to the schema already held");
            }
            // The custom fields and relationships the row depends on are declared before core
            // sees it; one this device cannot take over holds the row, named, and changes nothing.
            if let Some(problem) = declare_from_row(ns, &node).await {
                if park_refused_row(ns, order_cache, &node, problem.reason(), String::new()).await {
                    return Ok(Applied::parked_row());
                }
                error!(node_id = %node.id, "apply: a row whose definition this device cannot take over could not be parked");
                return Err(());
            }
            let core = node.to_core_node();
            // A comment or a reply not on this device yet is created only with the link that
            // places it: it lands with that link, or is held until it arrives.
            let new_thread = match thread_kind(ns, &core.node_type).await {
                Some(kind) => match read_local(ns, &core.id).await {
                    Ok(None) => Some(kind),
                    Ok(Some(_)) => None,
                    Err(e) => {
                        error!(node_id = %core.id, error = %e, "apply: the local node could not be read");
                        return Err(());
                    }
                },
                None => None,
            };
            let mut local_retained = false;
            let base = synced_bases_of(order_cache, std::slice::from_ref(&core.id))
                .await
                .remove(&core.id);
            let upsert = match new_thread {
                Some(kind) => match land_new_thread_row(ns, pending_edges, &core, kind).await {
                    ThreadLanding::Landed(landed) => Ok(UpsertApplied::Written(landed)),
                    ThreadLanding::Failed(e) => Err(e),
                    ThreadLanding::Hold => {
                        if park_refused_row(
                            ns,
                            order_cache,
                            &node,
                            held_for_link_reason(kind),
                            String::new(),
                        )
                        .await
                        {
                            debug!(node_id = %core.id, "apply: a comment or reply is held until the link that places it arrives");
                            return Ok(Applied::parked_row());
                        }
                        error!(node_id = %core.id, "apply: a comment or reply waiting for its link could not be set aside");
                        return Err(());
                    }
                },
                None => apply_node_upsert(ns, &core.id, &core, core.version, base.as_ref()).await,
            };
            match upsert {
                Ok(UpsertApplied::Written(landed)) => {
                    local_version = Some(landed);
                    converged = true;
                }
                // Nothing written, but the row already holds this cloud content —
                // honest to record synced, and doing so is what stops the sweep
                // re-uploading the tenant on every reconnect.
                Ok(UpsertApplied::AlreadyConverged) => converged = true,
                // Nothing written because the row already holds the cloud content at its
                // own version: converged, and the mark is made at that local version.
                Ok(UpsertApplied::Unchanged(version)) => {
                    converged = true;
                    held_version = Some(version);
                }
                // Nothing written and the local row kept its own content: recording
                // a sync mark here would claim a descent this device never had.
                Ok(UpsertApplied::LocalRetained) => {
                    local_retained = true;
                    // The workspace holds this row: a seeded root a member's bind held back
                    // is held no longer, so the edit it kept goes through the ordinary
                    // push and conflict path instead of being withheld for good.
                    release_held_roots(order_cache, [&core.id]).await;
                }
                // Core refuses a key the row's type does not declare on this device (a peer's
                // custom field: schemas are device-only, so the declaration did not sync).
                // That is not a reason to stop the pull for good: the row is set aside whole,
                // the node is held back from every push (the workspace's copy is never
                // touched), and the cursor goes on. It applies again once the field is
                // declared (see `retry_parked_rows`).
                Err(e) if is_undeclared_key_refusal(&e) => {
                    let field = undeclared_field(&e, &node);
                    if park_refused_row(ns, order_cache, &node, e.to_string(), field).await {
                        return Ok(Applied::parked_row());
                    }
                    error!(node_id = %core.id, error = %e, "apply: node upsert refused and the row could not be parked");
                    return Err(());
                }
                // Core refuses the row for a reason that is the same on every attempt (the row
                // breaks a rule of its type, or its type is not known here): retrying it would
                // only stop the pull at it for good. It is set aside whole like the refusal
                // above, the node is held back from every push, and the cursor goes on.
                // It is tried again at the next session start.
                Err(e) if is_permanent_refusal(&e) => {
                    if park_refused_row(ns, order_cache, &node, refused_reason(&e), String::new())
                        .await
                    {
                        forget_halts(&core.id);
                        return Ok(Applied::parked_row());
                    }
                    error!(node_id = %core.id, error = %e, "apply: node upsert refused and the row could not be parked");
                    return Err(());
                }
                // Anything else may pass on its own (the store was busy, a parent or an edge
                // has not landed yet): the cursor holds and the row is pulled again. Only so
                // many times in a row, though: core reports a lasting refusal (a trigger) the
                // way it reports a busy store, so the row that has halted the pull
                // `MAX_CONSECUTIVE_HALTS` times in a row is set aside with its last error.
                Err(e) => {
                    error!(node_id = %core.id, error = %e, "apply: node upsert failed");
                    let (halts, last) = note_halt(&core.id, &e.to_string());
                    if halts >= halt_bound_for(&e) {
                        let reason = refused_reason(format!(
                            "not applied after {halts} tries in a row; the last error was: {last}"
                        ));
                        if park_refused_row(ns, order_cache, &node, reason, String::new()).await {
                            forget_halts(&core.id);
                            return Ok(Applied::parked_row());
                        }
                    }
                    return Err(());
                }
            }
            forget_halts(&core.id);
            // The row applied (or the local row kept its own): an entry parked for this node
            // at this version or an older one is released, with its push hold.
            unpark_applied(order_cache, [(core.id.as_str(), core.version)]).await;
            // Re-derive this node's outgoing mentions from its content (S5).
            // Mentions are a pure function of content (`nodespace://<id>`) and
            // are never replicated as edges — the receiver reproduces them locally,
            // the same derivation the editor does, so backlinks stay consistent.
            // When the local row kept its own text, its links derive from that text, not
            // from the older cloud text that was not written.
            let mention_content = if local_retained {
                ns.get_node(&core.id)
                    .await
                    .ok()
                    .flatten()
                    .map(|n| n.content)
            } else {
                Some(core.content.clone())
            };
            if let Some(mention_content) = mention_content {
                reconcile_mentions_remembering(ns, order_cache, &core.id, &mention_content).await;
            }
            // Links from notes that arrived ahead of this one, waiting for it.
            resolve_pending_mentions(ns, order_cache, [&core.id]).await;
            // The node just landed — retry any has_child edges that arrived ahead
            // of it (referencing it as child OR parent) and were buffered, so an
            // orphaned child finally attaches under its parent in this window.
            drain_pending_edges(ns, pending_edges, order_cache, &core.id).await;
        }
        RemoteApply::NodeDelete { id } => {
            // A hard delete of the row: a parked copy of it must never be applied.
            unpark_applied(order_cache, [(id.as_str(), i64::MAX)]).await;
            // A hard DELETE wins like a tombstone: same journaled cascade, so the
            // typed text under the node is recoverable.
            // A read error is not "absent": the delete is reported failed so it is held.
            if let Some(existing) = ns.get_node(&id).await.map_err(|_| ())? {
                drop_local_subtree_journaled(
                    ns,
                    order_cache,
                    &existing,
                    None,
                    None,
                    None,
                    "node delete",
                )
                .await?;
            }
        }
        RemoteApply::RelUpsert { rel } if rel.relationship_type == "has_child" => {
            // TEXT id columns: in_node/out_node ARE the local ids (date-page parent
            // `2026-06-08` etc.) — no symbolic restore needed (ADR-037).
            let parent = rel.in_node.clone();
            let child = rel.out_node.clone();
            // The sender's authoritative sibling order (S2). Absent on
            // legacy edges → apply_has_child falls back to append-at-end.
            let order = rel.properties.get("order").and_then(|v| v.as_f64());
            // The device that wrote the link, when its build says so. A link has no record
            // version to tell this device's own write from a peer's, so the name is what
            // does: a link this device wrote and already holds is not applied back onto
            // itself, whichever way it arrives (live or in a catch-up).
            let origin = nodespace_sync::push::postgrest::edge_origin(&rel.properties);
            if let Some(origin) = origin {
                if own_device_id(order_cache).await.as_deref() == Some(origin)
                    && ns
                        .get_parent(&child)
                        .await
                        .ok()
                        .flatten()
                        .map(|p| p.id)
                        .as_deref()
                        == Some(parent.as_str())
                {
                    debug!(parent = %parent, child = %child, "apply: skip (own link — this device wrote it and holds it)");
                    // What the cloud holds is still remembered: a later delete of the
                    // edge is named by its id, and the orders place a peer's edge.
                    if let Some(o) = order {
                        order_cache
                            .lock()
                            .await
                            .order
                            .insert((parent.clone(), child.clone()), o);
                    }
                    cache_edge_endpoint(order_cache, &rel.id, &parent, &child).await;
                    return Ok(Applied::no_node(true));
                }
            }
            let exact = origin.is_some() && order.is_some();
            // An older cloud parent edge replayed over a move made here and not yet
            // pushed (the cloud still holds the edge from before the move) must not
            // move the note back: it is the cloud that is behind. The sweep pushes the
            // move; settled without effect so the cursor passes this edge. Judged before
            // the edge is recorded as known below: whether this device has already
            // applied it is part of the evidence.
            let incoming =
                classify_incoming_parent_edge(ns, order_cache, &parent, &child, rel.edge_time())
                    .await;
            let previous_parent = ns.get_parent(&child).await.ok().flatten().map(|p| p.id);
            if matches!(incoming, IncomingParentEdge::KeepLocalMove) {
                debug!(parent = %parent, child = %child, "apply: a cloud parent edge older than this device's own move of the note — keeping the move for the sweep to push");
                return Ok(Applied::no_node(true));
            }
            if let Err(e) = apply_has_child(ns, order_cache, &parent, &child, order, exact).await {
                // Node and relationship realtime streams are independent — the edge
                // can beat its node rows. Buffer it and retry when the missing node
                // lands (drain_pending_edges), instead of dropping it and leaving
                // the child orphaned / invisible under its parent forever.
                debug!(parent = %parent, child = %child, error = %e, "apply: create_parent_edge failed (node not landed yet) — buffering edge for retry");
                buffer_edge(
                    &mut *pending_edges.lock().await,
                    PendingEdge::HasChild {
                        child,
                        parent,
                        edge_at: rel.edge_time(),
                        order,
                        exact,
                    },
                );
                // deferred — buffered, not durably applied
                return Ok(Applied::no_node(false));
            }
            // Remember the deterministic edge id → endpoints (write-through to
            // the durable table for a persistent cache) so a later PK-only
            // realtime DELETE for this edge can be resolved — even from a
            // process that restarted since this upsert (S4). Only once it APPLIED: an
            // edge in the table is one this device holds, which is what tells a move
            // made here from a parent the cloud gave it.
            cache_edge_endpoint(order_cache, &rel.id, &parent, &child).await;
            forget_replaced_parent_edge(order_cache, previous_parent.as_deref(), &parent, &child)
                .await;
            // The cloud's move is the newer: it applied above, and the move made here that
            // lost is saved in the journal.
            if let IncomingParentEdge::CloudMoveWins {
                local_parent,
                local_edge_at,
            } = &incoming
            {
                journal_lost_local_move(
                    ns,
                    &parent,
                    &child,
                    rel.edge_time(),
                    local_parent,
                    *local_edge_at,
                )
                .await;
            }
        }
        // A remote has_child edge DELETE (a node moved/unparented on another
        // device) → remove the local edge so the child detaches here too.
        // Best-effort: a missing local edge (already gone, or never landed) is a
        // no-op. Endpoints are raw TEXT ids, matching the local ids.
        RemoteApply::RelDelete { rel } if rel.relationship_type == "has_child" => {
            detach_has_child(ns, &rel.in_node, &rel.out_node).await;
            purge_buffered_link(pending_edges, ("has_child", &rel.in_node, &rel.out_node)).await;
            forget_local_move(order_cache, &rel.out_node).await;
            // Keep the durable table bounded to edges that currently exist —
            // this one just stopped existing.
            forget_edge_endpoint(order_cache, &rel.id).await;
        }
        // PK-only realtime DELETE (the common case — see EdgeCache::endpoints):
        // resolve the deterministic edge id to its endpoints and detach. This
        // resolves correctly even in a fresh process that never itself saw the
        // edge upserted, as long as SOME process persisted it durably before
        // restarting — an id truly never recorded by any session (or not a
        // has_child edge) is a no-op; the relationship sweep reconciles it on
        // the next reconnect.
        RemoteApply::RelDeleteById { id } => {
            // A member_of edge still waiting in the buffer is named by its derived id.
            purge_buffered_member_of_by_id(pending_edges, &id).await;
            // A typed edge is named by its recorded kind: the id alone cannot tell its
            // type, which the other kinds' endpoint cache does not hold.
            if let Some(edge) = recorded_typed_edge(order_cache, &id).await {
                drop_typed_edge(
                    ns,
                    pending_edges,
                    order_cache,
                    &edge.in_node,
                    &edge.out_node,
                    &edge.rel_type,
                )
                .await;
                return Ok(Applied::no_node(true));
            }
            purge_buffered_typed_by_id(pending_edges, &id).await;
            match resolve_edge_endpoint(order_cache, &id).await {
                // A recorded member_of edge (collection, member): the note left the
                // collection on another device. The id tells the two kinds apart, as
                // both are derived from their endpoints.
                Some((collection, member))
                    if nodespace_sync::push::postgrest::member_of_edge_id(&collection, &member)
                        == id =>
                {
                    if let Err(e) = ns
                        .delete_relationship(&member, "member_of", &collection)
                        .await
                    {
                        debug!(member = %member, collection = %collection, error = %e, "apply: member_of edge delete (by id) — local edge absent, skipping");
                    }
                    forget_edge_endpoint(order_cache, &id).await;
                }
                // A recorded mention edge (source, target): the other device took the
                // mention out. The id tells it from a parent edge, as both are derived
                // from their endpoints.
                Some((source, target))
                    if nodespace_sync::push::supabase::edge_id(&source, &target, "mentions")
                        == id =>
                {
                    drop_pulled_mention(ns, &source, &target).await;
                    forget_edge_endpoint(order_cache, &id).await;
                }
                Some((parent, child)) => {
                    detach_has_child(ns, &parent, &child).await;
                    purge_buffered_link(pending_edges, ("has_child", &parent, &child)).await;
                    forget_local_move(order_cache, &child).await;
                    forget_edge_endpoint(order_cache, &id).await;
                }
                None => {
                    debug!(edge_id = %id, "apply: has_child edge delete (by id) — endpoints not cached, skipping")
                }
            }
        }
        // member_of (collection membership). The desktop app resolves a
        // collection's contents from its members' `member_of` edges, so a
        // recipient that only got node CONTENT (NodeUpsert never carries the edge)
        // renders every collection empty — clicking a synced collection shows
        // nothing. Reproduce the edge locally so membership is browsable.
        //
        // Direction: the cloud stores member_of as in_node=collection,
        // out_node=member; core stores it reversed (source=member,
        // target=collection — sqlite_store: "in_node = child/member, out_node =
        // parent/collection"). So map out_node→source, in_node→target.
        // `create_relationship` validates the target is a collection node and is
        // idempotent (a re-pulled or self-echoed edge is a no-op); the empty
        // edge_data takes the atomic auto-order `add_to_collection` path. This is
        // echo-safe both ways: `pushable_edge_row` deliberately skips member_of
        // (it's written by the atomic node insert, not as a separate edge), and
        // the apply NodeService is `sync-service`-tagged so the emitted event is
        // L1-dropped by the push consumer.
        RemoteApply::RelUpsert { rel } if rel.relationship_type == "member_of" => {
            let member = rel.out_node.clone();
            let collection = rel.in_node.clone();
            if member_removal_owed(order_cache, &collection, &member).await {
                debug!(member = %member, collection = %collection, "apply: member_of edge skipped — its removal here is still owed to the cloud");
                return Ok(Applied::no_node(true));
            }
            if let Err(e) = ns
                .create_relationship(&member, "member_of", &collection, serde_json::json!({}))
                .await
            {
                if is_permanent_relationship_rejection(&e.to_string()) {
                    // A deterministic validation rejection: the local store
                    // permanently refuses a member_of edge whose member is a
                    // non-root content node (root-only membership, ADR-059 §2).
                    // This refusal is identical on every retry, so holding the
                    // cursor for it would wedge incremental sync forever — an older
                    // client can keep pushing the offending edge and each apply
                    // refuses it, so the cursor never advances past it. Skip the
                    // edge, record enough to trace its origin, and let the cursor
                    // advance so convergence continues.
                    if first_report_of(&format!("edge:{member}:{collection}")) {
                        warn!(member = %member, collection = %collection, reason = %e, "apply: member_of edge permanently rejected (member is not a root node) — skipping edge and advancing cursor");
                    } else {
                        debug!(member = %member, collection = %collection, "apply: member_of edge still permanently rejected (member is not a root node) — skipping");
                    }
                    return Ok(Applied::no_node(true));
                }
                // Transient failure. The node replay runs to completion before this
                // sweep, so on a full catch-up both endpoints are already present; a
                // failure here means a live member_of edge beat its member (or its
                // collection). Buffer it for the landing of the missing endpoint, as
                // has_child does (the live edge carries no sequence that would ask for
                // a catch-up), and hold the cursor (Ok(false)) so the next reconnect
                // re-pulls it should the buffer be lost first.
                debug!(member = %member, collection = %collection, error = %e, "apply: member_of edge create failed (endpoint not landed yet) — buffering edge for retry");
                buffer_edge(
                    &mut *pending_edges.lock().await,
                    PendingEdge::MemberOf { member, collection },
                );
                return Ok(Applied::no_node(false));
            }
            // Remember the cloud edge: a PK-only realtime DELETE of it can then be
            // resolved to (collection, member), and the connect-time reconcile has
            // a base to judge a removal made while this device was offline against.
            cache_edge_endpoint(order_cache, &rel.id, &collection, &member).await;
        }
        // A remote member_of DELETE (a node left / was removed from a collection
        // elsewhere) → drop the local edge so the collection's contents match.
        // Best-effort: a missing local edge is a no-op. Endpoints mirror the
        // create mapping (member = out_node, collection = in_node).
        RemoteApply::RelDelete { rel } if rel.relationship_type == "member_of" => {
            if let Err(e) = ns
                .delete_relationship(&rel.out_node, "member_of", &rel.in_node)
                .await
            {
                debug!(member = %rel.out_node, collection = %rel.in_node, error = %e, "apply: member_of edge delete — local edge absent, skipping");
            }
            // The edge may still be waiting in the buffer for an endpoint: the cloud
            // deleted it, so the endpoint landing must not create it.
            purge_buffered_link(pending_edges, ("member_of", &rel.in_node, &rel.out_node)).await;
            // Keep the durable table bounded to edges that currently exist, as the
            // has_child and by-id deletes do.
            forget_edge_endpoint(order_cache, &rel.id).await;
        }
        // A mention edge: the source's content stays the authority for which edges
        // exist, so the edge applies only where the source holds the marker.
        RemoteApply::RelUpsert { rel } if rel.relationship_type == "mentions" => {
            apply_pulled_mention(ns, order_cache, &rel.id, &rel.in_node, &rel.out_node).await;
        }
        RemoteApply::RelDelete { rel } if rel.relationship_type == "mentions" => {
            drop_pulled_mention(ns, &rel.in_node, &rel.out_node).await;
            forget_edge_endpoint(order_cache, &rel.id).await;
        }
        // Every other kind of edge between two nodes (a task's assignee and project, decision
        // links, blocks, duplicates, relates_to, a relationship a person declared): the
        // workspace's row is applied as the edge, properties included. Edges of the
        // device-only kinds never reach here (the pull drops them first).
        RemoteApply::RelUpsert { rel }
            if nodespace_sync::typed_edges::is_typed_edge(
                &rel.in_node,
                &rel.out_node,
                &rel.relationship_type,
            ) =>
        {
            if typed_edge_is_ours(order_cache, &rel.id).await {
                debug!(kind = %rel.relationship_type, "apply: typed edge skipped — this device's own copy of it is still owed to the workspace");
                return Ok(Applied::no_node(true));
            }
            match apply_typed_edge(
                ns,
                order_cache,
                &rel.in_node,
                &rel.out_node,
                &rel.relationship_type,
                &rel.properties,
                rel.sync_seq,
            )
            .await
            {
                // A comment created with its link here: the replies that waited for it attach.
                TypedApply::Applied
                    if rel.relationship_type == nodespace_core::models::COMMENT_ON =>
                {
                    drain_pending_edges(ns, pending_edges, order_cache, &rel.in_node).await
                }
                TypedApply::Applied => {}
                // A newer value of a one-valued relationship is held here: this older row
                // is settled without effect (the newest wins on every device). Kept, when the
                // newer value is not delivered yet, in case the workspace refuses it.
                TypedApply::Superseded { keep } => {
                    note_superseded(
                        order_cache,
                        (&rel.in_node, &rel.out_node, &rel.relationship_type),
                        &rel.properties,
                        rel.sync_seq,
                        keep,
                    )
                    .await
                }
                // Node and relationship streams are independent: the edge can beat its
                // node. Buffered for the landing of the missing node, and the cursor is
                // held so a restart before then re-pulls it.
                TypedApply::Waiting => {
                    buffer_typed_edge(
                        pending_edges,
                        order_cache,
                        PendingEdge::Typed {
                            in_node: rel.in_node.clone(),
                            out_node: rel.out_node.clone(),
                            kind: rel.relationship_type.clone(),
                            properties: rel.properties.clone(),
                            seq: rel.sync_seq,
                        },
                    )
                    .await;
                    return Ok(Applied::no_node(false));
                }
                // The local store could not say (it is busy, a transaction failed): not an
                // answer about the edge. The cursor is held and the row is pulled again.
                TypedApply::Transient => return Err(()),
                // The local store refuses the edge as it stands (the relationship is not
                // declared here yet, the target is of another type, an edge-field rule): the
                // cursor passes it and the person is told, so it neither wedges the pull nor
                // vanishes. It is applied again when a schema changes (a declaration that
                // arrives after the edge), see `retry_refused_typed_edges`.
                TypedApply::Refused(reason) => {
                    record_typed_edge(
                        order_cache,
                        TypedEdge::not_applied(
                            &rel.in_node,
                            &rel.out_node,
                            &rel.relationship_type,
                            &reason,
                            &rel.properties,
                        )
                        .with_seq(rel.sync_seq),
                    )
                    .await;
                }
            }
        }
        RemoteApply::RelDelete { rel }
            if nodespace_sync::typed_edges::is_typed_edge(
                &rel.in_node,
                &rel.out_node,
                &rel.relationship_type,
            ) =>
        {
            drop_typed_edge(
                ns,
                pending_edges,
                order_cache,
                &rel.in_node,
                &rel.out_node,
                &rel.relationship_type,
            )
            .await;
        }
        // An edge of a kind that stays on this device is never applied from the workspace.
        RemoteApply::RelUpsert { .. } | RemoteApply::RelDelete { .. } => {}
    }
    Ok(Applied {
        durable: true,
        local_version,
        converged,
        held_tombstone: false,
        held_version,
        parked: false,
    })
}

/// Outcome of [`apply_cold_rel_sweep_batched`], driving how far the caller may advance
/// the relationship cursor.
#[derive(Debug, PartialEq, Eq)]
pub enum ColdRelSweep {
    /// The ENTIRE set applied via the fast path — advance the cursor to the page max.
    Applied,
    /// The present-endpoint edges applied fast, but some `has_child` or `member_of` edges
    /// were deferred to the in-memory `pending_edges` (a node they name hadn't landed yet).
    /// The cursor MUST NOT advance past the earliest deferred edge: it lives only in
    /// memory until [`drain_pending_edges`] re-applies it, so a restart before then would
    /// lose it AND never re-pull it. The caller caps its advance at `first_deferred_seq`
    /// minus one; the bulk-applied edges beyond that simply re-apply idempotently on the
    /// re-pull. `first_deferred_seq` is the minimum `sync_seq` among the deferred edges.
    Deferred { first_deferred_seq: u64 },
    /// The fast path bailed — the caller runs the full per-row fallback, which is
    /// idempotent (`create_parent_edge` no-ops an existing edge; the member_of add is
    /// existence-checked), so any edges the batch already committed are re-visited
    /// harmlessly.
    FellBack,
}

/// How far the reconnect rel cursor may advance after a batched cold sweep, given the
/// page's max `sync_seq` (`rel_max`). `Applied` advances to the page max; `Deferred`
/// holds the cursor one below the earliest edge buffered to the in-memory
/// `pending_edges`, so a restart before it drains re-pulls it rather than skipping it
/// (the bulk-applied edges past that seq re-apply idempotently on the re-pull).
///
/// Not meaningful for `FellBack` — that path runs the per-row loop, which computes its
/// own contiguous-applied watermark — so it maps to `rel_max` here and the caller never
/// consults it on that branch.
pub fn cold_rel_cursor_advance(outcome: &ColdRelSweep, rel_max: Option<u64>) -> Option<u64> {
    match outcome {
        ColdRelSweep::Deferred { first_deferred_seq } => {
            let floor = first_deferred_seq.saturating_sub(1);
            Some(rel_max.map_or(floor, |rc| rc.min(floor)))
        }
        _ => rel_max,
    }
}

/// How many ids a failure line names; the rest are only counted.
const MISSING_ENDPOINT_SAMPLE: usize = 5;

/// The nodes a `has_child` batch names that this device does not hold: `(count, sample)`
/// for the children and for the parents.
struct MissingEndpoints {
    children: (usize, Vec<String>),
    parents: (usize, Vec<String>),
}

/// Which endpoints of `edges` (`(parent, child, order)`) are absent locally, to say what a
/// failed bulk insert tripped over. One batched read; when it fails nothing is named.
async fn missing_has_child_endpoints(
    ns: &Arc<NodeService>,
    edges: &[(String, String, f64)],
) -> MissingEndpoints {
    let ids: Vec<String> = edges
        .iter()
        .flat_map(|(parent, child, _)| [parent.clone(), child.clone()])
        .collect();
    let present = ns.store().get_nodes_by_ids(&ids).await.unwrap_or_default();
    let missing_of = |pick: fn(&(String, String, f64)) -> &String| {
        let mut seen = HashSet::new();
        let absent: Vec<String> = edges
            .iter()
            .map(pick)
            .filter(|id| !present.contains_key(*id) && seen.insert((*id).clone()))
            .cloned()
            .collect();
        let count = absent.len();
        (
            count,
            absent.into_iter().take(MISSING_ENDPOINT_SAMPLE).collect(),
        )
    };
    MissingEndpoints {
        children: missing_of(|e| &e.1),
        parents: missing_of(|e| &e.0),
    }
}

/// Cold-sweep batched relationship apply. On a from-scratch reconnect sweep
/// (`rel_cursor == None`) every parent is fresh, so the edge bulk — the dominant cost
/// of a large cold pull once the node apply is batched — is applied in a couple
/// of transactions instead of one write per edge:
/// - `has_child` (with an explicit sibling `order`) → `bulk_create_has_child_edges`;
/// - `member_of` → the store's `bulk_add_to_collections`.
///
/// Returns [`ColdRelSweep`]: `Applied` when the whole set landed fast, `Deferred` when
/// present-endpoint edges landed but some `member_of` edges were buffered (the caller
/// must hold the cursor before the earliest of them), or `FellBack` when the caller must
/// run the full per-row loop.
///
/// Direction: cloud `has_child` is `in_node = parent, out_node = child` (unflipped);
/// cloud `member_of` is `in_node = collection, out_node = member`, which the local
/// store keeps as `in_node = member, out_node = collection` (matching the per-row
/// apply's mapping), so a `member_of` maps to `(member = out_node, collection =
/// in_node)`. An order-less/legacy `has_child` or any other variant (e.g. a
/// `RelDelete`, which the upsert-only from-0 sweep never produces) → per-row via
/// `apply_change`, and any deferral/failure there bails to the full per-row fallback.
///
/// Unlike the per-row member_of apply, `bulk_add_to_collections` does NOT re-validate
/// the target is a collection and emits no membership event — acceptable for a
/// from-scratch sweep (cloud data is trusted; the app renders membership on query).
///
/// Both bulks are FK-resilient rather than all-or-nothing. The cold sweep runs after the
/// node replay even when that replay halted on a row, so every node behind the halted row
/// is absent here: a `has_child` edge naming an absent node is taken out of the bulk and
/// applied per-row (which buffers it until the node lands), and the cursor is held below
/// the earliest such edge, exactly as for a deferred `member_of`. For `member_of`: Nodes and edges
/// interleave by `sync_seq` on a large cold pull, so a single edge whose member or
/// collection hasn't landed yet would FK-fail and roll back the WHOLE batch, forcing
/// slow per-row apply of every edge on the page. Instead the edges are pre-filtered:
/// those whose BOTH endpoints already exist locally are bulk-inserted (the common,
/// fast case), and the genuinely-early ones are buffered to `pending_edges` — the
/// SAME deferral `apply_change`'s edge path uses — so [`drain_pending_edges`] re-applies
/// them once their endpoints arrive. Endpoint existence is read in one batched
/// `get_nodes_by_ids` query (the same store method the batched node apply uses).
///
/// A permanent root-only membership rejection (ADR-059 §2) is NOT bypassed by the
/// pre-filter: a present-endpoint non-root member still lands in the bulk, still hits
/// the `member_of_not_root` rejection, and rolls the bulk back → the whole page falls
/// to the per-row fallback, which applies the SAME classification `apply_change` uses
/// — skipping the offending edge so the cursor advances rather than wedging, while
/// every valid edge still lands. MUST run inside the caller's `begin_batch_emit` guard
/// (the rel sweep holds one).
pub async fn apply_cold_rel_sweep_batched(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    rel_applies: &[RemoteApply],
) -> ColdRelSweep {
    // Edges with an AI chat at either end are settled without effect while chat sync
    // is off (ADR-085 §3). One batched read gives the endpoint types; an endpoint the
    // gate already knows as a chat counts too (the node replay that ran first noted
    // it). A cold sweep judges by type, not ancestry: a cold database holds no chat
    // descendants, and the per-row path (`apply_change`) walks ancestry for the rest.
    let kept: Vec<RemoteApply> = {
        let gate = order_cache.lock().await.chat_gate.clone();
        // Edges on the member's private collection stay in the cloud (see
        // `withheld_from_pull`), whatever the setting says.
        let rel_applies: Vec<RemoteApply> = rel_applies
            .iter()
            .filter(|c| !is_private_collection_change(&gate, c))
            .cloned()
            .collect();
        let rel_applies = rel_applies.as_slice();
        if gate.allows_chats() {
            rel_applies.to_vec()
        } else {
            let endpoint_ids: Vec<String> = rel_applies
                .iter()
                .filter_map(|c| match c {
                    RemoteApply::RelUpsert { rel } | RemoteApply::RelDelete { rel } => {
                        Some([rel.in_node.clone(), rel.out_node.clone()])
                    }
                    _ => None,
                })
                .flatten()
                .collect();
            let local = match ns.store().get_nodes_by_ids(&endpoint_ids).await {
                Ok(nodes) => nodes,
                // No way to tell chats from the rest: the per-row path judges each.
                Err(_) => return ColdRelSweep::FellBack,
            };
            let mut kept = Vec::with_capacity(rel_applies.len());
            for change in rel_applies {
                if let RemoteApply::RelUpsert { rel } = change {
                    if rel.relationship_type == "has_child" {
                        gate.release_child_of_clear_parent(&rel.in_node, &rel.out_node)
                            .await;
                    }
                }
                let touches_chat = match change {
                    RemoteApply::RelUpsert { rel } | RemoteApply::RelDelete { rel } => {
                        let mut touches = false;
                        let mut parent_is_chat = false;
                        for (i, end) in [&rel.in_node, &rel.out_node].into_iter().enumerate() {
                            let chat_typed = local
                                .get(end)
                                .is_some_and(|n| is_chat_family_type(&n.node_type));
                            if chat_typed || gate.knows_chat(end) {
                                gate.note_chat(end);
                                touches = true;
                                parent_is_chat |= i == 0;
                            }
                        }
                        // The child of a chat in the cloud follows it (the orphan case).
                        if parent_is_chat
                            && matches!(change, RemoteApply::RelUpsert { .. })
                            && rel.relationship_type == "has_child"
                        {
                            gate.note_cloud_child_of_chat(&rel.out_node);
                        }
                        touches
                    }
                    _ => false,
                };
                if !touches_chat {
                    kept.push(change.clone());
                }
            }
            kept
        }
    };
    let rel_applies: &[RemoteApply] = &kept;
    // (id, parent, child, order) — the id is carried alongside so a successful
    // bulk create can still record the edge-endpoints mapping;
    // `bulk_create_has_child_edges` itself only wants the trailing 3-tuple.
    let mut has_child: Vec<(String, String, String, f64)> = Vec::new();
    // (member, collection, sync_seq): the seq lets a deferred edge cap the cursor.
    let mut member_of: Vec<(String, String, Option<u64>)> = Vec::new();
    let mut rest: Vec<&RemoteApply> = Vec::new();
    // An edge on the settings node is skipped by `apply_change`; the per-row path
    // is where that rule lives.
    if rel_applies.iter().any(|c| c.touches_device_local_state())
        || rel_applies.iter().any(is_extension_local)
    {
        return ColdRelSweep::FellBack;
    }
    // The has_child edges naming a node this device does not hold (yet): applied one by
    // one after the bulk, which buffers each until its node lands.
    let mut has_child_early: Vec<&RemoteApply> = Vec::new();
    // Which has_child endpoints this device holds. A cold sweep runs after the node replay
    // even when that replay halted on a row, so the nodes behind the halted row are absent
    // here; one edge naming one of them would fail the whole bulk on the foreign key and
    // send every edge of the page down the per-row path.
    // Each node once: a parent of many children would otherwise be asked for once per link.
    let has_child_ends: Vec<String> = rel_applies
        .iter()
        .filter_map(|c| match c {
            RemoteApply::RelUpsert { rel } if rel.relationship_type == "has_child" => {
                Some([rel.in_node.as_str(), rel.out_node.as_str()])
            }
            _ => None,
        })
        .flatten()
        .collect::<HashSet<&str>>()
        .into_iter()
        .map(str::to_string)
        .collect();
    let held_ends = if has_child_ends.is_empty() {
        HashMap::new()
    } else {
        match ns.store().get_nodes_by_ids(&has_child_ends).await {
            Ok(nodes) => nodes,
            Err(e) => {
                warn!(error = %e, "cold rel sweep: has_child endpoint pre-check failed — falling back to per-row");
                return ColdRelSweep::FellBack;
            }
        }
    };
    for change in rel_applies {
        match change {
            RemoteApply::RelUpsert { rel } if rel.relationship_type == "has_child" => {
                match rel.properties.get("order").and_then(|v| v.as_f64()) {
                    Some(_)
                        if !held_ends.contains_key(&rel.in_node)
                            || !held_ends.contains_key(&rel.out_node) =>
                    {
                        has_child_early.push(change)
                    }
                    Some(o) => has_child.push((
                        rel.id.clone(),
                        rel.in_node.clone(),
                        rel.out_node.clone(),
                        o,
                    )),
                    // No explicit order → let the per-row path place it (append).
                    None => return ColdRelSweep::FellBack,
                }
            }
            RemoteApply::RelUpsert { rel } if rel.relationship_type == "member_of" => {
                let seq = (rel.sync_seq >= 0).then_some(rel.sync_seq as u64);
                member_of.push((rel.out_node.clone(), rel.in_node.clone(), seq));
            }
            _ => rest.push(change),
        }
    }
    // Batch has_child (one transaction). Every edge here names two nodes this device
    // holds; any error still rolls it back → fall back to per-row.
    let has_child_edges: Vec<(String, String, f64)> = has_child
        .iter()
        .map(|(_, parent, child, order)| (parent.clone(), child.clone(), *order))
        .collect();
    match ns.bulk_create_has_child_edges(&has_child_edges).await {
        Err(e) => {
            let missing = missing_has_child_endpoints(ns, &has_child_edges).await;
            warn!(
                error = %e,
                edges = has_child_edges.len(),
                missing_children = missing.children.0,
                missing_child_sample = ?missing.children.1,
                missing_parents = missing.parents.0,
                missing_parent_sample = ?missing.parents.1,
                "cold rel sweep: bulk has_child failed — falling back to per-row (edges whose node is missing here are buffered until it lands)"
            );
            return ColdRelSweep::FellBack;
        }
        // core skips every edge whose child already has a parent here (it never
        // re-parents) and creates only the rest. A cold sweep also runs on a database
        // with parent edges of its own: one restored from a backup, rebuilt or
        // overwritten in place, or rebound with its data, all of which reset the rel
        // cursor. A skipped edge may name a parent the note is not under here, or
        // another order: the per-row path judges each one (a newer cloud move takes
        // the note, a move made here that the cloud has not seen stays), and re-visits
        // the edges the batch created harmlessly.
        Ok(created) if created < has_child_edges.len() => {
            info!(
                edges = has_child_edges.len(),
                created,
                "cold rel sweep: some notes already have a parent here — falling back to per-row"
            );
            return ColdRelSweep::FellBack;
        }
        Ok(_) => {}
    }
    // Every edge of the batch landed — record each edge's cloud id → endpoints so a
    // later PK-only realtime DELETE resolves, even from a process that restarts
    // before ever seeing another upsert for it. This is the reconnect/cold-sweep
    // counterpart of the live per-row RelUpsert path. (Every child was parentless
    // here, so there is no move made here for these edges to be checked against; a
    // stale record of one, as a restored database keeps, is forgotten below.)
    for (id, parent, child, order) in &has_child {
        cache_edge_endpoint(order_cache, id, parent, child).await;
        // Seed the sibling order the live placement reads, as `apply_has_child` does.
        order_cache
            .lock()
            .await
            .order
            .insert((parent.clone(), child.clone()), *order);
        // The cloud's parent is the note's place now: a record of a move made here
        // (kept by a restored database) no longer describes it.
        forget_local_move(order_cache, child).await;
    }
    // The has_child edges naming a node this device does not hold go through the per-row
    // apply, which buffers each until its node lands (and places it then). Logged once
    // for the batch, naming a few of the absent nodes, since a node the cloud has and
    // this device lacks after a node replay is worth knowing about.
    let mut early_first_seq: Option<u64> = None;
    if !has_child_early.is_empty() {
        let early_edges: Vec<(String, String, f64)> = has_child_early
            .iter()
            .filter_map(|c| match c {
                RemoteApply::RelUpsert { rel } => {
                    Some((rel.in_node.clone(), rel.out_node.clone(), 0.0))
                }
                _ => None,
            })
            .collect();
        let missing = missing_has_child_endpoints(ns, &early_edges).await;
        info!(
            edges = early_edges.len(),
            missing_children = missing.children.0,
            missing_child_sample = ?missing.children.1,
            missing_parents = missing.parents.0,
            missing_parent_sample = ?missing.parents.1,
            "cold rel sweep: parent links naming a node this device does not hold yet are buffered until it lands"
        );
        let (mut buffered, mut applied) = (0usize, 0usize);
        for change in has_child_early {
            let seq = match change {
                RemoteApply::RelUpsert { rel } if rel.sync_seq >= 0 => Some(rel.sync_seq as u64),
                _ => None,
            };
            match apply_change(ns, pending_edges, order_cache, change.clone()).await {
                Ok(Applied { durable: true, .. }) => applied += 1,
                Ok(Applied { durable: false, .. }) => {
                    // A buffered edge holds the cursor below it; with no seq it cannot.
                    let Some(s) = seq else {
                        return ColdRelSweep::FellBack;
                    };
                    buffered += 1;
                    early_first_seq = Some(early_first_seq.map_or(s, |m| m.min(s)));
                }
                Err(()) => return ColdRelSweep::FellBack,
            }
        }
        debug!(
            buffered,
            applied, "cold rel sweep: parent links naming an absent node applied one by one"
        );
    }
    // Pre-filter member_of by endpoint existence so one genuinely-early edge doesn't
    // FK-roll back the whole page's membership. One batched read of every endpoint id
    // (the same store method the node batch uses); on a read error there's no way to
    // tell present from missing, so bail to per-row rather than mis-defer.
    let endpoint_ids: Vec<String> = member_of
        .iter()
        .flat_map(|(member, collection, _)| [member.clone(), collection.clone()])
        .collect();
    let present = match ns.store().get_nodes_by_ids(&endpoint_ids).await {
        Ok(nodes) => nodes,
        Err(e) => {
            warn!(error = %e, "cold rel sweep: member_of endpoint pre-check failed — falling back to per-row");
            return ColdRelSweep::FellBack;
        }
    };
    let mut member_of_ready: Vec<(String, String)> = Vec::new();
    let mut member_of_deferred: Vec<(String, String)> = Vec::new();
    // The earliest `sync_seq` deferred — the cursor floor. A deferred edge with no
    // usable seq can't cap the cursor safely, so the whole page falls to per-row
    // (which holds the cursor via its gap machinery) rather than risking a skip.
    let mut first_deferred_seq: Option<u64> = early_first_seq;
    for (member, collection, seq) in member_of {
        if member_removal_owed(order_cache, &collection, &member).await {
            continue;
        }
        if present.contains_key(&member) && present.contains_key(&collection) {
            member_of_ready.push((member, collection));
        } else {
            let Some(s) = seq else {
                warn!(member = %member, collection = %collection, "cold rel sweep: deferred member_of edge carries no sync_seq — falling back to per-row");
                return ColdRelSweep::FellBack;
            };
            first_deferred_seq = Some(first_deferred_seq.map_or(s, |m| m.min(s)));
            member_of_deferred.push((member, collection));
        }
    }
    // Bulk the edges whose endpoints are both present (existence-checked, auto-order,
    // one transaction). The store validates root-only membership up front for the
    // whole batch, so a single present-endpoint non-root member (an older client's
    // edge the store now permanently refuses, ADR-059 §2) rolls the batch back with
    // the `member_of_not_root` marker. Fall back to per-row so `apply_change`
    // classifies each edge with the SAME rule: the offending edge is skipped (cursor
    // advances, no wedge) and every valid edge still applies.
    if let Err(e) = ns.store().bulk_add_to_collections(&member_of_ready).await {
        if is_permanent_relationship_rejection(&e.to_string()) {
            if first_report_of(&format!("bulk:{e}")) {
                warn!(error = %e, "cold rel sweep: bulk member_of hit a permanent root-only rejection — falling back to per-row to skip the offending edge");
            } else {
                debug!(error = %e, "cold rel sweep: bulk member_of hit the same permanent root-only rejection again — falling back to per-row");
            }
        } else {
            warn!(error = %e, "cold rel sweep: bulk member_of failed — falling back to per-row");
        }
        return ColdRelSweep::FellBack;
    }
    // Record each landed membership as a cloud edge (see the per-row path).
    for (member, collection) in &member_of_ready {
        let id = nodespace_sync::push::postgrest::member_of_edge_id(collection, member);
        cache_edge_endpoint(order_cache, &id, collection, member).await;
    }
    // The present-endpoint edges landed. Defer the genuinely-early ones (member or
    // collection not local yet) to the pending-edge buffer, so `drain_pending_edges`
    // re-applies each when its missing node arrives — instead of forcing the whole
    // fast page down to per-row for one racing edge.
    if !member_of_deferred.is_empty() {
        let mut deferred = Vec::with_capacity(member_of_deferred.len());
        for (member, collection) in member_of_deferred {
            debug!(member = %member, collection = %collection, "cold rel sweep: member_of endpoint not landed yet — buffering edge for retry");
            deferred.push(PendingEdge::MemberOf { member, collection });
        }
        buffer_edges(&mut *pending_edges.lock().await, deferred, true);
    }
    // Apply any remainder per-row; a deferral (`Ok(false)`) or failure bails to the
    // full per-row fallback so nothing is silently dropped.
    for change in rest {
        if !matches!(
            apply_change(ns, pending_edges, order_cache, change.clone()).await,
            Ok(Applied { durable: true, .. })
        ) {
            return ColdRelSweep::FellBack;
        }
    }
    match first_deferred_seq {
        Some(first_deferred_seq) => ColdRelSweep::Deferred { first_deferred_seq },
        None => ColdRelSweep::Applied,
    }
}

/// Re-derive `src`'s outgoing mentions from its (just-applied) content: content stays
/// the authority for which mention edges exist, whatever edge set the cloud holds.
/// This mirrors the editor's local `sync_mentions`. Best-effort: `create_mention`
/// validates both endpoints exist, so a mention to a not-yet-synced target is skipped
/// and reconciled on `src`'s next content sync or when the target lands. The pull
/// applies via a sync-tagged NodeService, so the edges made here are never pushed
/// back; the author's device pushed its own.
pub(super) async fn reconcile_mentions(
    ns: &Arc<NodeService>,
    src: &str,
    content: &str,
) -> Vec<String> {
    let desired: std::collections::HashSet<String> =
        extract_mentions(content).into_iter().collect();
    let existing: std::collections::HashSet<String> = match ns.get_mentions(src).await {
        Ok(m) => m.into_iter().collect(),
        Err(_) => return Vec::new(),
    };
    if desired == existing {
        return Vec::new(); // fast path - the overwhelmingly common no-change case
    }
    let mut unresolved = Vec::new();
    for target in desired.difference(&existing) {
        if target == src {
            continue; // create_mention rejects self-references
        }
        // Err = target absent (FK) or a self/root guard - best-effort skip. An absent
        // target is reported so the link is made when it lands.
        if ns.create_mention(src, target).await.is_err()
            && matches!(ns.get_node(target).await, Ok(None))
        {
            unresolved.push(target.clone());
        }
    }
    for target in existing.difference(&desired) {
        let _ = ns.delete_mention(src, target).await;
    }
    unresolved
}

/// Apply a mention edge pulled from the cloud: `source` holds the marker for `target`.
///
/// The edge is made only when this device holds both nodes and the source's content
/// holds the marker. Otherwise it is parked with the links waiting for a target
/// ([`PendingMentions`]) and re-evaluated when either node lands: a source landing
/// re-derives its mentions from its content, a target landing makes the waiting links.
/// When the content disagrees with the edge the content wins: the edge is not made and
/// a stray local edge is dropped. The apply service is the Sync-tagged one, so the
/// edge made here is never pushed back.
async fn apply_pulled_mention(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    edge_id: &str,
    source: &str,
    target: &str,
) {
    let (src, tgt) = match (ns.get_node(source).await, ns.get_node(target).await) {
        (Ok(src), Ok(tgt)) => (src, tgt),
        // A failed read says nothing about the nodes: wait for either to land.
        _ => {
            order_cache
                .lock()
                .await
                .pending_mentions
                .add(target, source);
            return;
        }
    };
    let (Some(src), Some(_)) = (src, tgt) else {
        debug!(
            source,
            target, "apply: mention edge parked — an endpoint is not on this device"
        );
        order_cache
            .lock()
            .await
            .pending_mentions
            .add(target, source);
        return;
    };
    if !extract_mentions(&src.content).iter().any(|m| m == target) {
        debug!(
            source,
            target, "apply: mention edge not made — the source's content holds no marker for it"
        );
        reconcile_mentions(ns, source, &src.content).await;
        return;
    }
    match ns.create_mention(source, target).await {
        Ok(()) => cache_edge_endpoint(order_cache, edge_id, source, target).await,
        Err(e) => {
            debug!(source, target, error = %e, "apply: mention edge refused locally — not made")
        }
    }
}

/// The cloud no longer holds the mention `source -> target`. Content is the authority
/// for which edges exist: where the source's text still holds the marker the local edge
/// stays (the removal came from a device whose text is newer, and that text reaches this
/// device as a node change, which re-derives the edges); where it holds none, the local
/// edge is removed. An edge that is not here is a no-op.
async fn drop_pulled_mention(ns: &Arc<NodeService>, source: &str, target: &str) {
    if let Ok(Some(src)) = ns.get_node(source).await {
        if extract_mentions(&src.content).iter().any(|m| m == target) {
            debug!(
                source,
                target,
                "apply: mention edge delete ignored — the source's content still holds the marker"
            );
            return;
        }
    }
    if let Err(e) = ns.delete_mention(source, target).await {
        debug!(source, target, error = %e, "apply: mention edge delete — local edge absent, skipping");
    }
}

/// [`reconcile_mentions`] that remembers the links whose target has not landed, so
/// [`resolve_pending_mentions`] can make them when it does.
async fn reconcile_mentions_remembering(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    src: &str,
    content: &str,
) {
    let mut unresolved = reconcile_mentions(ns, src, content).await;
    let mut cache = order_cache.lock().await;
    // A target the AI-chat policy keeps out of the pull never lands: waiting for it
    // would hold the link for the life of the process.
    let gate = cache.chat_gate.clone();
    let own_private = gate.own_private_collection_id();
    unresolved.retain(|t| !gate.knows_chat(t) && own_private.as_deref() != Some(t.as_str()));
    cache.pending_mentions.set_for_source(src, &unresolved);
}

/// Make the links that were waiting for these notes now that they have landed.
///
/// Each waiting source is re-derived from its ACTUAL LOCAL content (as
/// [`reconcile_mentions_sweep`] does), so a source that changed or went away since is
/// handled by what it holds now, not by what it held when the link was remembered.
async fn resolve_pending_mentions(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    landed: impl IntoIterator<Item = impl AsRef<str>>,
) {
    let landed: Vec<_> = landed.into_iter().collect();
    let sources = order_cache
        .lock()
        .await
        .pending_mentions
        .take_all(landed.iter().map(|t| t.as_ref()));
    for src in sources {
        match ns.get_node(&src).await {
            Ok(Some(local)) => {
                reconcile_mentions_remembering(ns, order_cache, &src, &local.content).await;
            }
            // Gone from this device: nothing is left to link.
            Ok(None) => order_cache
                .lock()
                .await
                .pending_mentions
                .forget_source(&src),
            Err(_) => {}
        }
    }
}

/// Re-derive content mentions for a just-replayed batch of nodes, now that every
/// endpoint in the batch has landed locally.
///
/// A node's mentions are derived from its content (`nodespace://<id>` markers), and
/// content stays the authority for which edges exist even though the `mentions` edge
/// replicates too: a pulled edge applies only where the content holds its marker.
/// `apply_node_upsert`
/// already reconciles each node's mentions as it lands, but a mention whose TARGET
/// carries a higher `sync_seq` than its source is applied on a later page: at
/// source-apply time the target is not yet in the local DB, `create_mention` fails
/// its endpoint-exists check, and the mention (and the target's backlink) is
/// silently dropped until the source is edited again. That is why a device that
/// cold-pulls a graph shows documents with empty cross-references / backlinks.
///
/// Running here — after the whole node replay has landed every endpoint — creates
/// each previously-skipped mention, so cross-references appear on a catching-up
/// device. It is the content-derived analogue of the has_child / member_of
/// relationship reconciliation sweep, and idempotent: an already-complete mention
/// set hits `reconcile_mentions`' no-change fast path. The apply NodeService is
/// `sync-service`-tagged, so the mention edges created here emit L1-dropped events
/// and are never pushed back to the cloud.
///
/// Reconciliation derives from the node's ACTUAL LOCAL content, re-fetched here —
/// NOT the batch/cloud content carried on the `RemoteApply`. This matters because
/// `reconcile_mentions` DELETES any local mention absent from the content it is
/// handed: under LWW a newer local edit may have WON the apply (the batched apply
/// skips the write and keeps the local row), and its mentions must derive from
/// what actually landed. Deriving from the older cloud content would delete a
/// mention the winning local content still references — re-emptying a backlink in
/// exactly the conflict case LWW protects. A node that never landed (e.g. a halted
/// replay) is simply skipped.
pub async fn reconcile_mentions_sweep(ns: &Arc<NodeService>, applies: &[RemoteApply]) {
    for change in applies {
        if let RemoteApply::NodeUpsert { node } = change {
            if node.is_deleted {
                continue;
            }
            if let Some(local) = ns.get_node(&node.id).await.ok().flatten() {
                if local.content.contains("nodespace://") {
                    reconcile_mentions(ns, &node.id, &local.content).await;
                }
            }
        }
    }
}

/// What an incoming cloud parent edge means for a note this device may have moved.
enum IncomingParentEdge {
    /// Nothing of this device's own to protect: the cloud's edge applies.
    Apply,
    /// The local parent is a move made here that the cloud has not seen, and it is newer
    /// than the cloud's edge (the cloud is behind): the edge is left alone.
    KeepLocalMove,
    /// The local parent is a move made here that the cloud has not seen, but the cloud's
    /// edge is the newer one: the edge applies and the move that lost is recorded.
    CloudMoveWins {
        local_parent: String,
        local_edge_at: DateTime<Utc>,
    },
}

/// Classify `rel`, a cloud parent edge arriving for its child, against a move made on
/// this device that the cloud has not seen yet.
///
/// "Not seen" is read from the edge cache: every cloud parent edge applied here (and
/// every one of ours that came back from the cloud) is recorded there under its
/// deterministic id, so a local parent edge missing from it exists on this device only.
/// That is what separates a move from a parent edge that was merely applied from the
/// cloud a moment ago (whose local time is also later than an older cloud edge's).
/// No evidence (no time on the cloud edge, an unreadable local edge) is [`Apply`]: the
/// cloud's edge applies, as it did before.
///
/// [`Apply`]: IncomingParentEdge::Apply
async fn classify_incoming_parent_edge(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    parent: &str,
    child: &str,
    cloud_edge_at: Option<DateTime<Utc>>,
) -> IncomingParentEdge {
    let local_parent = match ns.get_parent(child).await {
        Ok(Some(local_parent)) => local_parent,
        // No parent here. If this edge is one this device already holds from the cloud,
        // it has since taken the note out from under it (a move to the root not yet
        // pushed) and the replayed edge is the cloud being behind; an edge never held
        // before is another device's newer move and applies. An edge is recorded as held
        // only once it APPLIED, so one that waited for its node (a node that has only
        // just landed is a root) is not mistaken for it.
        Ok(None) => {
            let edge = nodespace_sync::push::supabase::edge_id(parent, child, "has_child");
            return if resolve_edge_endpoint(order_cache, &edge).await.is_some() {
                IncomingParentEdge::KeepLocalMove
            } else {
                IncomingParentEdge::Apply
            };
        }
        Err(_) => return IncomingParentEdge::Apply,
    };
    let Some(cloud_edge_at) = cloud_edge_at else {
        return IncomingParentEdge::Apply;
    };
    if local_parent.id == parent {
        return IncomingParentEdge::Apply;
    }
    let local_edge_id =
        nodespace_sync::push::supabase::edge_id(&local_parent.id, child, "has_child");
    if resolve_edge_endpoint(order_cache, &local_edge_id)
        .await
        .is_some()
    {
        return IncomingParentEdge::Apply;
    }
    // When this device moved the note under its local parent: a reorder among its new
    // siblings stamps the same edge but is no move.
    let durable = order_cache.lock().await.durable_handle();
    let Ok(Some(local_edge_at)) =
        nodespace_sync::push::supabase::local_parent_edge_time(ns, durable.as_deref(), child).await
    else {
        return IncomingParentEdge::Apply;
    };
    if local_edge_at > cloud_edge_at {
        IncomingParentEdge::KeepLocalMove
    } else {
        IncomingParentEdge::CloudMoveWins {
            local_parent: local_parent.id,
            local_edge_at,
        }
    }
}

/// The cloud gave `child` a new parent: the edge it had from its previous parent is gone
/// from the cloud, so this device stops treating it as the cloud's. Otherwise a note moved
/// back to that parent here would read as the cloud's own edge and the move be dropped.
async fn forget_replaced_parent_edge(
    order_cache: &OrderCache,
    previous_parent: Option<&str>,
    parent: &str,
    child: &str,
) {
    if let Some(previous) = previous_parent.filter(|previous| *previous != parent) {
        let edge = nodespace_sync::push::supabase::edge_id(previous, child, "has_child");
        forget_edge_endpoint(order_cache, &edge).await;
    }
    if previous_parent != Some(parent) {
        forget_local_move(order_cache, child).await;
    }
}

/// The cloud changed the parent of `child` on this device: the time of a move made here,
/// recorded by the live push, no longer says where the note is.
async fn forget_local_move(order_cache: &OrderCache, child: &str) {
    let durable = order_cache.lock().await.durable_handle();
    if let Some(sync_state) = durable {
        sync_state.lock().await.forget_local_parent(child);
    }
}

/// Record a move made here that lost to a newer cloud move, so the person can see why
/// the note is not where they put it (the same record the push sweep writes).
async fn journal_lost_local_move(
    ns: &Arc<NodeService>,
    parent: &str,
    child: &str,
    cloud_edge_at: Option<DateTime<Utc>>,
    local_parent: &str,
    local_edge_at: DateTime<Utc>,
) {
    let content = ns.get_node(child).await.ok().flatten().map(|n| n.content);
    record_superseded_edit(
        SupersededEdit::new(child, ConflictCause::Occ)
            .losing(content, None, Some(local_edge_at))
            .winning(None, cloud_edge_at)
            .moved(Some(local_parent.to_string()), Some(parent.to_string())),
    );
}

/// Remove the local has_child edge `parent → child` (a remote unparent / move-to-
/// root). Best-effort: an absent local edge (already gone, or never landed) is a
/// no-op. Endpoints are raw TEXT ids, matching the local ids.
async fn detach_has_child(ns: &Arc<NodeService>, parent: &str, child: &str) {
    if let Err(e) = ns.delete_relationship(parent, "has_child", child).await {
        debug!(parent = %parent, child = %child, error = %e, "apply: has_child edge delete — local edge absent, skipping");
    }
}

/// Where the sender's cloud `order` says `child` belongs among `parent`'s children.
enum Placement {
    /// Directly after this local sibling (its cloud order is the greatest below).
    After(String),
    /// At the front — used ONLY when every sibling's order is known and all exceed
    /// `child`'s, i.e. we are confident it is genuinely first.
    Beginning,
    /// Position can't be determined confidently (no order, or some siblings have an
    /// unknown cloud order). For a NEW edge → append at the end (the safe
    /// fallback — never guess Beginning); for an EXISTING edge → leave it put.
    Uncertain,
}

/// Attach `child` under `parent` via a has_child edge, positioned by the sender's
/// authoritative cloud `order` so the receiver reproduces the sibling order (S2)
/// — create, insert-in-middle, and reorder all arrive as a has_child
/// upsert carrying the new order.
///
/// Crucially this only **repositions an existing edge when it is actually out of
/// place**. The realtime stream echoes a device's OWN edge back to it, and the
/// originator's order cache doesn't hold the orders of its locally-created
/// siblings — so blindly re-placing on every upsert would yank a just-typed line
/// to the top on the device that created it (the Enter-jumps-to-top regression).
async fn apply_has_child(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    parent: &str,
    child: &str,
    order: Option<f64>,
    exact: bool,
) -> Result<(), NodeServiceError> {
    // A reply is created only under its comment: one held for this link lands now.
    land_held_reply(ns, order_cache, parent, child).await?;
    let key = (parent.to_string(), child.to_string());
    // Effective order = the incoming one (remembered for later reorders / buffered
    // retries) or a previously-remembered one (a buffered edge re-applied by
    // drain_pending_edges passes order=None but its order is already cached).
    let effective_order = {
        let mut cache = order_cache.lock().await;
        if let Some(o) = order {
            cache.order.insert(key.clone(), o);
        }
        cache.order.get(&key)
    };

    let children = ns.get_children(parent).await.unwrap_or_default();
    let already_child = children.iter().any(|c| c.id == child);

    // A link that names its writer carries the order stored there: it is stored here as
    // it is, so the sibling order is the writer's, not a placement worked out from it.
    if let (true, Some(order)) = (exact, effective_order) {
        return apply_has_child_exact(ns, parent, child, order, already_child).await;
    }

    // Decide the target placement from the cloud order + the cloud orders we know
    // for the *other* local children.
    let placement = match effective_order {
        Some(o) => {
            let mut cache = order_cache.lock().await;
            let siblings: Vec<_> = children.iter().filter(|c| c.id != child).collect();
            let cached: Vec<(String, f64)> = siblings
                .iter()
                .filter_map(|c| {
                    cache
                        .order
                        .get(&(parent.to_string(), c.id.clone()))
                        .map(|co| (c.id.clone(), co))
                })
                .collect();
            match cached
                .iter()
                .filter(|(_, co)| *co < o)
                .max_by(|a, b| a.1.total_cmp(&b.1))
            {
                Some((sib, _)) => Placement::After(sib.clone()),
                // No known sibling sits below it: only call it "first" when EVERY
                // sibling's order is known (else an uncached sibling could really
                // precede it — the source of the jump-to-top bug).
                None if !cached.is_empty() && cached.len() == siblings.len() => {
                    Placement::Beginning
                }
                None => Placement::Uncertain,
            }
        }
        None => Placement::Uncertain,
    };

    if already_child {
        // Reposition only if the edge is genuinely mis-placed — otherwise no-op, so
        // a device's own echoed edge (and any already-correct edge) is left alone.
        let idx = children.iter().position(|c| c.id == child);
        let current_pred = idx
            .filter(|&i| i > 0)
            .and_then(|i| children.get(i - 1))
            .map(|c| c.id.clone());
        let needs_move = match &placement {
            Placement::After(sib) => current_pred.as_deref() != Some(sib.as_str()),
            Placement::Beginning => current_pred.is_some(),
            Placement::Uncertain => false,
        };
        if !needs_move {
            return Ok(());
        }
        info!(parent = %parent, child = %child, "apply: a change from the cloud reordered a note under its parent here");
    } else {
        log_cloud_reparent(ns, parent, child).await;
    }

    // Resolve to an InsertPosition. Uncertain → append after the last sibling (the
    // safe "never Beginning with no hint" fallback) for a new edge; an existing
    // edge already returned above.
    let last_sibling = children
        .iter()
        .rfind(|c| c.id != child)
        .map(|c| c.id.clone());
    let position = match &placement {
        Placement::After(sib) => InsertPosition::After(sib),
        Placement::Beginning => InsertPosition::Beginning,
        Placement::Uncertain => match &last_sibling {
            Some(sib) => InsertPosition::After(sib),
            None => InsertPosition::End,
        },
    };
    ns.create_parent_edge(child, parent, position).await
}

/// Apply a link that names its writer, storing the order it carries as it is. The note is
/// put under `parent` (at the end, then given the order) when it is not there, and the
/// order is written only when it differs from the stored one.
async fn apply_has_child_exact(
    ns: &Arc<NodeService>,
    parent: &str,
    child: &str,
    order: f64,
    already_child: bool,
) -> Result<(), NodeServiceError> {
    if !already_child {
        log_cloud_reparent(ns, parent, child).await;
        ns.create_parent_edge(child, parent, InsertPosition::End)
            .await?;
    }
    let held = ns
        .store()
        .get_relationship_record(parent, child, "has_child")
        .await
        .ok()
        .flatten()
        .map(|r| r.order());
    if held.is_some_and(|h| (h - order).abs() < 1e-9) {
        return Ok(());
    }
    if already_child {
        info!(parent = %parent, child = %child, from = ?held, to = order, "apply: a change from the cloud reordered a note under its parent here");
    }
    ns.update_relationship_properties(
        parent,
        "has_child",
        child,
        serde_json::json!({ "order": order }),
    )
    .await
}

/// Say when a change from the cloud takes a note from the parent it has here to another
/// one (a note that has no parent yet is only attached).
async fn log_cloud_reparent(ns: &Arc<NodeService>, parent: &str, child: &str) {
    if let Ok(Some(previous)) = ns.get_parent(child).await {
        if previous.id != parent {
            info!(child = %child, from = %previous.id, to = %parent, "apply: a change from the cloud moved a note to another parent here");
        }
    }
}

/// This device's name on the links it writes (see `SyncStateData::device_id`), `None`
/// for a cache with no durable state (tests).
async fn own_device_id(order_cache: &OrderCache) -> Option<String> {
    let durable = order_cache.lock().await.durable_handle();
    nodespace_sync::push::postgrest::own_edge_origin(durable.as_ref()).await
}

// ---------------------------------------------------------------------------
// Comments and replies.
//
// Core creates a comment only together with its `comment_on` link, and a reply only under
// its comment, while the workspace sends a node row and its links in separate pulls, in
// either order. Whichever half arrives first waits for the other: a comment or reply row is
// set aside, held silently (see `HELD_FOR_LINK_PREFIX`), and a link waits in the pending-edge
// buffer like any edge whose node has not landed. When the second half arrives, the comment is
// created with its link through core's `create_replicated_comment`, and a reply is created
// under its comment. A comment on a node this device cannot read never gets its link (the
// workspace sends an edge only when both ends are readable), so it stays held, unshown.
// ---------------------------------------------------------------------------

/// A row of the comment family: a comment (a root on a node through `comment_on`) or a reply
/// (a child of a comment).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ThreadKind {
    Comment,
    Reply,
}

/// Which of the comment family `node_type` is, if any (a subtype counts as its base).
async fn thread_kind(ns: &Arc<NodeService>, node_type: &str) -> Option<ThreadKind> {
    use nodespace_core::models::CoreNodeType;
    if ns
        .type_is_a(node_type, CoreNodeType::Comment)
        .await
        .unwrap_or(false)
    {
        Some(ThreadKind::Comment)
    } else if ns
        .type_is_a(node_type, CoreNodeType::CommentReply)
        .await
        .unwrap_or(false)
    {
        Some(ThreadKind::Reply)
    } else {
        None
    }
}

/// The reason a comment or reply row is held with while its link has not arrived.
fn held_for_link_reason(kind: ThreadKind) -> String {
    let link = match kind {
        ThreadKind::Comment => "the node it is on",
        ThreadKind::Reply => "the comment it replies to",
    };
    format!("{}{link}", nodespace_sync::state::HELD_FOR_LINK_PREFIX)
}

/// The `comment_on` link of `comment_id` waiting in the buffer: `(target, properties)`. A link
/// recorded as not applied (refused before this build could apply a comment) is applied by
/// `retry_refused_typed_edges`, which finds the comment held.
async fn received_comment_link(
    pending_edges: &Arc<Mutex<PendingEdges>>,
    comment_id: &str,
) -> Option<(String, serde_json::Value)> {
    pending_edges.lock().await.iter().find_map(|e| match e {
        PendingEdge::Typed {
            in_node,
            out_node,
            kind,
            properties,
            ..
        } if in_node == comment_id && kind == nodespace_core::models::COMMENT_ON => {
            Some((out_node.clone(), properties.clone()))
        }
        _ => None,
    })
}

/// The parent link of `reply_id` waiting in the buffer: the comment it replies to.
async fn received_reply_parent(
    pending_edges: &Arc<Mutex<PendingEdges>>,
    reply_id: &str,
) -> Option<String> {
    pending_edges.lock().await.iter().find_map(|e| match e {
        PendingEdge::HasChild { child, parent, .. } if child == reply_id => Some(parent.clone()),
        _ => None,
    })
}

/// The row of `id` set aside on this device when it is a `kind` row: a comment or reply held
/// for its link, or one refused before this build could apply it.
async fn set_aside_thread_row(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    id: &str,
    kind: ThreadKind,
) -> Option<nodespace_sync::pull::supabase::SupabaseNode> {
    let state = order_cache.lock().await.durable_handle()?;
    let entry = state.lock().await.parked_row(id)?;
    let node: nodespace_sync::pull::supabase::SupabaseNode =
        serde_json::from_value(entry.row).ok()?;
    (!node.is_deleted && thread_kind(ns, &node.node_type).await == Some(kind)).then_some(node)
}

/// Create the reply `node` under the comment `parent`, as it came from the workspace. The
/// sibling order its parent link carries is applied by the caller (`apply_has_child`).
async fn create_reply_under(
    ns: &Arc<NodeService>,
    node: &nodespace_core::Node,
    parent: &str,
) -> Result<i64, NodeServiceError> {
    let id = ns
        .create_node_with_parent(nodespace_core::services::CreateNodeParams {
            id: Some(node.id.clone()),
            node_type: node.node_type.clone(),
            content: node.content.clone(),
            parent_id: Some(parent.to_string()),
            position: nodespace_core::services::InsertPositionOwned::End,
            properties: node.properties.clone(),
            lifecycle_status: Some(node.lifecycle_status.clone()),
        })
        .await?;
    Ok(ns
        .get_node(&id)
        .await?
        .map(|n| n.version)
        .unwrap_or(node.version))
}

/// Record that the comment's link `comment_id -> target` is held here as the workspace holds
/// it.
async fn settle_comment_link(order_cache: &OrderCache, comment_id: &str, target: &str, seq: i64) {
    record_typed_edge(
        order_cache,
        TypedEdge::new(
            comment_id,
            target,
            nodespace_core::models::COMMENT_ON,
            TypedEdgeState::Synced,
        )
        .with_seq(seq),
    )
    .await;
}

/// What landing a new comment or reply row did (see [`land_new_thread_row`]).
enum ThreadLanding {
    /// Created here, at this local version.
    Landed(i64),
    /// Its link has not arrived (or names a node not here): hold the row.
    Hold,
    /// The store answered with this error.
    Failed(NodeServiceError),
}

/// Land a comment or reply row whose node is not on this device yet, with the link that
/// places it if that has arrived. A comment whose link names a node not here is held, as one
/// with no link is: the link waits for its node, and the comment with it.
async fn land_new_thread_row(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    node: &nodespace_core::Node,
    kind: ThreadKind,
) -> ThreadLanding {
    match kind {
        ThreadKind::Comment => {
            let Some((target, properties)) = received_comment_link(pending_edges, &node.id).await
            else {
                return ThreadLanding::Hold;
            };
            let link = nodespace_sync::typed_edges::wire_properties(&properties);
            match ns
                .create_replicated_comment(node.clone(), &target, link)
                .await
            {
                // The link, still in the buffer, is recorded as held when the landing drains
                // it (`apply_comment_link` finds the comment on its node).
                Ok(_) => ThreadLanding::Landed(node.version),
                Err(e) if is_node_not_found_error(&e) => ThreadLanding::Hold,
                Err(e) => ThreadLanding::Failed(e),
            }
        }
        ThreadKind::Reply => {
            let Some(parent) = received_reply_parent(pending_edges, &node.id).await else {
                return ThreadLanding::Hold;
            };
            match create_reply_under(ns, node, &parent).await {
                Ok(landed) => ThreadLanding::Landed(landed),
                Err(e) if is_node_not_found_error(&e) => ThreadLanding::Hold,
                Err(e) => ThreadLanding::Failed(e),
            }
        }
    }
}

/// A held comment or reply row has just been created here from the link that arrived after
/// it: release its parked entry and give it the sync marks a pulled row gets, so the push
/// sweep does not read it as made here, and derive its links as a landed row's are.
async fn settle_landed_held_row(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    node: &nodespace_sync::pull::supabase::SupabaseNode,
    landed: i64,
) {
    if let Some(state) = order_cache.lock().await.durable_handle() {
        let change = RemoteApply::NodeUpsert {
            node: Box::new(node.clone()),
        };
        let content = change.synced_content();
        let applied = Applied {
            local_version: Some(landed),
            converged: true,
            ..Applied::no_node(true)
        };
        let mut st = state.lock().await;
        st.unpark_row_up_to(&node.id, node.version);
        if let Some((id, cloud_v)) = change.synced_node() {
            mark_pulled_row(&mut st, &id, cloud_v, content, &applied);
        }
    }
    reconcile_mentions_remembering(ns, order_cache, &node.id, &node.content).await;
    resolve_pending_mentions(ns, order_cache, [&node.id]).await;
}

/// Apply the `comment_on` link `comment_id -> target`. A comment already here keeps the link
/// it was made with: the same link is recorded as held, another one is refused (a comment
/// moves to another node only by a merge, which is not replayed here). A comment not here is
/// created with the link when its row is held; otherwise the link waits for it.
async fn apply_comment_link(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    comment_id: &str,
    target: &str,
    properties: &serde_json::Value,
    seq: i64,
) -> TypedApply {
    let refused = |why: String| {
        TypedApply::Refused(format!(
            "{}: {why}",
            nodespace_sync::state::APPLY_REFUSAL_PREFIX
        ))
    };
    match read_local(ns, comment_id).await {
        Err(_) => TypedApply::Transient,
        Ok(Some(_)) => match ns.get_comment_target(comment_id).await {
            Ok(on) if on.target_id == target => {
                settle_comment_link(order_cache, comment_id, target, seq).await;
                TypedApply::Applied
            }
            Ok(on) => refused(format!(
                "the comment is on node '{}' on this device",
                on.target_id
            )),
            Err(e) => match classify_typed_error(&e) {
                TypedError::Transient => TypedApply::Transient,
                _ => refused(e.to_string()),
            },
        },
        Ok(None) => {
            let Some(row) =
                set_aside_thread_row(ns, order_cache, comment_id, ThreadKind::Comment).await
            else {
                return TypedApply::Waiting;
            };
            match ns
                .create_replicated_comment(row.to_core_node(), target, properties.clone())
                .await
            {
                Ok(_) => {
                    settle_comment_link(order_cache, comment_id, target, seq).await;
                    settle_landed_held_row(ns, order_cache, &row, row.version).await;
                    info!(comment = %comment_id, "apply: a comment held for its link applied with it");
                    TypedApply::Applied
                }
                Err(e) => match classify_typed_error(&e) {
                    TypedError::MissingEnd => TypedApply::Waiting,
                    TypedError::Transient => TypedApply::Transient,
                    TypedError::Declined => refused(e.to_string()),
                },
            }
        }
    }
}

/// Before a parent link to `child` is applied: when `child` is a reply held for this link,
/// create it under `parent` first. Errors are the create's (a missing parent waits).
async fn land_held_reply(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    parent: &str,
    child: &str,
) -> Result<(), NodeServiceError> {
    if ns.get_node(child).await?.is_some() {
        return Ok(());
    }
    let Some(row) = set_aside_thread_row(ns, order_cache, child, ThreadKind::Reply).await else {
        return Ok(());
    };
    let landed = create_reply_under(ns, &row.to_core_node(), parent).await?;
    settle_landed_held_row(ns, order_cache, &row, landed).await;
    info!(reply = %child, "apply: a reply held for its comment applied under it");
    Ok(())
}

/// What applying one typed edge from the workspace did.
enum TypedApply {
    /// The edge is on this device with the workspace's properties.
    Applied,
    /// An endpoint is not on this device yet.
    Waiting,
    /// A one-valued relationship already holds a newer value here (or one made here and not
    /// delivered yet, which will be newer): the edge is not applied.
    Superseded {
        /// The newer value is not delivered yet, so the row may still have to be applied (see
        /// `retry_refused_typed_edges`); false when the newer value is the workspace's too.
        keep: bool,
    },
    /// The local store refuses the edge as it stands, with the reason to show.
    Refused(String),
    /// The local store could not answer (busy, a failed transaction): try again.
    Transient,
}

/// What a local store error on creating a typed edge says about the edge.
#[derive(Debug, PartialEq, Eq)]
enum TypedError {
    /// An end is not on this device yet.
    MissingEnd,
    /// The store refuses the edge as it stands (a rule, a missing declaration): the answer
    /// may change when a schema does.
    Declined,
    /// The store could not answer: says nothing about the edge.
    Transient,
}

fn classify_typed_error(e: &NodeServiceError) -> TypedError {
    if is_node_not_found_error(e) {
        TypedError::MissingEnd
    } else if matches!(
        e,
        NodeServiceError::InvalidUpdate(_) | NodeServiceError::ValidationFailed(_)
    ) {
        TypedError::Declined
    } else {
        TypedError::Transient
    }
}

/// How many times in a row one typed edge may fail with a store error that says nothing about
/// it (and so holds the pull and is tried again) before it is recorded as not applied.
const MAX_TRANSIENT_ATTEMPTS: u32 = 5;

/// How many edges' failure counts are kept at once (see [`MAX_TRANSIENT_ATTEMPTS`]).
const MAX_TRACKED_TRANSIENT_EDGES: usize = 1000;

#[cfg(test)]
thread_local! {
    /// Per test thread: make the next typed-edge writes fail as if the store failed.
    static INJECT_TYPED_STORE_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The longest reason kept for a refused edge (it is shown in the status text).
const MAX_REFUSAL_REASON: usize = 120;

/// Make the typed edge `in_node -[kind]-> out_node` here, carrying `properties`. An edge
/// already held with other properties has them replaced (the workspace's row is the one
/// being applied); one held with the same properties is left alone. Written through the
/// apply service, which is Sync-tagged, so nothing is pushed back. A cardinality-one
/// relationship evicts the edge it replaces locally, as core does for any write.
async fn apply_typed_edge(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    in_node: &str,
    out_node: &str,
    kind: &str,
    properties: &serde_json::Value,
    seq: i64,
) -> TypedApply {
    let properties = nodespace_sync::typed_edges::wire_properties(properties);
    // A comment's link is written only with its comment (see `apply_comment_link`).
    if kind == nodespace_core::models::COMMENT_ON {
        return apply_comment_link(ns, order_cache, in_node, out_node, &properties, seq).await;
    }
    // A one-valued relationship (a task's assignee or project) holds one value. Two devices
    // may have set different ones, and the workspace then holds both rows: every device keeps
    // the row with the highest `sync_seq`, so they converge. A value made here and not
    // delivered yet will be sent after this row and so will be newer.
    let competitors = one_valued_competitors(ns, in_node, out_node, kind).await;
    for (other_in, other_out) in &competitors {
        let id = nodespace_sync::push::supabase::edge_id(other_in, other_out, kind);
        // (the order of the value held here, whether it is made here and not delivered yet)
        let (held_seq, undelivered) = match recorded_typed_edge_any(order_cache, &id).await {
            Some(e) if e.state == TypedEdgeState::Synced && e.seq > 0 => (Some(e.seq), false),
            // Only a value this device made and has not delivered yet is certain to be newer than
            // the workspace's row (it is sent after it). A value with no record (made before Sync,
            // or of a kind nothing has pushed) or one the workspace refused or never ordered is
            // not: the workspace's row is the authority and replaces it.
            Some(e) if matches!(e.state, TypedEdgeState::Owed | TypedEdgeState::RemovalOwed) => {
                (Some(i64::MAX), true)
            }
            _ => (None, false),
        };
        if held_seq.is_some_and(|held| held > seq) {
            debug!(kind, in_node, out_node, "apply: a newer value of a one-valued relationship is held here — the older edge is not applied");
            // Kept only while the newer value is not delivered: if the workspace refuses it (or
            // it is removed), this row is the value the workspace holds and is applied then.
            return TypedApply::Superseded { keep: undelivered };
        }
    }
    let held = ns
        .store()
        .get_relationship_record(in_node, out_node, kind)
        .await
        .ok()
        .flatten();
    let result = match held {
        Some(record) if record.properties == properties => Ok(()),
        Some(_) => {
            ns.update_relationship_properties(in_node, kind, out_node, properties.clone())
                .await
        }
        None => ns
            .create_relationship(in_node, kind, out_node, properties.clone())
            .await
            .map(|_| ()),
    };
    // A test can make the local store fail with an error that says nothing about the edge.
    #[cfg(test)]
    let result = if INJECT_TYPED_STORE_ERROR.with(|c| c.get()) {
        Err(NodeServiceError::QueryFailed(format!(
            "injected store failure {}",
            "x".repeat(MAX_REFUSAL_REASON * 3)
        )))
    } else {
        result
    };
    let edge_id = nodespace_sync::push::supabase::edge_id(in_node, out_node, kind);
    if !matches!(&result, Err(e) if classify_typed_error(e) == TypedError::Transient) {
        order_cache.lock().await.typed_failures.remove(&edge_id);
    }
    match result {
        Ok(()) => {
            record_typed_edge(
                order_cache,
                TypedEdge::new(in_node, out_node, kind, TypedEdgeState::Synced).with_seq(seq),
            )
            .await;
            // Core evicted the values this one replaced (written through the Sync-tagged
            // service, so nothing is pushed back): their records go with them, or the
            // removal reconcile would read them as removed here and delete them in the cloud.
            for (other_in, other_out) in &competitors {
                let gone = ns
                    .store()
                    .get_relationship_record(other_in, other_out, kind)
                    .await
                    .map(|r| r.is_none())
                    .unwrap_or(false);
                if gone {
                    forget_typed_edge_record(
                        order_cache,
                        &nodespace_sync::push::supabase::edge_id(other_in, other_out, kind),
                    )
                    .await;
                }
            }
            TypedApply::Applied
        }
        Err(e) => match classify_typed_error(&e) {
            TypedError::MissingEnd => TypedApply::Waiting,
            TypedError::Transient => {
                // Core reports every store failure the same way, so a permanent one (a trigger,
                // a CHECK on the edge) looks like a busy store. Counted per edge: after
                // `MAX_TRANSIENT_ATTEMPTS` in a row the edge is recorded as not applied (shown,
                // retried by the tick) so the cursor moves on instead of stalling for ever.
                let failures = {
                    let mut cache = order_cache.lock().await;
                    // Bounded: an edge that is never seen again leaves its count behind, so a
                    // table this large is thrown away (the counts only restart).
                    if cache.typed_failures.len() >= MAX_TRACKED_TRANSIENT_EDGES {
                        cache.typed_failures.clear();
                    }
                    let n = cache.typed_failures.entry(edge_id).or_insert(0);
                    *n += 1;
                    *n
                };
                if failures >= MAX_TRANSIENT_ATTEMPTS {
                    warn!(in_node, out_node, kind, error = %e, failures, "apply: the local store keeps failing on a typed edge — not applied for now");
                    let mut reason = e.to_string();
                    if reason.len() > MAX_REFUSAL_REASON {
                        reason =
                            reason.chars().take(MAX_REFUSAL_REASON).collect::<String>() + "...";
                    }
                    TypedApply::Refused(format!(
                        "{}: the local store kept failing ({reason})",
                        nodespace_sync::state::APPLY_REFUSAL_PREFIX
                    ))
                } else {
                    debug!(in_node, out_node, kind, error = %e, "apply: typed edge could not be written now — will be tried again");
                    TypedApply::Transient
                }
            }
            TypedError::Declined => {
                let mut reason = e.to_string();
                if reason.len() > MAX_REFUSAL_REASON {
                    reason = reason.chars().take(MAX_REFUSAL_REASON).collect::<String>() + "...";
                }
                debug!(in_node, out_node, kind, reason = %reason, "apply: typed edge refused here — not applied until a schema changes");
                TypedApply::Refused(format!(
                    "{}: {reason}",
                    nodespace_sync::state::APPLY_REFUSAL_PREFIX
                ))
            }
        },
    }
}

/// The most typed edges that wait for an end that has not arrived. Past it the oldest give
/// up (recorded as not applied, shown in the status text): an end that never arrives (a node
/// this device is not given) must not hold the pull for ever.
const MAX_PENDING_TYPED_EDGES: usize = 500;

/// Buffer a typed edge for the landing of an end, within [`MAX_PENDING_TYPED_EDGES`].
async fn buffer_typed_edge(
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    edge: PendingEdge,
) {
    let mut given_up: Vec<PendingEdge> = Vec::new();
    {
        let mut buf = pending_edges.lock().await;
        buffer_edge(&mut buf, edge);
        let typed = buf
            .iter()
            .filter(|e| matches!(e, PendingEdge::Typed { .. }))
            .count();
        let mut excess = typed.saturating_sub(MAX_PENDING_TYPED_EDGES);
        if excess > 0 {
            buf.retain(|e| {
                if excess > 0 && matches!(e, PendingEdge::Typed { .. }) {
                    excess -= 1;
                    given_up.push(e.clone());
                    false
                } else {
                    true
                }
            });
        }
    }
    for e in given_up {
        if let PendingEdge::Typed {
            in_node,
            out_node,
            kind,
            properties,
            ..
        } = e
        {
            warn!(kind = %kind, "apply: too many relationships wait for an item that has not arrived — the oldest gives up");
            record_typed_edge(
                order_cache,
                TypedEdge::not_applied(
                    &in_node,
                    &out_node,
                    &kind,
                    &format!(
                        "{}: an item it names has not arrived on this device",
                        nodespace_sync::state::APPLY_REFUSAL_PREFIX
                    ),
                    &properties,
                ),
            )
            .await;
        }
    }
}

/// A workspace row was not applied because a newer value is held here. With `keep` the newer value
/// is not delivered yet, so the row is recorded (properties and `seq` with it) to be applied if
/// that value is refused or removed; without it any record of the row is dropped as stale. A row
/// that already has a record of another kind (it is held, or refused here) is left as it is.
async fn note_superseded(
    order_cache: &OrderCache,
    (in_node, out_node, kind): (&str, &str, &str),
    properties: &serde_json::Value,
    seq: i64,
    keep: bool,
) {
    let id = nodespace_sync::push::supabase::edge_id(in_node, out_node, kind);
    let existing = recorded_typed_edge_any(order_cache, &id).await;
    match (keep, existing.map(|e| e.state)) {
        (true, None | Some(TypedEdgeState::Superseded)) => {
            record_typed_edge(
                order_cache,
                TypedEdge::superseded(in_node, out_node, kind, properties, seq),
            )
            .await
        }
        (false, Some(TypedEdgeState::Superseded)) => {
            forget_typed_edge_record(order_cache, &id).await
        }
        _ => {}
    }
}

/// The most refused typed edges applied again in one pass.
const MAX_REFUSED_TYPED_RETRIES: usize = 500;

/// Apply again the typed edges this device refused at apply (see
/// [`TypedEdge::is_apply_refusal`]): a schema node arrived (a declaration), an end arrived,
/// or the session started. An edge that applies is recorded as held and stops being shown;
/// one refused again keeps its record. Returns how many applied.
pub async fn retry_refused_typed_edges(ns: &Arc<NodeService>, order_cache: &OrderCache) -> usize {
    let Some(state) = order_cache.lock().await.durable_handle() else {
        return 0;
    };
    let (refused, superseded): (Vec<TypedEdge>, Vec<TypedEdge>) = {
        let st = state.lock().await;
        (
            st.typed_edges_in(TypedEdgeState::Refused)
                .into_iter()
                .filter(TypedEdge::is_apply_refusal)
                .take(MAX_REFUSED_TYPED_RETRIES)
                .collect(),
            st.typed_edges_in(TypedEdgeState::Superseded)
                .into_iter()
                .take(MAX_REFUSED_TYPED_RETRIES)
                .collect(),
        )
    };
    let mut applied = 0;
    for edge in refused.into_iter().chain(superseded) {
        let id = edge.id();
        // A newer record (the edge was delivered or removed since) is not this one.
        if state.lock().await.typed_edge(&id).map(|e| e.state) != Some(edge.state) {
            continue;
        }
        match apply_typed_edge(
            ns,
            order_cache,
            &edge.in_node,
            &edge.out_node,
            &edge.rel_type,
            &edge.properties,
            edge.seq,
        )
        .await
        {
            TypedApply::Applied => applied += 1,
            // A workspace row set aside for a value made here: applied when that value is
            // refused by the workspace (it then stops blocking the row) or removed, dropped as
            // stale once the newer value is delivered (the workspace's own order then decides).
            TypedApply::Superseded { keep } => {
                note_superseded(
                    order_cache,
                    (&edge.in_node, &edge.out_node, &edge.rel_type),
                    &edge.properties,
                    edge.seq,
                    keep,
                )
                .await
            }
            _ => {}
        }
    }
    applied
}

/// The edges this device holds that compete with `in_node -[kind]-> out_node` for a
/// one-valued relationship: another target of the same source when the declaration holds
/// one target per source (`cardinality: one`), another source of the same type for the same
/// target when it holds one source per target (`reverse_cardinality: one`, a task's single
/// assignee or project). Empty for a many-valued relationship.
async fn one_valued_competitors(
    ns: &Arc<NodeService>,
    in_node: &str,
    out_node: &str,
    kind: &str,
) -> Vec<(String, String)> {
    use nodespace_core::models::schema::{RelationshipCardinality, RelationshipDirection};
    let Ok(schemas) = ns.get_all_schemas().await else {
        return Vec::new();
    };
    let (mut forward, mut reverse) = (false, false);
    for relationship in schemas.iter().flat_map(|s| s.relationships.iter()) {
        if relationship.name == kind && relationship.direction == RelationshipDirection::Out {
            forward |= relationship.cardinality == RelationshipCardinality::One;
            reverse |= relationship.reverse_cardinality == RelationshipCardinality::One;
        }
    }
    let mut competitors = Vec::new();
    if forward {
        if let Ok(targets) = ns
            .store()
            .get_edge_targets_by_source(&[in_node.to_string()], kind)
            .await
        {
            for target in targets.into_values().flatten().filter(|t| t != out_node) {
                competitors.push((in_node.to_string(), target));
            }
        }
    }
    if reverse {
        let source_type = ns
            .get_node(in_node)
            .await
            .ok()
            .flatten()
            .map(|n| n.node_type);
        if let Ok(sources) = ns
            .store()
            .get_edge_sources_by_target(&[out_node.to_string()], kind)
            .await
        {
            for source in sources.into_values().flatten().filter(|s| s != in_node) {
                let same_type = ns
                    .get_node(&source)
                    .await
                    .ok()
                    .flatten()
                    .map(|n| n.node_type)
                    == source_type;
                if same_type {
                    competitors.push((source, out_node.to_string()));
                }
            }
        }
    }
    competitors
}

/// The recorded typed edge `id` in any state.
async fn recorded_typed_edge_any(order_cache: &OrderCache, id: &str) -> Option<TypedEdge> {
    let durable = order_cache.lock().await.durable_handle()?;
    let edge = durable.lock().await.typed_edge(id);
    edge
}

/// The workspace no longer holds the typed edge: take it out here and forget it. A copy
/// this device made and has not delivered yet is left (it is pushed, and the workspace's
/// delete says nothing about it).
async fn drop_typed_edge(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    in_node: &str,
    out_node: &str,
    kind: &str,
) {
    let id = nodespace_sync::push::supabase::edge_id(in_node, out_node, kind);
    purge_buffered_link(pending_edges, (kind, in_node, out_node)).await;
    if typed_edge_is_ours(order_cache, &id).await {
        return;
    }
    if let Err(e) = ns.delete_relationship(in_node, kind, out_node).await {
        debug!(in_node, out_node, kind, error = %e, "apply: typed edge delete — local edge absent, skipping");
    }
    forget_typed_edge_record(order_cache, &id).await;
}

/// Drop every buffered typed edge whose derived id is `edge_id`: a delete that carries only
/// the id names an edge still waiting in the buffer, which no table of applied edges holds.
async fn purge_buffered_typed_by_id(pending_edges: &Arc<Mutex<PendingEdges>>, edge_id: &str) {
    pending_edges.lock().await.retain(|held| match held {
        PendingEdge::Typed {
            in_node,
            out_node,
            kind,
            ..
        } => nodespace_sync::push::supabase::edge_id(in_node, out_node, kind) != edge_id,
        _ => true,
    });
}

/// Record `edge` durably (a persistent cache only: a default one keeps nothing).
async fn record_typed_edge(order_cache: &OrderCache, edge: TypedEdge) {
    let durable = order_cache.lock().await.durable_handle();
    if let Some(state) = durable {
        state.lock().await.set_typed_edge(&edge);
    }
}

async fn forget_typed_edge_record(order_cache: &OrderCache, id: &str) {
    let durable = order_cache.lock().await.durable_handle();
    if let Some(state) = durable {
        state.lock().await.forget_typed_edge(id);
    }
}

/// The recorded typed edge `id`, if this device has applied or pushed it.
async fn recorded_typed_edge(order_cache: &OrderCache, id: &str) -> Option<TypedEdge> {
    let durable = order_cache.lock().await.durable_handle()?;
    let edge = durable.lock().await.typed_edge(id);
    edge.filter(|e| e.state != TypedEdgeState::Refused)
}

/// Is this device's own copy of the typed edge `id` still owed to the workspace (made here
/// and not delivered, or removed here and the delete not delivered)? A pull of the same
/// edge must not undo it: the delivery settles the question.
async fn typed_edge_is_ours(order_cache: &OrderCache, id: &str) -> bool {
    let durable = order_cache.lock().await.durable_handle();
    match durable {
        Some(state) => matches!(
            state.lock().await.typed_edge(id).map(|e| e.state),
            Some(TypedEdgeState::Owed | TypedEdgeState::RemovalOwed)
        ),
        None => false,
    }
}

/// A node just landed — retry any buffered edges that reference it (as either
/// endpoint). An edge still not applicable (its *other* endpoint also hasn't landed)
/// is re-buffered until that node arrives too; a `member_of` edge the store now
/// permanently refuses (a non-root member, ADR-059 §2) is dropped rather than
/// re-buffered forever.
async fn drain_pending_edges(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    node_id: &str,
) {
    drain_pending_edges_for(
        ns,
        pending_edges,
        order_cache,
        &HashSet::from([node_id.to_string()]),
    )
    .await;
}

/// [`drain_pending_edges`] for a whole set of nodes that just landed (a batched page):
/// one pass over the buffer, however many nodes the page brought.
async fn drain_pending_edges_for(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    landed: &HashSet<String>,
) {
    // Known narrow residual: a delete arriving mid-drain can race a failed re-buffer of the
    // same link, which then stays buffered until the next landing or reconnect.
    let ready: Vec<PendingEdge> = {
        let mut buf = pending_edges.lock().await;
        if buf.is_empty() || landed.is_empty() {
            return;
        }
        let mut ready = Vec::new();
        let mut rest = Vec::new();
        for edge in buf.drain(..) {
            if edge.references(landed) {
                ready.push(edge);
            } else {
                rest.push(edge);
            }
        }
        **buf = rest;
        ready
    };
    // Edges still not applicable go back together once the pass is done, keeping any
    // entry for the same link that was buffered meanwhile (it is newer).
    let mut failed: Vec<PendingEdge> = Vec::new();
    let mut attached = 0usize;
    let mut dropped = 0usize;
    // Comments created here with a link that waited: their replies may wait for them.
    let mut comments_landed: HashSet<String> = HashSet::new();
    let waiting = ready.len();
    for edge in ready {
        match &edge {
            PendingEdge::HasChild {
                child,
                parent,
                edge_at,
                order,
                exact,
            } => {
                // The same check as for a live edge: an older cloud edge that waited for
                // its node must not move the note back over a move made here meanwhile.
                let incoming =
                    classify_incoming_parent_edge(ns, order_cache, parent, child, *edge_at).await;
                let previous_parent = ns.get_parent(child).await.ok().flatten().map(|p| p.id);
                if matches!(incoming, IncomingParentEdge::KeepLocalMove) {
                    debug!(parent = %parent, child = %child, "apply: a buffered cloud parent edge older than this device's own move of the note — keeping the move for the sweep to push");
                    continue;
                }
                // The order the edge carried goes back into the cache (it may have been
                // evicted meanwhile), so the edge keeps its slot.
                if let Err(e) =
                    apply_has_child(ns, order_cache, parent, child, *order, *exact).await
                {
                    debug!(parent = %parent, child = %child, error = %e, "apply: buffered has_child edge still not applicable — re-buffering");
                    failed.push(edge);
                } else {
                    debug!(parent = %parent, child = %child, "apply: attached buffered has_child edge after node landed");
                    attached += 1;
                    cache_edge_endpoint(
                        order_cache,
                        &nodespace_sync::push::supabase::edge_id(parent, child, "has_child"),
                        parent,
                        child,
                    )
                    .await;
                    forget_replaced_parent_edge(
                        order_cache,
                        previous_parent.as_deref(),
                        parent,
                        child,
                    )
                    .await;
                    if let IncomingParentEdge::CloudMoveWins {
                        local_parent,
                        local_edge_at,
                    } = &incoming
                    {
                        journal_lost_local_move(
                            ns,
                            parent,
                            child,
                            *edge_at,
                            local_parent,
                            *local_edge_at,
                        )
                        .await;
                    }
                }
            }
            PendingEdge::MemberOf { member, collection } => {
                if member_removal_owed(order_cache, collection, member).await {
                    continue;
                }
                match ns
                    .create_relationship(member, "member_of", collection, serde_json::json!({}))
                    .await
                {
                    Ok(_) => {
                        debug!(member = %member, collection = %collection, "apply: attached buffered member_of edge after node landed");
                        attached += 1;
                        // A membership that waited for its node is a cloud edge too: record
                        // it like the direct path does (see the member_of upsert above).
                        let id =
                            nodespace_sync::push::postgrest::member_of_edge_id(collection, member);
                        cache_edge_endpoint(order_cache, &id, collection, member).await;
                    }
                    Err(e) if is_permanent_relationship_rejection(&e.to_string()) => {
                        // A non-root member (ADR-059 §2): identical on every retry, so
                        // dropping it rather than re-buffering avoids a permanent leak.
                        dropped += 1;
                        warn!(member = %member, collection = %collection, reason = %e, "apply: buffered member_of edge permanently rejected (member is not a root node) — dropping")
                    }
                    Err(e) => {
                        debug!(member = %member, collection = %collection, error = %e, "apply: buffered member_of edge still not applicable — re-buffering");
                        failed.push(edge);
                    }
                }
            }
            PendingEdge::Typed {
                in_node,
                out_node,
                kind,
                properties,
                seq,
            } => {
                if typed_edge_is_ours(
                    order_cache,
                    &nodespace_sync::push::supabase::edge_id(in_node, out_node, kind),
                )
                .await
                {
                    continue;
                }
                match apply_typed_edge(ns, order_cache, in_node, out_node, kind, properties, *seq)
                    .await
                {
                    TypedApply::Applied => {
                        attached += 1;
                        debug!(kind = %kind, "apply: attached buffered typed edge after node landed");
                        if kind == nodespace_core::models::COMMENT_ON {
                            comments_landed.insert(in_node.clone());
                        }
                    }
                    TypedApply::Superseded { keep } => {
                        note_superseded(
                            order_cache,
                            (in_node, out_node, kind),
                            properties,
                            *seq,
                            keep,
                        )
                        .await
                    }
                    TypedApply::Waiting | TypedApply::Transient => failed.push(edge),
                    TypedApply::Refused(reason) => {
                        record_typed_edge(
                            order_cache,
                            TypedEdge::not_applied(in_node, out_node, kind, &reason, properties),
                        )
                        .await
                    }
                }
            }
        }
    }
    let still_waiting = failed.len();
    buffer_edges(&mut *pending_edges.lock().await, failed, false);
    if !comments_landed.is_empty() {
        Box::pin(drain_pending_edges_for(
            ns,
            pending_edges,
            order_cache,
            &comments_landed,
        ))
        .await;
    }
    if attached > 0 || dropped > 0 {
        info!(
            examined = waiting,
            attached,
            dropped,
            still_waiting,
            "apply: buffered edges examined after their node landed"
        );
    }
}

/// What the stale / echo / LWW gate decided about an incoming cloud upsert.
///
/// The two skip cases are kept apart because they say opposite things about what
/// the local row now holds, and every caller that records a sync mark depends on
/// the difference — see [`Applied::converged`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UpsertGate {
    /// Write the cloud row locally.
    Apply,
    /// Skip: the local row ALREADY holds this cloud row's content — a version tie
    /// with an identical `modified_at`, i.e. this device's own write echoed back.
    /// Nothing is written, but the row genuinely reflects the cloud version.
    AlreadyConverged,
    /// Skip: the local row is strictly ahead of the cloud row (a stale
    /// re-delivery), or wins the LWW tie-break on a version tie. Either way the
    /// local row KEEPS ITS OWN, different content — it does not hold the cloud
    /// row's.
    LocalRetained,
}

/// Re-quantise a timestamp to the resolution the cloud column actually stores.
///
/// The tenant schema types `nodes.modified_at` as `TIMESTAMPTZ` — microseconds —
/// while the local store writes an RFC 3339 string straight off `Utc::now()`, which
/// carries nanoseconds. A timestamp that round-trips through the cloud therefore
/// comes back at a DIFFERENT sub-microsecond value from the row it was sent from,
/// purely from re-quantisation. Comparing at the finer resolution compares that,
/// not the writes, and this device's own echo would read as a locally-newer edit
/// and never be recognised as converged — leaving the pull with no mark to record
/// for a row it genuinely shares with the cloud.
///
/// **Rounds rather than truncates, to match Postgres.** Postgres rounds fractional
/// seconds to the nearest microsecond on input, so truncating here disagrees with
/// it by one microsecond exactly when the nanoseconds round UP — and the local side
/// then reads as *older* than its own echo, which classifies as `Apply` and rewrites
/// the row with content it already holds, bumping its version for nothing. Rounding
/// agrees with Postgres; and if the cloud ever truncated instead, the disagreement
/// would land on `LocalRetained`, i.e. a missed mark and an extra probe rather than
/// a spurious write. Wrong in the harmless direction either way.
fn at_cloud_resolution(t: DateTime<Utc>) -> DateTime<Utc> {
    use chrono::SubsecRound as _;
    t.round_subsecs(6)
}

/// Classify an incoming cloud upsert. Pure so the LWW tie-break is unit-testable:
///
/// - local **strictly ahead** in version ⇒ `LocalRetained` (stale re-delivery).
/// - version **tie** ⇒ Last-Writer-Wins by `modified_at`: an identical timestamp
///   is our own echo (`AlreadyConverged`); a strictly newer local timestamp is a
///   concurrent local edit that should win on the push side (`LocalRetained`);
///   apply only when the cloud row is **strictly newer**. The old
///   `local.version >= cloud` gate skipped *every* tie, stranding the
///   offline-reconnect loser (B's unpushed edit and A's cloud edit are the same
///   version) on its losing content forever.
/// - local **behind** ⇒ `Apply` (normal catch-up).
fn classify_cloud_upsert(
    local_version: i64,
    local_modified_at: DateTime<Utc>,
    cloud_version: i64,
    cloud_modified_at: DateTime<Utc>,
) -> UpsertGate {
    use std::cmp::Ordering;
    match local_version.cmp(&cloud_version) {
        Ordering::Greater => UpsertGate::LocalRetained,
        Ordering::Less => UpsertGate::Apply,
        // Compared at the cloud column's own resolution — see `at_cloud_resolution`.
        // Only pairs inside a single microsecond are affected, which is exactly the
        // band where the difference is the round trip rather than the writes.
        Ordering::Equal => {
            match at_cloud_resolution(local_modified_at)
                .cmp(&at_cloud_resolution(cloud_modified_at))
            {
                Ordering::Equal => UpsertGate::AlreadyConverged,
                Ordering::Greater => UpsertGate::LocalRetained,
                Ordering::Less => UpsertGate::Apply,
            }
        }
    }
}

/// The property keys a pulled cloud row removes from the local row it is applied to: the
/// keys the local row would push that the cloud row (as it will be written, device-only
/// values carried forward) does not hold.
///
/// What core enforces: an unset names a BARE field and removes it from EVERY non-`_` type
/// bucket of the node, after the cloud properties are merged in. So:
///
/// - A key the cloud row holds in any bucket is never named, or the value just written would
///   be deleted. This check is by bare name across buckets, so a stale local `task.status`
///   survives when the cloud row holds `other.status` (kept, never lost).
/// - Only what the push would send is a candidate (`node_row`: device-only values, retired
///   marks, prefixed state, stored declarations and `_` keys are not the cloud's to remove).
/// - Because core removes by bare name, a key that ALSO exists in a bucket the push strips
///   (a device-only field in another bucket sharing the name) is skipped, so the removal
///   cannot take a device-only value with it.
/// - Sync's own state field and a schema node are never touched, a cloud row whose
///   properties are not an object removes nothing, and nothing is removed while the local
///   or cloud type's localOnly chain is unresolved (which keys are device-only is then not
///   known, and the push view would not strip them).
fn keys_dropped_by_cloud_row(
    local: &nodespace_core::Node,
    cloud_node_type: &str,
    cloud_properties: &serde_json::Value,
    chain_resolved: bool,
) -> Vec<String> {
    use nodespace_core::models::CoreNodeType;
    if !chain_resolved
        || !nodespace_sync::local_only::chain_known(&local.node_type)
        || CoreNodeType::Schema.is_exactly(&local.node_type)
        || CoreNodeType::Schema.is_exactly(cloud_node_type)
        || nodespace_sync::device_local::is_settings_node(&local.id)
    {
        return Vec::new();
    }
    let Some(cloud_buckets) = cloud_properties.as_object() else {
        return Vec::new();
    };
    let buckets =
        |v: &serde_json::Value| -> Vec<(String, serde_json::Map<String, serde_json::Value>)> {
            v.as_object()
                .map(|o| {
                    o.iter()
                        .filter(|(name, _)| !name.starts_with('_'))
                        .filter_map(|(name, b)| b.as_object().map(|b| (name.clone(), b.clone())))
                        .collect()
                })
                .unwrap_or_default()
        };
    let held_by_cloud: HashSet<&str> = cloud_buckets
        .iter()
        .filter(|(name, _)| !name.starts_with('_'))
        .filter_map(|(_, b)| b.as_object())
        .flat_map(|b| b.keys().map(String::as_str))
        .collect();
    let pushed = nodespace_sync::migration::push::node_row(local);
    let local_pushed = pushed
        .get("properties")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let pushed_buckets = buckets(&local_pushed);
    // Names the push strips somewhere: core would remove them there too.
    let stripped: HashSet<String> = buckets(&local.properties)
        .into_iter()
        .flat_map(|(bucket, fields)| {
            let sent = pushed_buckets
                .iter()
                .find(|(name, _)| *name == bucket)
                .map(|(_, f)| f.clone())
                .unwrap_or_default();
            fields
                .into_iter()
                .map(|(k, _)| k)
                .filter(move |k| !sent.contains_key(k))
                .collect::<Vec<_>>()
        })
        .collect();
    let mut keys: Vec<String> = pushed_buckets
        .into_iter()
        .flat_map(|(bucket, fields)| {
            fields
                .into_iter()
                .map(|(k, _)| k)
                .filter(move |k| !nodespace_sync::node_kinds::is_sync_state_key(&bucket, k))
                .collect::<Vec<_>>()
        })
        .filter(|k| {
            !k.is_empty()
                && !k.starts_with('_')
                && !held_by_cloud.contains(k.as_str())
                && !stripped.contains(k)
        })
        .collect();
    keys.sort();
    keys.dedup();
    keys
}

/// What a pulled row removes from the local row `local`, with the local values made
/// recoverable first: unless the row is still exactly what was last synced (nothing of the
/// person's to lose), the local row is journaled BEFORE anything is written, so a crash
/// cannot lose the removed values. If the journal cannot take the record, nothing is
/// unset and the row applies without the removal.
fn unset_for_pull(
    local: &nodespace_core::Node,
    base: Option<&SyncedBase>,
    cloud: &nodespace_core::Node,
    reconciled_properties: &serde_json::Value,
    chain_resolved: bool,
    already_journaled: bool,
) -> Vec<String> {
    let keys = keys_dropped_by_cloud_row(
        local,
        &cloud.node_type,
        reconciled_properties,
        chain_resolved,
    );
    // A forced apply is a conflict already decided: its caller journaled the loser.
    if keys.is_empty()
        || already_journaled
        || base.is_some_and(|b| b.is_held_by(local))
        || local_row_unchanged_since_cloud(local)
    {
        return keys;
    }
    let recorded = record_superseded_edit(superseded_local_edit(
        local,
        ConflictCause::Occ,
        cloud.version,
        cloud.modified_at,
    ));
    if recorded {
        keys
    } else {
        warn!(node_id = %local.id, "apply: the journal could not take the local properties a pulled row removes — applying the row without removing them");
        Vec::new()
    }
}

/// A short name for an error's kind, for a log line: the error's own text can carry a
/// property value, so it is never logged.
fn error_kind(e: &NodeServiceError) -> &'static str {
    match e {
        NodeServiceError::ValidationFailed(_) => "validation_failed",
        NodeServiceError::InvalidUpdate(_) => "invalid_update",
        NodeServiceError::PlayValidationFailed { .. } => "play_validation_failed",
        _ => "other",
    }
}

/// Whether a write that unsets keys failed in a way dropping the unset can cure: a field the
/// schema requires cannot be removed, and must not wedge the pull of its row. Core does not
/// tell an unset-specific refusal from any other validation failure, so every validation
/// refusal is retried once without the unset (the retry fails the same way when the cause was
/// something else, and that error is then returned). A key kept this way stays on the device
/// and the sweep may push it back to the cloud, which restores the property the other device
/// removed; the row itself is never stuck.
fn is_unset_refusal(e: &NodeServiceError) -> bool {
    matches!(
        e,
        NodeServiceError::ValidationFailed(_)
            | NodeServiceError::InvalidUpdate(_)
            | NodeServiceError::PlayValidationFailed { .. }
    )
}

/// Whether `local` already holds everything a pulled upsert of `cloud` would write: the
/// type, text, lifecycle state and the properties that replicate, compared as the digest
/// of a row as it is pushed (the wire form of a node's properties is not the stored one,
/// and a device-only property is not part of what the cloud holds). `cloud` carries the
/// properties as they would be written, with the local row's device-only values kept.
fn holds_cloud_content(local: &nodespace_core::Node, cloud: &nodespace_core::Node) -> bool {
    nodespace_sync::merge::same_content(
        &nodespace_sync::merge::fingerprint_of_node(local),
        &nodespace_sync::merge::fingerprint_of_node(cloud),
    )
}

/// What [`apply_node_upsert`] did with one cloud row.
///
/// Three states, not two, because "nothing was written" splits into a row that
/// already holds the cloud content and a row that kept its own — and only the
/// former may be recorded as synced at that cloud version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertApplied {
    /// The cloud row was written locally; carries the **local** version it landed
    /// at (never the cloud version — see the note on [`Applied::local_version`]).
    Written(i64),
    /// Nothing was written: the local row already holds this cloud row's content
    /// (this device's own write echoed back).
    AlreadyConverged,
    /// Nothing was written: the local row kept its own, divergent content.
    LocalRetained,
    /// Nothing was written: the cloud row is newer than the local one (a higher version or
    /// a later time) but carries exactly what the local row already holds. Carries the
    /// local version the row keeps, so a write made with a version read before the replay
    /// still succeeds and the sync mark is recorded in local version space.
    Unchanged(i64),
}

/// Apply a node Upsert with a single retry on the narrow race between `get_node`
/// and the subsequent write, plus a stale-echo / virtual-date guard. Operates
/// purely on the local NodeService (backend-agnostic), so it is reused verbatim
/// from the SurrealDB path.
///
/// Returns [`UpsertApplied::Written`] with the **local** version the row landed
/// at, or one of the two skip states when the gate wrote nothing. Callers must not
/// substitute `cloud_version` for the reported version: an update lands at
/// `existing.version + 1`, which sits BELOW the cloud version whenever one cloud
/// write coalesced several edits. The distinction is load-bearing — the pull loop
/// keys its local-echo cache on this number, and a cloud-space key is one a later
/// genuine user edit can reach, at which point that edit is dropped as an echo.
///
/// `base` is what the device last synced of the node: the gate's "the local row is
/// newer, keep it" does not hold against a newer cloud row while the local row still
/// carries only the synced content (see [`SyncedBase::yields_to`]). `None` leaves the
/// gate alone.
pub(super) async fn apply_node_upsert(
    ns: &Arc<NodeService>,
    id: &str,
    core: &nodespace_core::Node,
    cloud_version: i64,
    base: Option<&SyncedBase>,
) -> Result<UpsertApplied, NodeServiceError> {
    apply_node_upsert_inner(ns, id, core, cloud_version, false, None, base).await
}

/// Does `node` define a user schema with fields? Core refuses to create one with a plain create
/// ("create it with create_schema, which checks them"), so a pulled one is made through the
/// schema path instead.
fn schema_carries_fields(node: &nodespace_core::Node) -> bool {
    node.node_type == "schema"
        && node
            .properties
            .get("fields")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|fields| !fields.is_empty())
}

/// The properties a schema's node row stores (`nodespace_core::models::schema_node::to_properties`).
const STORED_SCHEMA_KEYS: [&str; 10] = [
    "isCore",
    "schemaVersion",
    "fields",
    "customFields",
    "abstract",
    "children",
    "parent",
    "titleTemplate",
    "propertiesHeaderSummaryTemplate",
    "contextPaths",
];

/// Create the user schema a pulled row defines through core's `create_schema`, which checks its
/// fields and writes them as the definition. Everything `create_schema` can take is passed on:
/// the name, fields, abstract flag, structural rules, templates, and the `extends` parent,
/// relationships and description when the row carries them (see
/// [`nodespace_sync::node_kinds::SCHEMA_DEFINITION_EXTRAS`]). Returns the version the local row
/// holds.
///
/// A row is never applied as a reduced copy: one that carries a property `create_schema` cannot
/// take (custom fields, context paths, an unknown key) is refused, and so is one whose stored
/// form, read back, does not hold the same content as the workspace's row, since this device
/// would then send the schema back changed. In that case the schema just made is removed again.
/// A refusal of the definition comes back as an invalid update (the caller sets the row aside);
/// a failure of the store comes back as a query failure (the cursor holds and the row is tried
/// again).
async fn create_schema_from_row(
    ns: &Arc<NodeService>,
    node: &nodespace_core::Node,
) -> Result<i64, NodeServiceError> {
    use nodespace_core::markdown::MarkdownError;
    use nodespace_core::schema::{create_schema, parse_create_schema_params};
    use nodespace_core::services::normalize_schema_id;

    // `create_schema` names the schema's id from its name; a row under another id cannot be made
    // that way, and making it under the wrong id would leave the peer's schema unreachable.
    if normalize_schema_id(&node.content) != node.id {
        return Err(NodeServiceError::invalid_update(format!(
            "Schema '{}' is stored under the id '{}', which is not the id its name gives it.",
            node.content, node.id
        )));
    }
    let props = &node.properties;
    let carried = |key: &str| {
        STORED_SCHEMA_KEYS.contains(&key)
            || nodespace_sync::node_kinds::SCHEMA_DEFINITION_EXTRAS.contains(&key)
    };
    if let Some(key) = props
        .as_object()
        .and_then(|map| map.keys().find(|k| !carried(k)))
    {
        return Err(NodeServiceError::invalid_update(format!(
            "Schema '{}' carries '{key}', which this device cannot hold on a schema.",
            node.content
        )));
    }
    for key in ["customFields", "contextPaths"] {
        if props
            .get(key)
            .and_then(serde_json::Value::as_array)
            .is_some_and(|list| !list.is_empty())
        {
            return Err(NodeServiceError::invalid_update(format!(
                "Schema '{}' carries '{key}', which core cannot take when a schema is created.",
                node.content
            )));
        }
    }
    let mut params = serde_json::json!({
        "name": node.content,
        "description": props.get("description").and_then(serde_json::Value::as_str).unwrap_or(""),
        "fields": props.get("fields").cloned().unwrap_or_else(|| serde_json::json!([])),
        "abstract": props.get("abstract").and_then(serde_json::Value::as_bool).unwrap_or(false),
    });
    for (key, param) in [
        ("extends", "extends"),
        ("relationships", "relationships"),
        ("children", "children"),
        ("parent", "parent"),
        ("titleTemplate", "title_template"),
        (
            "propertiesHeaderSummaryTemplate",
            "properties_header_summary_template",
        ),
    ] {
        if let Some(value) = props.get(key).filter(|v| !v.is_null()) {
            params[param] = value.clone();
        }
    }
    let refused = |e: MarkdownError| match e {
        MarkdownError::InvalidParams(msg) => NodeServiceError::invalid_update(msg),
        other => NodeServiceError::QueryFailed(other.to_string()),
    };
    let parsed = parse_create_schema_params(params).map_err(refused)?;
    let created = create_schema(ns, parsed).await.map_err(refused)?;
    let stored = ns
        .get_node(&created.schema_id)
        .await?
        .ok_or_else(|| NodeServiceError::node_not_found(created.schema_id))?;
    let cloud = nodespace_sync::merge::fingerprint_of_cloud_columns(
        &node.node_type,
        &node.content,
        &node.properties,
        &node.lifecycle_status,
    );
    if nodespace_sync::merge::fingerprint_of_node(&stored) != cloud {
        if let Err(e) = ns.delete_node(&stored.id, stored.version).await {
            warn!(node_id = %stored.id, error = %e, "apply: the schema made from a pulled row could not be removed again");
        }
        return Err(NodeServiceError::invalid_update(format!(
            "Schema '{}' would be stored differently here than in the workspace, so this device would send it back changed.",
            node.content
        )));
    }
    Ok(stored.version)
}

/// [`apply_node_upsert`] without the stale/LWW gate: the cloud row replaces the
/// local node unconditionally. For a conflict that has ALREADY been decided in the
/// cloud's favour (a lost last-write-wins, or a write the database refused), where
/// the gate's "local is ahead, keep it" answer is exactly the divergence being
/// repaired. The caller journals the loser first; no snapshot is taken here.
///
/// `at_version` is the local version the caller journaled. The local row is
/// re-read right here, immediately before the write (whose own optimistic check then
/// pins the version it read), so an edit typed after that snapshot — during a
/// network fetch, say — is detected and the row is left alone
/// ([`UpsertApplied::LocalRetained`]) instead of being overwritten unrecorded.
pub async fn apply_node_upsert_forced(
    ns: &Arc<NodeService>,
    id: &str,
    core: &nodespace_core::Node,
    cloud_version: i64,
    at_version: Option<i64>,
) -> Result<UpsertApplied, NodeServiceError> {
    apply_node_upsert_inner(ns, id, core, cloud_version, true, at_version, None).await
}

/// The localOnly chain of a type the core schemas do not know (a user-defined or
/// extension subtype), resolved through the database's schema nodes. `None` for
/// a core type (already covered) or when resolution fails: the reconcile then
/// still scrubs every known declaring bucket, so a failure never lets a foreign
/// value through for a known base type.
async fn local_only_chain(
    ns: &Arc<NodeService>,
    node_type: &str,
) -> Option<nodespace_sync::local_only::ResolvedChain> {
    if nodespace_sync::local_only::is_core_type(node_type) {
        return None;
    }
    match ns.resolve_field_owners(node_type).await {
        Ok((fields, owners, chain)) => {
            let resolved = nodespace_sync::local_only::resolved_chain(&fields, &owners, chain);
            // The synchronous row builders (a push row, a fingerprint) read it from here.
            nodespace_sync::local_only::remember_chain(node_type, Some(resolved.clone()));
            Some(resolved)
        }
        Err(e) => {
            warn!(node_type, error = %e, "could not resolve the localOnly chain; scrubbing known buckets only");
            None
        }
    }
}

/// Make the localOnly chain of `node_type` known to the row builders before a row of that
/// type is built for the cloud. A core type needs nothing. An error is returned, not
/// swallowed: a push that cannot tell which fields stay on the device must not send the row.
pub(crate) async fn ensure_local_only_chain(
    ns: &Arc<NodeService>,
    node_type: &str,
) -> Result<(), NodeServiceError> {
    if nodespace_sync::local_only::is_core_type(node_type) {
        return Ok(());
    }
    let (fields, owners, chain) = ns.resolve_field_owners(node_type).await?;
    nodespace_sync::local_only::remember_chain(
        node_type,
        Some(nodespace_sync::local_only::resolved_chain(
            &fields, &owners, chain,
        )),
    );
    Ok(())
}

/// Resolve the localOnly chain of every user-defined and extension type in the database and
/// fold them into the remembered set (a session start, a schema event, and the retry tick
/// while a pass is pending). A type that cannot be resolved keeps the chain it had, and a
/// chain stored by a push while this pass was reading is not overwritten. Returns whether
/// every type resolved; otherwise [`nodespace_sync::local_only::refresh_pending`] stays set
/// so the tick tries again, and a push of a type that is not resolved fails (see
/// [`nodespace_sync::local_only::require_chain_known`]).
pub(crate) async fn refresh_local_only_chains(ns: &Arc<NodeService>) -> bool {
    let started = nodespace_sync::local_only::refresh_started();
    let schemas = match ns.get_all_schemas().await {
        Ok(schemas) => schemas,
        Err(e) => {
            warn!(error = %e, "could not list the schemas to resolve localOnly chains; a type that is not resolved is not pushed");
            nodespace_sync::local_only::set_refresh_pending(true);
            return false;
        }
    };
    let mut chains = std::collections::HashMap::new();
    let mut complete = true;
    for schema in schemas {
        let id = schema.envelope.id;
        if nodespace_sync::local_only::is_core_type(&id) {
            continue;
        }
        match ns.resolve_field_owners(&id).await {
            Ok((fields, owners, chain)) => {
                chains.insert(
                    id,
                    nodespace_sync::local_only::resolved_chain(&fields, &owners, chain),
                );
            }
            Err(e) => {
                warn!(node_type = %id, error = %e, "could not resolve the localOnly chain; keeping the one held");
                complete = false;
            }
        }
    }
    nodespace_sync::local_only::merge_remembered_chains(started, chains);
    nodespace_sync::local_only::set_refresh_pending(!complete);
    complete
}

/// Write a pulled update to a seeded root through the batched update (see the caller), after
/// checking the row still holds `expected_version`: a row edited since it was read yields
/// [`NodeServiceError::VersionConflict`], as `update_node` would, and nothing is written.
async fn seeded_root_write(
    ns: &Arc<NodeService>,
    id: &str,
    expected_version: i64,
    update: NodeUpdate,
) -> Result<nodespace_core::Node, NodeServiceError> {
    let current = ns
        .get_node(id)
        .await?
        .ok_or_else(|| NodeServiceError::node_not_found(id))?;
    if current.version != expected_version {
        return Err(NodeServiceError::version_conflict(
            id,
            expected_version,
            current.version,
        ));
    }
    // A pulled row carries peers' values of `system` fields (a chat's summary, a person's
    // `auth_status`): core refuses them from any write outside this scope.
    ns.maintaining_system_fields(ns.bulk_update(vec![(id.to_string(), update)]))
        .await?;
    ns.get_node(id)
        .await?
        .ok_or_else(|| NodeServiceError::node_not_found(id))
}

async fn apply_node_upsert_inner(
    ns: &Arc<NodeService>,
    id: &str,
    core: &nodespace_core::Node,
    cloud_version: i64,
    force: bool,
    at_version: Option<i64>,
    base: Option<&SyncedBase>,
) -> Result<UpsertApplied, NodeServiceError> {
    // The local version the write below lands on. Assigned on every branch that
    // reaches the end; the two gate-skip branches return before that.
    let landed: i64;
    // Apply ALL cloud-replicated fields, not just content — a remote edit that
    // changed only `properties` (or `node_type`) would otherwise be dropped while
    // the version still bumped, silently losing the change. `lifecycle_status` is
    // replicated so trash/archive crosses devices (S7). `title` stays
    // local-only (derived) — the tenant schema doesn't carry it.
    // Reconcile localOnly properties on the way IN (ADR-061 §6/§7): drop any
    // localOnly value that arrived from the cloud (never apply a foreign
    // machine-bound value), and carry the LOCAL node's own localOnly values
    // forward so a pulled edit to a synced field can't clobber them.
    // `existing_props` = the local node's current properties, if it exists.
    let lo_chain = local_only_chain(ns, &core.node_type).await;
    let chain_resolved =
        nodespace_sync::local_only::is_core_type(&core.node_type) || lo_chain.is_some();
    let reconciled_props = |existing_props: Option<&serde_json::Value>| {
        let mut p = core.properties.clone();
        nodespace_sync::local_only::reconcile_for_pull_with_chain(
            &core.node_type,
            &mut p,
            existing_props,
            lo_chain.as_ref(),
        );
        p
    };
    // The row is applied as it came: the wire holds a person as `person` and a collection as
    // `collection`, with Sync's state under its bare field.
    let existing_node = ns.get_node(id).await.ok().flatten();
    let update = |existing_props: Option<&serde_json::Value>, unset: Vec<String>| NodeUpdate {
        content: Some(core.content.clone()),
        properties: Some(reconciled_props(existing_props)),
        node_type: Some(core.node_type.clone()),
        lifecycle_status: Some(core.lifecycle_status.clone()),
        unset_properties: unset,
        ..Default::default()
    };
    let reconciled_node = |existing_props: Option<&serde_json::Value>| {
        let mut n = core.clone();
        n.properties = reconciled_props(existing_props);
        n
    };
    let write_update = |ver: i64, existing: nodespace_core::Node| {
        let update = &update;
        async move {
            // A pulled write to a seeded root is the workspace's copy landing, not an edit
            // by this device's person: core's single-row update stamps
            // `_seed.config_modified` on any content or property write to a seeded root,
            // which would make every pulled root look user-edited and park its shipped
            // updates as pending forever. The batched write does not stamp, and has no
            // version check, so the version is compared right before it: an edit typed
            // since the row was read is kept (the caller leaves the row alone).
            let seeded_root = existing
                .properties
                .get(nodespace_sync::local_only::SEED_KEY)
                .is_some_and(serde_json::Value::is_object);
            let unset = unset_for_pull(
                &existing,
                base,
                core,
                &reconciled_props(Some(&existing.properties)),
                chain_resolved,
                force,
            );
            let write = |unset: Vec<String>| async {
                if seeded_root {
                    seeded_root_write(ns, id, ver, update(Some(&existing.properties), unset)).await
                } else {
                    ns.maintaining_system_fields(ns.update_node(
                        id,
                        ver,
                        update(Some(&existing.properties), unset),
                    ))
                    .await
                }
            };
            let had_unset = !unset.is_empty();
            match write(unset).await {
                // A field the schema requires cannot be removed: the rest of the row still
                // applies, and the key stays.
                Err(e) if had_unset && is_unset_refusal(&e) => {
                    warn!(node_id = %id, kind = error_kind(&e), "apply: the write that removes dropped properties was refused — applying the row without removing them");
                    write(Vec::new()).await
                }
                other => other,
            }
        }
    };
    // Creates the row and reports the version the local row now holds. A schema that carries
    // fields cannot be made by a plain create (core checks fields only in `create_schema`), so
    // it goes through that path; its version is read back, since `create_schema` starts at 1.
    let write_create = |existing_props: Option<serde_json::Value>| {
        let reconciled_node = &reconciled_node;
        async move {
            let node = reconciled_node(existing_props.as_ref());
            #[cfg(test)]
            if let Some(make) = FAIL_NODE_CREATES.with(|f| {
                f.borrow()
                    .as_ref()
                    .filter(|(id, _)| *id == node.id)
                    .map(|(_, make)| *make)
            }) {
                return Err(make());
            }
            if schema_carries_fields(&node) {
                return create_schema_from_row(ns, &node).await;
            }
            ns.maintaining_system_fields(ns.create_node(node)).await?;
            Ok(core.version)
        }
    };
    match existing_node {
        Some(existing) => {
            // NodeService synthesises a *virtual* date node for YYYY-MM-DD ids
            // not yet persisted. Treat that as "row absent" for the stale-echo gate
            // or the date page would never get written and any has_child onto it
            // would fail. Core says whether the row is stored: a stored date row
            // (even one still holding the bare date as content) is gated like any
            // node, so a cloud upsert cannot overwrite its local property edits. A
            // failed check propagates: nothing is written.
            let is_virtual_date = existing.node_type == "date" && !ns.is_persisted(id).await?;

            // Stale / echo / LWW gate: skip a re-delivery (local strictly
            // ahead) or our own echo (version tie + same `modified_at`). On a
            // version TIE with a strictly-newer cloud `modified_at`, APPLY — this is
            // the offline-reconnect convergence fix: when B's unpushed edit and A's
            // cloud edit land at the same version, the old `>=` gate skipped forever
            // and B stayed stranded on its losing content. A locally-NEWER edit on a
            // tie is still skipped here so the push-side LWW can defend/rebase it.
            // Snapshot 0 means "absent". A date id without a row reads back as a
            // synthesised placeholder, which is no row then; a date row the person wrote
            // since (even one still holding the bare date as content) is, and moves the
            // node past the snapshot. Core says which it is. A failed check propagates:
            // nothing is written.
            let virtual_at_zero = force && at_version == Some(0) && is_virtual_date;
            if force && !virtual_at_zero && at_version.is_some_and(|at| existing.version > at) {
                debug!(node_id = %id, local = existing.version, snapshot = ?at_version, "forced apply: the local row moved past the journaled snapshot — leaving it");
                return Ok(UpsertApplied::LocalRetained);
            }
            let gate = if force || is_virtual_date {
                // A virtual (not stored) date row is "row absent" for the gate,
                // or the date page would never be written and any has_child onto it
                // would fail. A forced write skips the gate by definition.
                //
                // Known narrow race: a person can create the date row between the
                // `is_persisted` check above and the write below (their write does not
                // take the sync lock), and the write then overwrites it. The window is
                // a few microseconds around one local read and one write, the same
                // class as the content heuristic this replaced; closing it would need
                // a conditional create in core, so it is accepted.
                UpsertGate::Apply
            } else {
                classify_cloud_upsert(
                    existing.version,
                    existing.modified_at,
                    cloud_version,
                    core.modified_at,
                )
            };
            // The local row is "newer" only by a move's bump while it still holds the
            // content last synced: there is no edit of the person's to defend, and the
            // newer cloud text applies (and nothing is journaled, nothing is lost).
            // An archived root is inserted by the atomic RPC (which writes no lifecycle
            // state) and then updated to archived at the SAME version (the pushing device
            // keeps one version number for it), so the update reaches a device that
            // already holds the insert as a version tie that this device's row wins.
            // When only the lifecycle state differs and the row is exactly what was last
            // pulled from the cloud there is nothing local to defend: the state applies.
            let lifecycle_only =
                !force && gate == UpsertGate::LocalRetained && lifecycle_only_tie(&existing, core);
            match gate {
                UpsertGate::Apply => {
                    if !force && base.is_some_and(|b| b.local_edit_survives(&existing, core)) {
                        debug!(node_id = %id, local_v = existing.version, cloud_v = cloud_version, "apply: skip (the cloud row holds only the content last synced; the local row's edit stays and is pushed by the sweep)");
                        return Ok(UpsertApplied::LocalRetained);
                    }
                    // A newer cloud row that carries what the local row already holds is
                    // not a change: writing it would only raise the version and the
                    // modified time, and fail a write made with the version read before.
                    if !force
                        && holds_cloud_content(
                            &existing,
                            &reconciled_node(Some(&existing.properties)),
                        )
                    {
                        debug!(node_id = %id, local_v = existing.version, cloud_v = cloud_version, "apply: skip (the local row already holds this cloud row's content)");
                        return Ok(UpsertApplied::Unchanged(existing.version));
                    }
                }
                UpsertGate::LocalRetained if lifecycle_only => {
                    debug!(node_id = %id, version = cloud_version, from = %existing.lifecycle_status, to = %core.lifecycle_status, "apply: the cloud changed only the lifecycle state at the same version — applying it");
                }
                UpsertGate::AlreadyConverged => {
                    debug!(node_id = %id, local_v = existing.version, cloud_v = cloud_version, "apply: skip (own echo — the local row already holds this cloud content)");
                    return Ok(UpsertApplied::AlreadyConverged);
                }
                UpsertGate::LocalRetained => {
                    if base.is_some_and(|b| {
                        b.yields_to(&existing, core) || b.baseline_root_yields(&existing, core)
                    }) {
                        debug!(node_id = %id, local_v = existing.version, cloud_v = cloud_version, "apply: the local row holds only the synced content (a move, no edit) — the newer cloud text applies");
                    } else {
                        debug!(node_id = %id, local_v = existing.version, cloud_v = cloud_version, "apply: skip (stale re-delivery / local-newer on version tie — the local row keeps its own content)");
                        return Ok(UpsertApplied::LocalRetained);
                    }
                }
            }
            // We're applying. On a version TIE with differing content, a genuine
            // local edit is being superseded by the LWW winner — snapshot it to the
            // local conflict journal before it is overwritten, so the
            // loser's content is preserved rather than silently dropped.
            if !force
                && !base.is_some_and(|b| b.is_held_by(&existing))
                && existing.version == cloud_version
                && existing.content != core.content
                && !local_row_unchanged_since_cloud(&existing)
            {
                record_superseded_edit(superseded_local_edit(
                    &existing,
                    ConflictCause::Occ,
                    cloud_version,
                    core.modified_at,
                ));
            }
            // The store bumps the row to `existing.version + 1` — NOT to
            // `cloud_version`, which can be several ahead when one cloud write
            // coalesced several edits. Report what the row actually holds.
            match write_update(existing.version, existing.clone()).await {
                Ok(updated) => landed = updated.version,
                Err(e) if is_node_not_found_error(&e) => {
                    landed = write_create(Some(existing.properties.clone())).await?;
                }
                // A seeded root edited since it was read: the edit stays, nothing is lost.
                Err(NodeServiceError::VersionConflict { .. })
                    if nodespace_sync::built_in_policy::is_seed_root(&existing) =>
                {
                    return Ok(UpsertApplied::LocalRetained);
                }
                Err(e) => return Err(e),
            }
        }
        // A create persists the node's own `version`, so the local row lands
        // exactly on the cloud version here.
        None => {
            landed = write_create(None).await?;
        }
    }

    // A node colliding with another on a unique field is already journaled by now:
    // `create_node` / `update_node` run core's post-commit collision detection,
    // errors swallowed, so the record exists at apply time. The batched path
    // writes through `bulk_create` / `bulk_update`, which run no such check, and
    // journals through [`journal_unique_collisions`] instead.
    Ok(UpsertApplied::Written(landed))
}

/// After a pulled node has been written, journal a `UniqueFieldCollision` conflict
/// record for every uniqueness-flagged field of its type that collides with another
/// local node: the same record, id and evidence as core's post-commit detection after
/// `create_node` / `update_node` (ADR-068), which the batched apply's `bulk_create` /
/// `bulk_update` do not run. A uniqueness collision is surfaced, never rejected.
///
/// Strictly after the write and never part of the apply outcome: the node is already
/// committed, and every error here (schema lookup, collision lookup, journal write)
/// is logged and swallowed, so a failed scan or journal write can neither fail the
/// apply nor stall the cursor. Nothing is stamped on the node, so it touches no
/// version, no `modified_at`, no event and nothing pushed.
///
/// Idempotent: the record id is derived from the sorted participant ids and
/// `{type}.{field}`, and the journal upserts on it. A page applied again finds the
/// same record and only bumps its occurrence count; a record the user resolved or
/// dismissed is not reopened.
///
/// Mirrors core's `detect_unique_field_collisions` (crate-private there) built from
/// the public pieces it uses: the `extends`-chain field resolution, the shared
/// `find_conflicting_unique` predicate, `deterministic_conflict_id` and
/// `record_conflict`. Core's version stays the one place that decides what a
/// collision is; this one only has to call it on the batched path.
async fn journal_unique_collisions(
    ns: &Arc<NodeService>,
    core: &nodespace_core::Node,
    scan: &mut CollisionScan,
) {
    if let Err(e) = try_journal_unique_collisions(ns, core, scan).await {
        warn!(node_id = %core.id, error = %e, "unique-field collision journaling failed (apply unaffected)");
    }
}

/// What one batched page's collision scan remembers: the unique fields of each type
/// (resolved once per type, not per row) and the conflict records already journaled
/// by this page, so two colliding rows of one page record their conflict once and
/// its occurrence count stays 1, as on the per-row path.
#[derive(Default)]
struct CollisionScan {
    /// node type -> (field name, bucket the value lives under, case-insensitive).
    unique_fields: HashMap<String, Vec<(String, String, bool)>>,
    journaled: HashSet<String>,
}

async fn try_journal_unique_collisions(
    ns: &Arc<NodeService>,
    core: &nodespace_core::Node,
    scan: &mut CollisionScan,
) -> Result<(), String> {
    use nodespace_core::models::ConflictKind;

    if !scan.unique_fields.contains_key(&core.node_type) {
        // Resolved through the `extends` chain: a field a type inherits (a subtype
        // of `person` inherits its unique `email`) is flagged on the ancestor and
        // its value lives under the ancestor's bucket. A type without a schema
        // yields no fields. A failed lookup is not cached, so the next row retries.
        let (fields, owners, _chain) = ns
            .resolve_field_owners(&core.node_type)
            .await
            .map_err(|e| e.to_string())?;
        let resolved = fields
            .iter()
            .filter(|f| f.unique.unwrap_or(false) || f.unique_case_insensitive.unwrap_or(false))
            .map(|f| {
                (
                    f.name.clone(),
                    owners
                        .get(&f.name)
                        .cloned()
                        .unwrap_or_else(|| core.node_type.clone()),
                    f.unique_case_insensitive.unwrap_or(false),
                )
            })
            .collect();
        scan.unique_fields.insert(core.node_type.clone(), resolved);
    }
    let unique_fields = scan.unique_fields[&core.node_type].clone();
    for (field_name, bucket, case_insensitive) in &unique_fields {
        let bucket = bucket.as_str();
        let Some(value) = core
            .properties
            .get(bucket)
            .and_then(|p| p.get(field_name))
            .and_then(|v| v.as_str())
        else {
            continue; // absent or non-string: nothing to collide on
        };
        if value.trim().is_empty() {
            continue; // empty values are never a duplicate
        }
        let Some(other) = ns
            .store()
            .find_conflicting_unique(
                &core.node_type,
                bucket,
                field_name,
                value,
                Some(&core.id),
                *case_insensitive,
            )
            .await
            .map_err(|e| e.to_string())?
        else {
            continue;
        };
        let node_ids = vec![core.id.clone(), other];
        let id = nodespace_core::services::node_service::deterministic_conflict_id(
            ConflictKind::UniqueFieldCollision,
            &node_ids,
            &format!("{}.{}", core.node_type, field_name),
        );
        if !scan.journaled.insert(id.clone()) {
            continue; // the other row of this page already recorded it
        }
        let detail = serde_json::json!({
            "node_type": core.node_type,
            "field": field_name,
            "value": value,
            "case_insensitive": *case_insensitive,
        });
        ns.store()
            .record_conflict(
                &id,
                ConflictKind::UniqueFieldCollision,
                &node_ids,
                detail,
                None,
            )
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Substring the local store embeds in the error it raises when it PERMANENTLY
/// refuses a `member_of` edge whose member is a non-root content node (root-only
/// membership, ADR-059 §2). The store keeps this as a stable sentinel in the error
/// text — its own tests assert on it — so matching it is the supported way to tell a
/// deterministic validation rejection from a transient failure. It surfaces through
/// `NodeService::create_relationship` wrapped as
/// `QueryFailed("Failed to add to collection: member_of_not_root: …")`, and through
/// the cold-sweep's `bulk_add_to_collections` as an error carrying the same
/// substring. This couples the sync layer to that text; if the store ever promotes
/// the rejection to a typed error variant, key on that variant instead.
const MEMBER_OF_NOT_ROOT_MARKER: &str = "member_of_not_root";

/// Substring the local store embeds when it refuses a `member_of` edge because
/// filing it would make a collection a descendant of itself (collection-hierarchy
/// cycle guard). The store keeps `collection_cycle` as a stable sentinel in the
/// error text — its own tests assert on it — and the rejection surfaces through
/// `NodeService::create_relationship` wrapped in `NodeServiceError::CollectionCycle`,
/// whose `Display` carries the substring. Like the root-only rejection it recurs
/// identically on every retry (the offending edge, against fixed local hierarchy
/// state, closes the same cycle every time), so holding the cursor for it would
/// wedge — it must be classified permanent and skipped.
///
/// Skipping is a conflict-resolution decision, not a pure validation no-op: a true
/// cycle only reaches the cloud when two devices concurrently wrote the opposing
/// edges (`A member_of B` on one, `B member_of A` on the other — a single device
/// can't emit a cyclic pair, since core forbids the intermediate). Dropping the
/// losing edge to keep the local hierarchy acyclic is the correct resolution of
/// that conflict, and mirrors the drop-over-wedge tradeoff the root-only marker
/// already makes. If the store ever promotes this to a typed error, key on the
/// `NodeServiceError::CollectionCycle` variant instead of this string.
///
/// Scope: this guards the per-row incremental apply path (`create_relationship`).
/// The cold-sweep bulk path (`bulk_add_to_collections`) does not run the cycle
/// guard at all — that pre-existing store-side gap is tracked separately.
const COLLECTION_CYCLE_MARKER: &str = "collection_cycle";

/// Whether a `create_relationship` apply failure is a PERMANENT, deterministic
/// validation rejection rather than a transient failure that may succeed later.
///
/// A permanent rejection recurs identically on every retry, so holding the sync
/// cursor for it wedges incremental sync forever: an older client can keep pushing
/// the offending edge and each apply refuses it, so the cursor never advances past
/// it. Such an edge must instead be SKIPPED and the cursor advanced.
///
/// A transient failure — the member or collection endpoint hasn't landed yet
/// (foreign key / node absent), lock contention, a network blip — may apply on the
/// next reconnect once the missing row arrives, so it must HOLD the cursor.
///
/// Unknown errors default to TRANSIENT (returns `false`): never silently drop an
/// edge that might still land. Only errors positively identified as deterministic
/// validation rejections are classified permanent. Two rejections qualify today:
/// the root-only membership rule (`member_of_not_root`) and the collection-hierarchy
/// cycle guard (`collection_cycle`) — both are fixed by the data's shape and so recur
/// identically on every retry. A "target must be a collection" mismatch is
/// deliberately NOT treated as permanent, because a not-yet-synced target node can
/// still arrive (or change type) on a later page.
fn is_permanent_relationship_rejection(error_message: &str) -> bool {
    error_message.contains(MEMBER_OF_NOT_ROOT_MARKER)
        || error_message.contains(COLLECTION_CYCLE_MARKER)
}

/// True when the error means "the row this update targeted does not exist" —
/// typed `NodeNotFound`, or the store-level `QueryFailed("Node not found: …")`
/// (raised when `get_node` returned a virtual date row).
fn is_node_not_found_error(e: &NodeServiceError) -> bool {
    if matches!(e, NodeServiceError::NodeNotFound { .. }) {
        return true;
    }
    let NodeServiceError::QueryFailed(msg) = e else {
        return false;
    };
    msg.starts_with("Node not found:")
}

#[cfg(test)]
thread_local! {
    /// How many pages this test thread applied row by row (the batched write failed or the
    /// page could not be batched).
    static PER_ROW_PAGES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Outcome of applying one page of node upserts — see [`apply_node_upserts_batched`].
pub struct PageApplyOutcome {
    /// Highest `sync_seq` in this page treated as caught-up (durably applied,
    /// skipped as stale/echo, or a no-op tombstone). `None` if the page carried no
    /// positive seq, or `halted` before any row.
    pub applied_up_to: Option<u64>,
    /// Rows counted as caught-up, for progress reporting.
    pub applied_count: usize,
    /// A row failed to apply — the caller must STOP and NOT advance the cursor past
    /// this page (the failed row + everything after it is re-pulled next reconnect),
    /// exactly as the old per-row loop broke on the first `apply_change` error.
    pub halted: bool,
    /// Ids in this page whose upsert the stale/LWW gate DECLINED: the local row
    /// kept its own content and does NOT hold the cloud row's.
    ///
    /// Carried out because the caller marks a whole page synced by `sync_seq`, and
    /// these rows are covered by that watermark without ever having been adopted.
    /// Recording them at the cloud version they just refused would make
    /// `last_synced_cloud_version` assert a descent this device never had — which
    /// the connect-heal sweep reads as permission to write over the cloud row. The
    /// own-echo skip is deliberately NOT listed: that row genuinely holds the cloud
    /// content, and marking it is what keeps steady-state reconnects from
    /// re-uploading the whole tenant.
    pub gate_declined: HashSet<String>,
    /// Ids of tombstones in this page whose removal the tenant's access check refused:
    /// the subtree is kept, the row counts as caught-up (the page goes on and the cursor
    /// may pass it), and the caller must remember each id
    /// ([`SyncStateManager::hold_tombstone`]) so every catch-up tries it again.
    pub held_tombstones: Vec<String>,
}

/// Highest positive `sync_seq` across a page (its caught-up watermark).
fn page_max_seq(page: &[RemoteApply]) -> Option<u64> {
    page.iter().filter_map(|c| c.sync_seq()).max()
}

/// A tombstone delete staged during partition: `(id, existing_version, snapshot)`
/// where `snapshot` is the non-empty superseded edit to journal before the delete.
type PendingDelete = (String, i64, DateTime<Utc>, Option<SupersededEdit>);

/// Locally-derived `title` for a synced node upsert, replicating the content-based
/// branch of core's `NodeService::compute_title` — exactly what the per-row
/// `create_node`/`update_node` produced. `title` is local-only (the tenant schema
/// carries no `title` column, so `SupabaseNode.title` is always `None`); the batched
/// path routes through `bulk_create`/`bulk_update`, which — unlike the single-row
/// methods — write `title` verbatim rather than deriving it, so we derive it here to
/// preserve title-based lookup.
///
/// Every BUILT-IN node schema defines `title_template: None`, so all synced core-type
/// nodes resolve their title from content; core's schema-`title_template` branch is
/// intentionally NOT replicated (a custom user schema defining one would get a
/// content-based title here — bounded, and not exercised by any built-in type or the
/// current corpus).
///
/// `is_create`: a create is always root — its `has_child` parent edge lands later in
/// the relationship sweep — so it needs no parent lookup; an update mirrors
/// `compute_title(node, None)` by checking the current local parent.
async fn derive_content_title(
    ns: &Arc<NodeService>,
    node_type: &str,
    id: &str,
    content: &str,
    is_create: bool,
) -> Option<String> {
    match node_type {
        "date" | "schema" => None,
        t if t == "task" || nodespace_sync::node_kinds::is_collection(t) => {
            Some(nodespace_core::utils::strip_markdown(content))
        }
        _ => {
            let is_root = is_create || ns.store().get_parent_id(id).await.ok().flatten().is_none();
            is_root.then(|| nodespace_core::utils::strip_markdown(content))
        }
    }
}

/// Per-row apply of a page (the correctness-preserving fallback for
/// [`apply_node_upserts_batched`], and the shape the reconnect node loop used
/// before batching). Applies each change via [`apply_change`] in `sync_seq` order,
/// advancing the caught-up watermark and stopping on the first failure.
async fn apply_page_per_row(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    page: &[RemoteApply],
) -> PageApplyOutcome {
    #[cfg(test)]
    PER_ROW_PAGES.with(|n| n.set(n.get() + 1));
    let mut applied_up_to: Option<u64> = None;
    let mut applied_count = 0usize;
    let mut halted = false;
    let mut gate_declined: HashSet<String> = HashSet::new();
    let mut held_tombstones: Vec<String> = Vec::new();
    for change in page {
        let seq = change.sync_seq();
        // `apply_change` takes an owned change; clone the boxed row (cheap relative to
        // the DB round-trip this fallback exists to avoid). `Ok(..)` matches the old
        // loop: durable and deferred both count as caught-up (node upserts never buffer).
        match apply_change(ns, pending_edges, order_cache, change.clone()).await {
            Ok(applied) => {
                // A node upsert the gate declined leaves the local row holding its
                // own content — the caller must not mark it synced (see
                // `PageApplyOutcome::gate_declined`).
                if !applied.converged && change.synced_node().is_some() {
                    gate_declined.insert(change.id().to_string());
                }
                // A tombstone the tenant refused to let this device remove: settled for
                // the cursor, remembered by the caller for a retry.
                if applied.held_tombstone {
                    held_tombstones.push(change.id().to_string());
                }
                if let Some(s) = seq {
                    applied_up_to = Some(applied_up_to.map_or(s, |p| p.max(s)));
                }
                applied_count += 1;
            }
            Err(()) => {
                halted = true;
                break;
            }
        }
    }
    PageApplyOutcome {
        applied_up_to,
        applied_count,
        halted,
        gate_declined,
        held_tombstones,
    }
}

/// Apply a page of node upserts transactionally instead of one autocommit write
/// per row.
///
/// The reconnect replay fetches `nodes` in `sync_seq` order and used to
/// `apply_change` them one at a time — a `get_node` read AND a
/// `create_node`/`update_node` write (each its own autocommit, so one fsync) PER
/// row. At ~10k that's fine (~95/s); at 100k+ the per-row fsync dominates. This
/// collapses a page into: one `get_nodes_by_ids` read, one `bulk_create`
/// transaction, and one `bulk_update` transaction — preserving the EXACT LWW/echo
/// gate ([`classify_cloud_upsert`]), conflict-journal snapshotting, tombstone
/// delete-wins, and mention reconciliation of the per-row path.
///
/// Contract:
/// - MUST be called inside the caller's `begin_batch_emit` guard (the reconnect
///   replay already holds one). `bulk_create`/`bulk_update` emit through the shared
///   batch state, so their events coalesce into the caller's single flush; this
///   function deliberately does NOT open its own guard (nesting is unsupported and
///   would drop the outer buffer). It therefore only calls batch primitives that do
///   NOT themselves open a guard (`bulk_create`, `bulk_update`, per-row
///   `delete_node`) — never `bulk_delete`/`bulk_create_hierarchy_trusted`.
/// - Any batch-write error (e.g. a live realtime insert raced the batched read and
///   the `bulk_create` INSERT hit a duplicate id) falls back to [`apply_page_per_row`]
///   for the WHOLE page. That path is idempotent (each row is read first: update when
///   held, create when absent, stale-echo skip), so re-applying rows a
///   rolled-back/committed transaction already touched is a no-op — no correctness is lost, only the fast path is skipped.
/// - `pending_edges`/`order_cache` serve the fallback and the drain: edges buffered
///   ahead of the nodes this page lands (by the live stream, or by an earlier cycle)
///   attach once the page has committed.
pub async fn apply_node_upserts_batched(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    page: &[RemoteApply],
) -> PageApplyOutcome {
    // The reconnect node replay only ever produces NodeUpserts; anything else takes
    // the safe per-row path for the whole page. So does a page carrying the settings
    // node, which `apply_change` skips.
    if page
        .iter()
        .any(|c| !matches!(c, RemoteApply::NodeUpsert { .. }) || c.touches_device_local_state())
    {
        return apply_page_per_row(ns, pending_edges, order_cache, page).await;
    }
    // So does a page carrying the extension's own scaffolding, which `apply_change`
    // skips.
    if page.iter().any(is_extension_local) {
        return apply_page_per_row(ns, pending_edges, order_cache, page).await;
    }
    // A page carrying an AI chat takes the per-row path, where `apply_change` settles
    // the chat without effect and applies the rest as usual (ADR-085 §3). So does a page
    // carrying the member's private collection, which `apply_change` leaves out.
    let gate = order_cache.lock().await.chat_gate.clone();
    if gate.allows_chats() {
        for c in page {
            if let RemoteApply::NodeUpsert { node } = c {
                gate.note_received_if_chat(&node.id, &node.node_type);
            }
        }
    }
    if page.iter().any(|c| is_private_collection_change(&gate, c)) {
        return apply_page_per_row(ns, pending_edges, order_cache, page).await;
    }
    if !gate.allows_chats()
        && page.iter().any(|c| {
            matches!(c, RemoteApply::NodeUpsert { node } if is_chat_family_type(&node.node_type))
        })
    {
        return apply_page_per_row(ns, pending_edges, order_cache, page).await;
    }
    // A row in a retired shape is set aside by the per-row path (see `apply_change`), never
    // written by the batch.
    if page.iter().any(|c| {
        matches!(c, RemoteApply::NodeUpsert { node }
            if !node.is_deleted
                && nodespace_sync::node_kinds::retired_shape(&node.node_type, &node.properties).is_some())
    }) {
        return apply_page_per_row(ns, pending_edges, order_cache, page).await;
    }

    // Definitions the rows carry are declared first. A page with a definition this device cannot
    // take over goes through the per-row path, which sets those rows aside.
    {
        let mut seen = HashMap::new();
        for c in page {
            if let RemoteApply::NodeUpsert { node } = c {
                if declare_cached(ns, node, &mut seen).await.is_some() {
                    return apply_page_per_row(ns, pending_edges, order_cache, page).await;
                }
            }
        }
    }

    // A tombstone in the page: a parked copy of that row must never be applied.
    unpark_applied(
        order_cache,
        page.iter().filter_map(|c| match c {
            RemoteApply::NodeUpsert { node } if node.is_deleted => {
                Some((node.id.as_str(), i64::MAX))
            }
            _ => None,
        }),
    )
    .await;

    // 1) One batched read of every id in the page (replaces N `get_node` calls).
    let ids: Vec<String> = page.iter().map(|c| c.id().to_string()).collect();
    let existing = match ns.store().get_nodes_by_ids(&ids).await {
        Ok(m) => m,
        Err(e) => {
            warn!(error = %e, "batched apply: get_nodes_by_ids failed — falling back to per-row");
            return apply_page_per_row(ns, pending_edges, order_cache, page).await;
        }
    };

    // A row that already exists locally under a chat is a chat descendant: the page
    // takes the per-row path for it too.
    if !gate.allows_chats() {
        for id in existing.keys() {
            if !gate.permits(Subject::Id(id)).await {
                return apply_page_per_row(ns, pending_edges, order_cache, page).await;
            }
        }
    }

    // Types in this page that carry a uniqueness-flagged field. Only rows of these
    // types can collide (ADR-065), so the read-only collision scan after the writes is confined to them rather than every row of
    // a large cold pull. Resolved once per distinct type here, not per row.
    let mut dup_types: HashSet<String> = HashSet::new();
    {
        let mut seen: HashSet<&str> = HashSet::new();
        for change in page {
            let RemoteApply::NodeUpsert { node } = change else {
                continue;
            };
            if node.is_deleted || !seen.insert(node.node_type.as_str()) {
                continue;
            }
            // Through the `extends` chain, so a subtype of a type that owns the
            // unique field is covered.
            if let Ok((fields, _, _)) = ns.resolve_field_owners(&node.node_type).await {
                if fields.iter().any(|f| {
                    f.unique.unwrap_or(false) || f.unique_case_insensitive.unwrap_or(false)
                }) {
                    dup_types.insert(node.node_type.clone());
                }
            }
        }
    }

    // What the device last synced of each existing row, for the gate's move-only case.
    let bases = synced_bases_of(
        order_cache,
        &ids.iter()
            .filter(|id| existing.contains_key(*id))
            .cloned()
            .collect::<Vec<_>>(),
    )
    .await;

    // 2) Partition in-memory using the SAME gate as the per-row path.
    let mut creates: Vec<nodespace_core::Node> = Vec::new();
    let mut updates: Vec<(String, NodeUpdate)> = Vec::new();
    // Written nodes of a uniqueness-flagged type, scanned for collisions once the
    // batched writes have committed and journaled (the per-row apply gets this from
    // core's `create_node` / `update_node`).
    let mut dup_targets: Vec<nodespace_core::Node> = Vec::new();
    // Superseded edits from a version-tie overwrite, journaled only AFTER
    // `bulk_update` succeeds (a fallback records its own — no double-write).
    let mut recovered_upserts: Vec<SupersededEdit> = Vec::new();
    let mut deletes: Vec<PendingDelete> = Vec::new();
    // (id, content) for nodes we actually wrote and that need mention reconciliation.
    let mut mention_targets: Vec<(String, String)> = Vec::new();
    // Rows the gate declined — reported so the caller's mark-synced pass skips them
    // (see `PageApplyOutcome::gate_declined`).
    let mut gate_declined: HashSet<String> = HashSet::new();

    // This device's pushed edits to the notes the page's tombstones delete (#793): a note
    // held exactly as synced has no edit of the person's to record, but the delete may
    // be taking text this device pushed.
    let tombstoned: Vec<String> = page
        .iter()
        .filter_map(|c| match c {
            RemoteApply::NodeUpsert { node }
                if node.is_deleted && existing.contains_key(&node.id) =>
            {
                Some(node.id.clone())
            }
            _ => None,
        })
        .collect();
    let pushed = pushed_edits_of(order_cache, &tombstoned).await;
    // The cloud's retained text for the notes whose pushed edit is to be saved by this
    // page (a note this device edited since is not: it gets the ordinary copy).
    let retained = {
        let due: Vec<String> = page
            .iter()
            .filter_map(|c| match c {
                RemoteApply::NodeUpsert { node } if node.is_deleted => {
                    let edit = pushed.get(&node.id)?;
                    let ex = existing.get(&node.id)?;
                    let held = bases.get(&node.id).is_some_and(|b| b.is_held_by(ex));
                    (held && pushed_edit_to_save(edit, Some(&Tombstone::of(node))))
                        .then(|| node.id.clone())
                }
                _ => None,
            })
            .collect();
        retained_text_of(order_cache, &due).await
    };

    for change in page {
        let RemoteApply::NodeUpsert { node } = change else {
            unreachable!("non-NodeUpsert filtered above");
        };
        let id = node.id.clone();
        if node.is_deleted {
            // Tombstone delete-wins: remove the local node if present (snapshot a
            // non-empty superseded edit first). Mirrors the per-row tombstone branch.
            if let Some(ex) = existing.get(&id) {
                // Only an edit the cloud has not seen is a loser: a row still held as
                // last synced is dropped without a record.
                let held_as_synced = bases.get(&id).is_some_and(|b| b.is_held_by(ex));
                let edited = has_user_data(&ex.content, &ex.properties) && !held_as_synced;
                let snap = if edited {
                    Some(superseded_local_edit(
                        ex,
                        ConflictCause::DeleteWins,
                        node.version,
                        node.modified_at,
                    ))
                } else {
                    // Held as synced: nothing of the person's own, unless this device
                    // pushed that text as an edit the deleter may not have seen.
                    pushed
                        .get(&id)
                        .filter(|edit| {
                            held_as_synced && pushed_edit_to_save(edit, Some(&Tombstone::of(node)))
                        })
                        .map(|edit| {
                            pushed_edit_copy(
                                edit,
                                retained.get(&id).map(String::as_str),
                                Some(node.version),
                                Some(node.modified_at),
                            )
                        })
                };
                deletes.push((id, ex.version, ex.created_at, snap));
            }
            continue;
        }
        let mut core = node.to_core_node();
        match existing.get(&id) {
            Some(ex) => {
                // A virtual (not stored) date row is "row absent" for the gate, so
                // the date page and any has_child onto it actually get written. A
                // stored date row is gated like any node. If core cannot say, fall
                // back to the per-row path, which fails closed.
                let is_virtual_date = if ex.node_type == "date" {
                    match ns.is_persisted(&id).await {
                        Ok(persisted) => !persisted,
                        Err(e) => {
                            warn!(node_id = %id, error = %e, "batched apply: could not tell a stored date row from a virtual one — falling back to per-row");
                            return apply_page_per_row(ns, pending_edges, order_cache, page).await;
                        }
                    }
                } else {
                    false
                };
                let gate = if is_virtual_date {
                    UpsertGate::Apply
                } else {
                    classify_cloud_upsert(
                        ex.version,
                        ex.modified_at,
                        core.version,
                        core.modified_at,
                    )
                };
                let gate_applies = gate == UpsertGate::Apply;
                match gate {
                    UpsertGate::Apply => {
                        // The cloud row is only the synced content with a newer
                        // version or time (a move): the edit made here stays.
                        if bases
                            .get(&id)
                            .is_some_and(|b| b.local_edit_survives(ex, &core))
                        {
                            gate_declined.insert(id);
                            continue;
                        }
                    }
                    // Our own echo — nothing to write, but the row still counts as
                    // caught-up (its seq is covered by page_max) AND genuinely holds
                    // this cloud version, so the caller may mark it synced.
                    UpsertGate::AlreadyConverged => continue,
                    // The local row kept its own content. Still caught-up for cursor
                    // purposes, but the caller must NOT mark it synced at a cloud
                    // version it declined to apply.
                    UpsertGate::LocalRetained => {
                        // Newer only by a move's bump (see `SyncedBase`): applies. So
                        // does the archive of a row at the version it was inserted.
                        if !bases.get(&id).is_some_and(|b| {
                            b.yields_to(ex, &core) || b.baseline_root_yields(ex, &core)
                        }) && !lifecycle_only_tie(ex, &core)
                        {
                            gate_declined.insert(id);
                            continue;
                        }
                    }
                }
                if !bases.get(&id).is_some_and(|b| b.is_held_by(ex))
                    && ex.version == core.version
                    && ex.content != core.content
                    && !local_row_unchanged_since_cloud(ex)
                {
                    recovered_upserts.push(superseded_local_edit(
                        ex,
                        ConflictCause::Occ,
                        core.version,
                        core.modified_at,
                    ));
                }
                // Re-derive the local-only title (content-based) as the single-row
                // update path does; `Some(..)` on the `Option<Option<String>>` field
                // sets it (a child re-derives to `None`, clearing a stale title).
                // Reconcile localOnly on the way in (ADR-061 §6/§7): drop foreign
                // localOnly, preserve this device's own values (see reconcile_for_pull).
                let chain_resolved = {
                    let nt = core.node_type.clone();
                    let chain = local_only_chain(ns, &nt).await;
                    nodespace_sync::local_only::reconcile_for_pull_with_chain(
                        &nt,
                        &mut core.properties,
                        Some(&ex.properties),
                        chain.as_ref(),
                    );
                    nodespace_sync::local_only::is_core_type(&nt) || chain.is_some()
                };
                // A newer cloud row carrying what the local row already holds writes
                // nothing (see `apply_node_upsert_inner`).
                if gate_applies && holds_cloud_content(ex, &core) {
                    continue;
                }
                let unset = unset_for_pull(
                    ex,
                    bases.get(&id),
                    &core,
                    &core.properties,
                    chain_resolved,
                    false,
                );
                let title =
                    derive_content_title(ns, &core.node_type, &id, &core.content, false).await;
                mention_targets.push((id.clone(), core.content.clone()));
                if dup_types.contains(&core.node_type) {
                    dup_targets.push(core.clone());
                }
                updates.push((
                    id,
                    NodeUpdate {
                        content: Some(core.content),
                        properties: Some(core.properties),
                        node_type: Some(core.node_type),
                        title: Some(title),
                        lifecycle_status: Some(core.lifecycle_status),
                        // A property the cloud row dropped leaves this device too.
                        unset_properties: unset,
                    },
                ));
            }
            None => {
                // Absent locally (a plain id, or a not-yet-persisted virtual date) →
                // create. A brand-new node has no prior mentions, so only content that
                // actually carries a marker needs mention creation (skips an N-read
                // `get_mentions` for the overwhelmingly common no-mention cold-pull row).
                if core.content.contains("nodespace://") {
                    mention_targets.push((id.clone(), core.content.clone()));
                }
                // `bulk_create` inserts `title` verbatim; derive it (a create is root)
                // so cold-pulled nodes stay title-searchable, matching `create_node`.
                let mut core = core;
                // No local node to preserve from; drop any foreign localOnly value.
                {
                    let nt = core.node_type.clone();
                    let chain = local_only_chain(ns, &nt).await;
                    nodespace_sync::local_only::reconcile_for_pull_with_chain(
                        &nt,
                        &mut core.properties,
                        None,
                        chain.as_ref(),
                    );
                }
                core.title =
                    derive_content_title(ns, &core.node_type, &id, &core.content, true).await;
                if dup_types.contains(&core.node_type) {
                    dup_targets.push(core.clone());
                }
                creates.push(core);
            }
        }
    }

    // 3) Execute the batched writes. On ANY error, discard the (unwritten) recovered
    //    snapshots and re-apply the whole page per-row (idempotent).
    let landed: HashSet<String> = creates
        .iter()
        .map(|n| n.id.clone())
        .chain(updates.iter().map(|(id, _)| id.clone()))
        .collect();
    if let Err(e) = ns.maintaining_system_fields(ns.bulk_create(creates)).await {
        warn!(error = %e, "batched apply: bulk_create failed — falling back to per-row");
        return apply_page_per_row(ns, pending_edges, order_cache, page).await;
    }
    if let Err(e) = ns.maintaining_system_fields(ns.bulk_update(updates)).await {
        warn!(error = %e, "batched apply: bulk_update failed — falling back to per-row");
        return apply_page_per_row(ns, pending_edges, order_cache, page).await;
    }

    // Every row of the page was settled (written, found already converged, or kept behind the
    // local row by the gate), exactly as `apply_change` settles one: an entry parked for it at
    // that version or an older one is released with its push hold, whichever way it went.
    unpark_applied(
        order_cache,
        page.iter().filter_map(|c| match c {
            RemoteApply::NodeUpsert { node } if !node.is_deleted => {
                Some((node.id.as_str(), node.version))
            }
            _ => None,
        }),
    )
    .await;

    // Node creates/updates persisted → record their recovered snapshots and reconcile
    // mentions (both correspond to writes that already committed).
    for edit in recovered_upserts {
        record_superseded_edit(edit);
    }
    for (id, content) in &mention_targets {
        reconcile_mentions_remembering(ns, order_cache, id, content).await;
    }
    resolve_pending_mentions(ns, order_cache, &landed).await;
    // An edge that reached this device ahead of one of these nodes (the live stream
    // delivers edges while the nodes come by the catch-up) waits in the buffer; the
    // per-row path attaches it when the node lands, so the batched path must too.
    drain_pending_edges_for(ns, pending_edges, order_cache, &landed).await;
    // Now that the writes have committed, journal any duplicate the page carried
    // (ADR-068), as `create_node` / `update_node` do for the per-row path.
    // Confined to rows of a uniqueness-flagged type; it never blocks or reverses a
    // committed write.
    let mut scan = CollisionScan::default();
    for core in &dup_targets {
        journal_unique_collisions(ns, core, &mut scan).await;
    }

    // 4) Tombstone deletes are rare (a fresh cold pull carries none). Apply per-row —
    //    `bulk_delete` opens its OWN `begin_batch_emit` and would nest inside the
    //    caller's guard; `delete_node` emits a single event through the shared guard.
    let mut halted = false;
    let mut held_tombstones: Vec<String> = Vec::new();
    for (id, version, created_at, snap) in deletes {
        // A local AI chat under the node leaves it first: the cascade must not take a
        // chat that exists only on this device (ADR-085 §3).
        if !move_chats_to_root(ns, &id).await {
            error!(node_id = %id, "batched apply: tombstone not applied — an AI chat in the subtree could not be moved out");
            halted = true;
            break;
        }
        let pushed_copy = snap
            .as_ref()
            .is_some_and(|edit| edit.cause == ConflictCause::PushedEditLost);
        let root_unjournaled = snap.is_some_and(|edit| !record_superseded_edit(edit));
        if pushed_copy && !root_unjournaled {
            mark_pushed_edits_saved(order_cache, std::slice::from_ref(&id)).await;
        }
        let journaled = if root_unjournaled {
            None
        } else {
            journal_subtree_until_stable(ns, order_cache, &id, ConflictCause::DeleteWins, true)
                .await
        };
        let Some((journaled, created)) = journaled else {
            error!(node_id = %id, "batched apply: tombstone not applied — the superseded edit could not be journaled");
            halted = true;
            break;
        };
        if !protect_held_tombstone(&id, &journaled) {
            error!(node_id = %id, "batched apply: tombstone not applied — the journal protection could not be persisted");
            halted = true;
            break;
        }
        let mut deleted = Vec::new();
        let outcome = super::reconnect::drop_journaled_subtree_reporting(
            ns,
            &id,
            &journaled,
            Some(&created),
            Some(version),
            Some(created_at),
            false,
            &mut deleted,
        )
        .await;
        forget_synced_of_removed(order_cache, &deleted).await;
        // The tenant refused the access check of a node in the subtree: its own answer,
        // not a fault. The removal is held (nothing is deleted that the tenant would not
        // let this device check) and the page goes on, so the tombstones and rows after
        // it apply and the cursor can pass it; the caller remembers the id for a retry.
        if outcome == super::reconnect::JournaledDrop::Denied {
            forget_pushed_edits_of_dropped(
                ns,
                order_cache,
                journaled.keys().cloned().chain([id.clone()]),
            )
            .await;
            hold_tombstone_protection(&id);
            warn!(node_id = %id, "batched apply: tombstone held — the tenant's access check refused a node in the subtree; the page goes on and the removal is retried at each catch-up");
            held_tombstones.push(id);
            continue;
        }
        if outcome != super::reconnect::JournaledDrop::Dropped {
            // Same as the per-row path: notes the part-way cascade did delete lose
            // their pushed-edit records now.
            forget_pushed_edits_of_dropped(
                ns,
                order_cache,
                journaled.keys().cloned().chain([id.clone()]),
            )
            .await;
            error!(node_id = %id, "batched apply: tombstone not applied — the subtree changed or a delete failed");
            halted = true;
            break;
        }
        release_tombstone(&id);
        forget_pushed_edits_of_dropped(
            ns,
            order_cache,
            journaled.keys().cloned().chain([id.clone()]),
        )
        .await;
    }

    // The workspace holds every row the gate declined: a seeded root a member's bind held
    // back whose own edit was kept is held no longer (see `release_held_roots`).
    release_held_roots(order_cache, gate_declined.iter()).await;
    PageApplyOutcome {
        applied_up_to: if halted { None } else { page_max_seq(page) },
        applied_count: page.len(),
        halted,
        gate_declined,
        held_tombstones,
    }
}

/// Release the seeded roots a member's bind held back (ADR-106) among `ids`, which the
/// workspace is known to hold: a pull that kept the local row (an edit of the person's)
/// lands nothing, so nothing else would clear the hold, and the kept edit would be
/// withheld from the push for good.
async fn release_held_roots<'a>(
    order_cache: &OrderCache,
    ids: impl IntoIterator<Item = &'a String>,
) {
    // The handle is cloned out and the cache lock dropped before the state is locked
    // (see `EdgeCache::durable_handle`).
    let durable = order_cache.lock().await.durable_handle();
    let Some(state) = durable else {
        return;
    };
    let mut state = state.lock().await;
    for id in ids {
        state.release_kept_root(id);
    }
}

#[cfg(test)]
mod tests {

    fn ok(p: &str, c: &str) -> (String, String) {
        (p.to_string(), c.to_string())
    }

    /// The session cache of sibling orders stays bounded however many edges pass
    /// through it: at most two generations are held.
    #[test]
    fn the_sibling_order_cache_stays_within_its_bound() {
        let mut m = OrderMap {
            cap: Some(10),
            ..Default::default()
        };
        for i in 0..1_000 {
            m.insert(ok("p", &format!("c{i}")), i as f64);
            assert!(m.len() <= 20, "grew to {} entries", m.len());
        }
        // The newest entries survive, the oldest are gone.
        assert_eq!(m.get(&ok("p", "c999")), Some(999.0));
        assert_eq!(m.get(&ok("p", "c0")), None);
    }

    /// An entry that is still read survives rotations that drop idle ones, and an
    /// overwritten entry never exists twice.
    #[test]
    fn a_sibling_order_that_is_read_stays_cached() {
        let mut m = OrderMap {
            cap: Some(4),
            ..Default::default()
        };
        m.insert(ok("p", "hot"), 1.0);
        m.insert(ok("p", "idle"), 2.0);
        for i in 0..40 {
            m.insert(ok("p", &format!("c{i}")), 10.0 + i as f64);
            assert_eq!(m.get(&ok("p", "hot")), Some(1.0), "hot lost after {i}");
        }
        assert_eq!(m.get(&ok("p", "idle")), None);
        // Overwriting an entry that sits in the older generation moves it, never
        // leaving a second copy behind.
        let key = m.older.keys().next().cloned().expect("older is not empty");
        let before = m.len();
        m.insert(key.clone(), 7.0);
        assert_eq!(m.len(), before);
        assert_eq!(m.get(&key), Some(7.0));
    }

    /// A buffered edge keeps the order it carried, so an eviction from the bounded cache
    /// while it waits for its node does not append it after its siblings.
    #[tokio::test]
    async fn a_buffered_edge_keeps_its_order_when_the_cache_forgot_it() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let (p, a, b) = (
            "00000000-0000-4000-8000-0000000a0011",
            "00000000-0000-4000-8000-0000000a0012",
            "00000000-0000-4000-8000-0000000a0013",
        );
        for id in [p, a, b] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                id.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.create_parent_edge(a, p, InsertPosition::End)
            .await
            .unwrap();
        // Only a's order is cached; b's was evicted while its edge was buffered.
        note_cloud_order(&oc, p, a, 2.0).await;
        pe.lock().await.push(PendingEdge::HasChild {
            child: b.into(),
            parent: p.into(),
            edge_at: None,
            order: Some(1.0),
            exact: false,
        });

        drain_pending_edges(&ns, &pe, &oc, b).await;

        let kids: Vec<String> = ns
            .get_children(p)
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(kids, vec![b.to_string(), a.to_string()]);
    }

    /// Parent `P` holds `[a, b]` here while the cloud orders `b` before `a`. Returns
    /// the local child order after the cloud edges arrive, `a` last, with `cap` as the
    /// size of one generation of the order cache.
    async fn children_after_reorder(cap: usize, evict_b_first: bool) -> Vec<String> {
        let (ns, _dir) = test_ns().await;
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        oc.lock().await.order.cap = Some(cap);
        let (p, a, b) = (
            "00000000-0000-4000-8000-0000000a0001",
            "00000000-0000-4000-8000-0000000a0002",
            "00000000-0000-4000-8000-0000000a0003",
        );
        for id in [p, a, b] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                id.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.create_parent_edge(a, p, InsertPosition::End)
            .await
            .unwrap();
        ns.create_parent_edge(b, p, InsertPosition::End)
            .await
            .unwrap();
        apply_has_child(&ns, &oc, p, b, Some(1.0), false)
            .await
            .unwrap();
        if evict_b_first {
            // Two more orders push b's out of both generations.
            note_cloud_order(&oc, "x", "1", 1.0).await;
            note_cloud_order(&oc, "x", "2", 1.0).await;
            note_cloud_order(&oc, "x", "3", 1.0).await;
            assert_eq!(oc.lock().await.order.get(&ok(p, b)), None);
        }
        apply_has_child(&ns, &oc, p, a, Some(2.0), false)
            .await
            .unwrap();
        ns.get_children(p)
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.id)
            .collect()
    }

    /// An order the cache no longer holds only costs a placement hint: the edge is
    /// left where it is, nothing errors or is lost, while a held order places it.
    #[tokio::test]
    async fn an_evicted_sibling_order_falls_back_to_leaving_the_edge_in_place() {
        let (a, b) = (
            "00000000-0000-4000-8000-0000000a0002".to_string(),
            "00000000-0000-4000-8000-0000000a0003".to_string(),
        );
        assert_eq!(
            children_after_reorder(100, false).await,
            vec![b.clone(), a.clone()]
        );
        assert_eq!(children_after_reorder(1, true).await, vec![a, b]);
    }
    use super::*;
    use chrono::DateTime;
    use nodespace_core::{Node, SqliteStore};
    use std::time::Duration;

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    /// Build a `DaemonApply` over a real local store + sync state, so the cursor
    /// bookkeeping below runs against the same code the daemon does.
    async fn daemon_apply(cursor: u64) -> (DaemonApply, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_test_fields(&ns).await;
        let mut state = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        state.set_sync_cursor(cursor);
        (
            DaemonApply {
                ns,
                sync_state: Arc::new(Mutex::new(state)),
                pending_edges: Arc::new(Mutex::new(PendingEdges::default())),
                order_cache: Arc::new(Mutex::new(EdgeCache::default())),
                gap_catch_up: Arc::new(Notify::new()),
            },
            dir,
        )
    }

    /// A live `nodes` upsert as Realtime would deliver it.
    fn live_upsert(id: &str, version: i64, sync_seq: i64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": "text", "content": "c", "properties": {},
                    "version": version, "sync_seq": sync_seq,
                }))
                .unwrap(),
            ),
        }
    }

    /// A live upsert for a note deleted here whose delete is still owed to the cloud
    /// does not recreate it; once the outbox no longer holds it (or the note exists
    /// again) the same row applies.
    #[tokio::test]
    async fn a_live_upsert_does_not_recreate_a_note_whose_delete_is_still_owed() {
        const ID: &str = "00000000-0000-4000-8000-000000b00091";
        let (apply, _dir) = daemon_apply(0).await;
        apply.sync_state.lock().await.mark_pending_delete(ID);
        apply.apply(live_upsert(ID, 2, 10)).await.unwrap();
        assert!(
            apply.ns.get_node(ID).await.unwrap().is_none(),
            "the owed delete wins"
        );
        apply.sync_state.lock().await.clear_pending_delete(ID);
        apply.apply(live_upsert(ID, 2, 11)).await.unwrap();
        assert!(
            apply.ns.get_node(ID).await.unwrap().is_some(),
            "nothing owed: the row applies"
        );
        // Re-created locally while a delete is still owed: the live row is not skipped.
        const ID2: &str = "00000000-0000-4000-8000-000000b00092";
        apply.sync_state.lock().await.mark_pending_delete(ID2);
        apply
            .ns
            .create_node(Node::new_with_id(
                ID2.into(),
                "text".into(),
                "again".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        assert!(
            !super::super::reconnect::local_delete_owed(
                &apply.ns,
                &apply.sync_state,
                &live_upsert(ID2, 5, 12)
            )
            .await
        );
    }

    /// REGRESSION: the exact data-loss path. The transport self-heals a drop /
    /// token rotation without the sync service exiting, so nothing replays the
    /// window — and the first change delivered AFTER it used to advance the cursor
    /// straight past everything committed inside it.
    ///
    /// Node X is edited on cloud at seq 100 while we are not subscribed; node Y at
    /// seq 101 is then delivered live. The cursor must stay at 99, leaving X above
    /// the `sync_seq > cursor` watermark for the catch-up replay to find — and the
    /// catch-up must have been asked for.
    #[tokio::test]
    async fn a_live_change_after_a_gap_leaves_the_missed_row_replayable() {
        let (apply, _dir) = daemon_apply(99).await;

        // The socket drops (or the channels are left for a rotation). Node X's edit
        // at seq 100 is committed on cloud during this window and never broadcast.
        apply.subscription_lost().await;

        // Re-subscribed: node Y's edit at seq 101 IS delivered, and applies.
        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000b00013", 1, 101))
            .await
            .unwrap();
        assert!(
            apply
                .ns
                .get_node("00000000-0000-4000-8000-000000b00013")
                .await
                .unwrap()
                .is_some(),
            "the live change still applies — only the watermark is held"
        );
        assert_eq!(
            apply.sync_state.lock().await.last_sync_cursor(),
            Some(99),
            "the cursor must NOT jump to 101 — that would strand X's seq 100 below it forever"
        );

        // And the catch-up that replays the window has been requested.
        apply.subscribed().await;
        tokio::time::timeout(Duration::from_secs(1), apply.gap_catch_up.notified())
            .await
            .expect("a restored subscription must request a gap catch-up");
    }

    /// The control: with the subscription continuously covering every table, a live
    /// change advances the cursor exactly as before. The hold is the gap's doing,
    /// not a blanket stall of live cursor progress.
    #[tokio::test]
    async fn a_live_change_without_a_gap_still_advances_the_cursor() {
        let (apply, _dir) = daemon_apply(99).await;

        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000b00013", 1, 101))
            .await
            .unwrap();
        assert_eq!(
            apply.sync_state.lock().await.last_sync_cursor(),
            Some(101),
            "an uninterrupted live stream advances the watermark"
        );
    }

    /// Once the catch-up has replayed and released the gap, live advances resume —
    /// the freeze is scoped to the unreplayed window, not to the rest of the session.
    #[tokio::test]
    async fn live_cursor_advance_resumes_after_the_gap_is_replayed() {
        let (apply, _dir) = daemon_apply(99).await;

        apply.subscription_lost().await;
        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000b00013", 1, 101))
            .await
            .unwrap();
        // Coverage is back — the half a snapshot replay cannot supply, and what makes
        // the release below sound.
        apply.subscribed().await;

        // Stand in for the catch-up cycle: it fetched the window (including X@100)
        // and releases exactly the freezes it entered under.
        {
            let mut st = apply.sync_state.lock().await;
            let freezes = st.capture_freezes();
            st.set_sync_cursor(101);
            assert!(st.release_freezes(freezes).gap_released);
        }

        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000c00000", 1, 102))
            .await
            .unwrap();
        assert_eq!(
            apply.sync_state.lock().await.last_sync_cursor(),
            Some(102),
            "post-replay live changes advance the watermark again"
        );
    }

    /// Make every local read and write on this store fail, standing in for the
    /// transient local-DB error a live apply can hit. The store's own connection is
    /// already open, so the files are clobbered underneath it — the next statement
    /// fails with "file is not a database". Returns the original bytes for
    /// [`repair_local_store`], so the SAME `DaemonApply` can go on to apply the next
    /// live change (which is the half of the scenario that strands the failed row).
    fn break_local_store(dir: &tempfile::TempDir) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        let mut saved = Vec::new();
        for name in ["db", "db-wal", "db-shm"] {
            let path = dir.path().join(name);
            if path.exists() {
                saved.push((path.clone(), std::fs::read(&path).unwrap()));
                std::fs::write(&path, b"not a database").unwrap();
            }
        }
        assert!(
            !saved.is_empty(),
            "the store must exist before it can break"
        );
        saved
    }

    /// Put back what [`break_local_store`] clobbered.
    fn repair_local_store(saved: Vec<(std::path::PathBuf, Vec<u8>)>) {
        for (path, bytes) in saved {
            std::fs::write(path, bytes).unwrap();
        }
    }

    /// REGRESSION: a live apply that FAILS must keep its row above the watermark.
    ///
    /// Not advancing the cursor on the failure itself is not enough. The NEXT live
    /// change applies fine and carries a HIGHER `sync_seq`, and its advance jumps the
    /// watermark straight past the failure — after which no `sync_seq > cursor`
    /// replay can fetch the failed row again. That node is stale for good, and a
    /// later local edit pushes the stale content over the peer's via the LWW rebase.
    ///
    /// No subscription interruption happens here, so the pull-gap freeze is not
    /// involved: this is the same permanent-unreachability shape reached by a
    /// different route.
    #[tokio::test]
    async fn a_failed_live_apply_leaves_its_row_replayable() {
        let (apply, dir) = daemon_apply(199).await;

        // Node A's edit at seq 200 is delivered live, and its apply fails.
        let saved = break_local_store(&dir);
        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000b00014", 1, 200))
            .await
            .unwrap();
        repair_local_store(saved);
        assert!(
            apply
                .ns
                .get_node("00000000-0000-4000-8000-000000b00014")
                .await
                .unwrap()
                .is_none(),
            "the failed apply wrote nothing — A exists only in the cloud"
        );
        assert_eq!(
            apply.sync_state.lock().await.failed_live_apply_floor(),
            Some(200),
            "the failure arms the floor at its own seq"
        );

        // Node B's edit at seq 202 is delivered next and applies fine.
        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000b00015", 1, 202))
            .await
            .unwrap();
        assert!(
            apply
                .ns
                .get_node("00000000-0000-4000-8000-000000b00015")
                .await
                .unwrap()
                .is_some(),
            "the later live change still applies — only the watermark is held"
        );
        assert_eq!(
            apply.sync_state.lock().await.last_sync_cursor(),
            Some(199),
            "the cursor must NOT jump to 202 — that would strand A's seq 200 below it forever"
        );

        // And the catch-up that replays A has been requested. Without it the hold has
        // no release on a socket that never drops: the cursor would stay clamped, and
        // A unreplayed, until the next resubscription — the hourly token rotation on a
        // stable connection.
        tokio::time::timeout(Duration::from_secs(1), apply.gap_catch_up.notified())
            .await
            .expect("a failed live apply must request a catch-up to replay it");
    }

    /// The hold is scoped to the unreplayed failure, not to the rest of the session:
    /// once a catch-up has replayed the failed row, live advances resume.
    #[tokio::test]
    async fn live_cursor_advance_resumes_after_the_failed_row_is_replayed() {
        let (apply, dir) = daemon_apply(199).await;

        let saved = break_local_store(&dir);
        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000b00014", 1, 200))
            .await
            .unwrap();
        repair_local_store(saved);
        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000b00015", 1, 202))
            .await
            .unwrap();

        // Stand in for the catch-up cycle: `sync_seq > 199` re-fetched A@200, it
        // applied this time, and the cycle releases exactly what it entered under.
        {
            let mut st = apply.sync_state.lock().await;
            let freezes = st.capture_freezes();
            st.set_sync_cursor(202);
            assert!(st.release_freezes(freezes).floor_cleared);
        }

        apply
            .apply(live_upsert("00000000-0000-4000-8000-000000c00010", 1, 203))
            .await
            .unwrap();
        assert_eq!(
            apply.sync_state.lock().await.last_sync_cursor(),
            Some(203),
            "post-replay live changes advance the watermark again"
        );
    }

    /// A `nodes` UPDATE as Realtime sends it for a row over its `max_record_bytes`: it
    /// drops every column longer than 64 bytes and reports `Error 413: Payload Too
    /// Large` in `errors`. For an edit of a long note `content` is missing and
    /// everything short is there. Decoded from the wire through `classify`.
    fn cut_live_change(
        id: &str,
        version: i64,
        sync_seq: i64,
    ) -> nodespace_sync::pull::realtime::PostgresChange {
        use nodespace_sync::pull::realtime::protocol::{classify, Inbound, PhxMessage};
        let raw = serde_json::json!({
            "topic": "realtime:tenant_demo:nodes", "event": "postgres_changes", "ref": null,
            "payload": { "ids": [1], "data": {
                "schema": "tenant_demo", "table": "nodes", "type": "UPDATE",
                "columns": [{ "name": "id", "type": "text" }, { "name": "content", "type": "text" }],
                "record": {
                    "id": id, "node_type": "text", "properties": {}, "version": version,
                    "sync_seq": sync_seq, "lifecycle_status": "active", "is_deleted": false,
                    "created_at": "2026-10-24T10:00:00.000000+00:00",
                    "modified_at": "2026-10-24T10:05:00.000000+00:00",
                },
                "old_record": { "id": id, "version": version - 1 },
                "commit_timestamp": "2026-10-24T10:05:00.000Z",
                "errors": ["Error 413: Payload Too Large"],
            }},
        })
        .to_string();
        let Inbound::Change(change) = classify(&PhxMessage::decode(&raw).unwrap()) else {
            panic!("a postgres_changes message is a change");
        };
        change
    }

    /// Run `changes` through the live apply loop into a sink sharing `apply`'s state,
    /// with `echo` as the loop's echo gate, until the loop has handled them all.
    async fn pull_live(
        apply: &DaemonApply,
        echo: Arc<nodespace_sync::echo::EchoGuard>,
        changes: Vec<nodespace_sync::pull::realtime::PostgresChange>,
    ) {
        use nodespace_sync::conflict::CloudTimeCache;
        use nodespace_sync::pull::realtime::PullEvent;
        use nodespace_sync::pull::supabase::SupabaseApplyLoop;
        use tokio_util::sync::CancellationToken;

        let sink = DaemonApply {
            ns: apply.ns.clone(),
            sync_state: apply.sync_state.clone(),
            pending_edges: apply.pending_edges.clone(),
            order_cache: apply.order_cache.clone(),
            gap_catch_up: apply.gap_catch_up.clone(),
        };
        let (tx, rx) = tokio::sync::mpsc::channel(changes.len().max(1));
        let run = tokio::spawn(
            SupabaseApplyLoop::new(
                rx,
                echo,
                Arc::new(CloudTimeCache::new()),
                sink,
                CancellationToken::new(),
            )
            .run(),
        );
        for change in changes {
            tx.send(PullEvent::Change(change)).await.unwrap();
        }
        drop(tx);
        run.await.unwrap();
    }

    /// The note `id` at version 1 with `text`, applied live at `sync_seq` 100.
    async fn seed_synced_note(apply: &DaemonApply, id: &str, text: &str) {
        apply
            .apply(RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": id, "node_type": "text", "content": text, "properties": {},
                        "version": 1, "sync_seq": 100,
                    }))
                    .unwrap(),
                ),
            })
            .await
            .unwrap();
        assert_eq!(apply.sync_state.lock().await.last_sync_cursor(), Some(100));
    }

    /// A row Realtime truncated is never applied: the local note keeps its text, and the
    /// row is held above the cursor for the catch-up to fetch whole. Decoding it with a
    /// defaulted `content` wrote an empty note over the local text, marked it synced and
    /// moved the cursor past it.
    #[tokio::test]
    async fn a_truncated_realtime_row_does_not_blank_the_local_note() {
        const ID: &str = "00000000-0000-4000-8000-000000b00858";
        const TEXT: &str = "the real text of a long note";
        let (apply, _dir) = daemon_apply(99).await;
        seed_synced_note(&apply, ID, TEXT).await;

        let echo = Arc::new(nodespace_sync::echo::EchoGuard::new());
        pull_live(&apply, echo, vec![cut_live_change(ID, 2, 101)]).await;

        let local = apply
            .ns
            .get_node(ID)
            .await
            .unwrap()
            .expect("the note is still here");
        assert_eq!(
            local.content, TEXT,
            "a truncated row must not blank the note"
        );
        let st = apply.sync_state.lock().await;
        assert_eq!(
            st.last_sync_cursor(),
            Some(100),
            "the cursor must stay below the row so a catch-up fetches it"
        );
        assert_eq!(
            st.failed_live_apply_floor(),
            Some(101),
            "the row is held for the catch-up"
        );
        drop(st);
        tokio::time::timeout(Duration::from_secs(1), apply.gap_catch_up.notified())
            .await
            .expect("a truncated row must request the catch-up that fetches it");
    }

    /// The cut echo of a long note this device just pushed is skipped like a whole echo:
    /// it holds nothing and starts no catch-up, so editing a long note does not run a
    /// catch-up per push. A cut row at another version is still held and fetched.
    #[tokio::test]
    async fn a_cut_echo_of_our_own_push_holds_nothing_but_a_peers_cut_row_is_held() {
        const ID: &str = "00000000-0000-4000-8000-000000b00859";
        const TEXT: &str = "a long note edited here";
        let (apply, _dir) = daemon_apply(99).await;
        seed_synced_note(&apply, ID, TEXT).await;
        let echo = Arc::new(nodespace_sync::echo::EchoGuard::new());
        // This device pushed v2 of the note.
        echo.record_cloud_write(ID, 2);

        pull_live(&apply, echo.clone(), vec![cut_live_change(ID, 2, 101)]).await;
        assert_eq!(
            apply.sync_state.lock().await.failed_live_apply_floor(),
            None,
            "our own cut echo holds nothing"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), apply.gap_catch_up.notified())
                .await
                .is_err(),
            "our own cut echo starts no catch-up"
        );

        // A peer's later edit, cut the same way, is held and fetched as before.
        pull_live(&apply, echo, vec![cut_live_change(ID, 3, 102)]).await;
        assert_eq!(
            apply.sync_state.lock().await.failed_live_apply_floor(),
            Some(102)
        );
        tokio::time::timeout(Duration::from_secs(1), apply.gap_catch_up.notified())
            .await
            .expect("a peer's cut row requests the catch-up that fetches it");
        assert_eq!(
            apply.ns.get_node(ID).await.unwrap().unwrap().content,
            TEXT,
            "nothing cut was applied"
        );
    }

    // ── Pull-apply version reporting ─────────────────────────────────────────

    /// Persist a local row at an exact version, standing in for a node this device
    /// created and has been editing.
    async fn seed_local(ns: &Arc<NodeService>, id: &str, content: &str, version: i64) {
        let mut node = Node::new_with_id(
            id.into(),
            "text".into(),
            content.into(),
            serde_json::json!({}),
        );
        node.version = version;
        ns.create_node(node).await.unwrap();
    }

    // ── The removal journal never saves text the cloud holds ────────────────────

    const PEER: &str = "00000000-0000-4000-8000-000000c00001";
    const PEER_TEXT: &str = "the peer's note, which the cloud holds";

    /// "Restart": a second state manager over the same files, as the next daemon
    /// start would load them. Nothing the first one only held in memory is there.
    fn restarted_state(dir: &tempfile::TempDir) -> Arc<Mutex<SyncStateManager>> {
        Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("sync_state.json")).unwrap(),
        ))
    }

    fn fresh_journal(dir: &tempfile::TempDir) -> Arc<ConflictJournal> {
        Arc::new(ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ))
    }

    async fn bind_now(apply: &DaemonApply) {
        tokio::time::sleep(Duration::from_millis(15)).await;
        apply
            .sync_state
            .lock()
            .await
            .set_bound_person_id("00000000-0000-4000-8000-000000c0ffee", "uid-me");
        // The bind record is saved when the bind finishes.
        apply.sync_state.lock().await.save().unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    /// Run the removal wipe on `state` and return what the journal holds.
    async fn wipe_and_read(
        apply: &DaemonApply,
        state: &Arc<Mutex<SyncStateManager>>,
        dir: &tempfile::TempDir,
    ) -> Vec<nodespace_sync::conflict_journal::UnsyncedNoteAtRemoval> {
        let journal = fresh_journal(dir);
        super::super::status::wipe_workspace_data(&apply.ns, state, &journal)
            .await
            .unwrap();
        journal.read_unsynced_notes()
    }

    /// A peer's note pulled after the bind, and the daemon dies before any state save:
    /// the removal check at the next start finds the row with no in-memory mark. The
    /// cloud holds that text, so it is wiped and NOT journaled.
    #[tokio::test]
    async fn a_note_pulled_after_the_bind_is_not_journaled_after_a_restart() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        apply
            .apply(upsert(PEER, 1, PEER_TEXT, "2026-06-16T10:05:00Z", 9))
            .await
            .unwrap();
        assert!(apply.ns.get_node(PEER).await.unwrap().is_some());

        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;

        assert!(
            saved.is_empty(),
            "the cloud's text was journaled: {saved:?}"
        );
        assert!(apply.ns.get_node(PEER).await.unwrap().is_none(), "wiped");
        assert!(!std::fs::read_to_string(dir.path().join("journal.jsonl"))
            .unwrap_or_default()
            .contains(PEER_TEXT));
    }

    /// The daemon dies between the local write of a pulled row and its mark: only the
    /// write-ahead flag is on disk. Still not journaled.
    #[tokio::test]
    async fn a_pulled_row_whose_apply_never_settled_is_not_journaled() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        seed_local(&apply.ns, PEER, PEER_TEXT, 1).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.note_incoming(&[(
                PEER.to_string(),
                upsert_active(PEER, 1, PEER_TEXT, "2026-06-16T10:05:00Z", 9).synced_content(),
            )]);
            st.flush_node_marks().unwrap();
        }

        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;

        assert!(saved.is_empty(), "{saved:?}");
        assert!(apply.ns.get_node(PEER).await.unwrap().is_none());
    }

    /// The flag stands for the row that was coming, not for whatever the note holds
    /// later: a pull wrote the peer's text and stopped before settling, then the person
    /// edited the note here. That edit is theirs and is saved.
    #[tokio::test]
    async fn an_edit_made_after_an_unsettled_pull_is_journaled() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        const MINE: &str = "00000000-0000-4000-8000-000000c0000b";
        seed_local(&apply.ns, MINE, "my note", 1).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(MINE, 1);
            st.confirm_local(MINE, 1);
            st.note_incoming(&[(
                MINE.to_string(),
                upsert_active(MINE, 2, PEER_TEXT, "2026-06-16T10:05:00Z", 9).synced_content(),
            )]);
            st.flush_node_marks().unwrap();
        }
        // The pull's write lands, the settle never runs; then the person edits.
        for (version, content) in [(1, PEER_TEXT), (2, "my edit after the pull")] {
            apply
                .ns
                .update_node(
                    MINE,
                    version,
                    nodespace_core::NodeUpdate {
                        content: Some(content.into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }

        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;

        assert!(
            saved.iter().any(|n| n.content == "my edit after the pull"),
            "the person's edit escaped the journal: {saved:?}"
        );
        assert!(!saved.iter().any(|n| n.content == PEER_TEXT), "{saved:?}");
    }

    /// #735: a pull that lands a row one version above the cloud's (a version tie the
    /// cloud won) leaves the untouched local copy at the number the cloud's NEXT edit
    /// arrives at. That edit looks like a concurrent one on a version tie, but the
    /// local text is the cloud's own previous text, not something the person typed:
    /// nothing is set aside.
    #[tokio::test]
    async fn the_next_cloud_edit_after_a_tie_won_pull_does_not_journal_the_cloud_text() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        let journal = fresh_journal(&dir);
        // A pull landed the cloud's v1 text one version above it (a tie the cloud won):
        // local v2, marked synced at 1, confirmed matching the cloud at local v2.
        seed_local(&apply.ns, PEER, "the cloud text", 2).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(PEER, 1);
            st.confirm_local(PEER, 2);
        }
        let state = apply.sync_state.clone();
        with_task_journal(journal.clone(), async {
            with_task_sync_state(state, async {
                // The cloud's next edit arrives as v2: a tie with the untouched local row.
                apply
                    .apply(upsert(
                        PEER,
                        2,
                        "the cloud edited",
                        "2099-01-02T00:00:00Z",
                        10,
                    ))
                    .await
                    .unwrap();
            })
            .await
        })
        .await;
        let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
        assert_eq!(row.content, "the cloud edited");
        assert!(
            journal.read_all().is_empty(),
            "the local text was the cloud's own, so there is nothing to set aside: {:?}",
            journal.read_all()
        );
    }

    /// The batched catch-up apply reads the same tie as the per-row path: the local row
    /// is the cloud's own previous text (confirmed at its version) although the synced
    /// base is missing, so nothing is set aside.
    #[tokio::test]
    async fn the_batched_apply_after_a_tie_won_pull_does_not_journal_the_cloud_text() {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        bind_now(&apply).await;
        let journal = fresh_journal(&dir);
        // Confirmed at the local version, no synced content recorded (base missing).
        seed_local(&apply.ns, PEER, "the cloud text", 2).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(PEER, 1);
            st.confirm_local(PEER, 2);
        }
        let state = apply.sync_state.clone();
        let page = vec![upsert_active(
            PEER,
            2,
            "the cloud edited",
            "2099-01-02T00:00:00Z",
            10,
        )];
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let out = with_task_journal(journal.clone(), async {
            with_task_sync_state(state, async {
                apply_node_upserts_batched(&apply.ns, &pe, &apply.order_cache, &page).await
            })
            .await
        })
        .await;
        assert!(!out.halted);
        let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
        assert_eq!(row.content, "the cloud edited");
        assert!(
            journal.read_all().is_empty(),
            "the local text was the cloud's own: {:?}",
            journal.read_all()
        );
    }

    /// An archived root reaches a device that is online in two events at ONE version:
    /// the insert (active) and the update that sets the state. The row is what the cloud
    /// last held, so the second event applies although it ties the local version.
    #[tokio::test]
    async fn the_archived_state_set_at_the_inserted_version_reaches_the_device() {
        let (apply, _dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        seed_local(&apply.ns, PEER, "archived doc", 1).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(PEER, 1);
            st.confirm_local(PEER, 1);
        }
        let state = apply.sync_state.clone();
        with_task_sync_state(state, async {
            // an older stamp than the local row's, so the tie is one the local row wins
            apply
                .apply(upsert_archived(
                    PEER,
                    1,
                    "archived doc",
                    "2000-01-01T00:00:00Z",
                    10,
                ))
                .await
                .unwrap();
        })
        .await;
        let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
        assert_eq!(row.lifecycle_status, "archived");
    }

    /// The catch-up (batched) apply reads the archive-at-the-inserted-version tie like
    /// the per-row path: it applies for a row the cloud last held, and does not for
    /// text typed here or for a row that is not confirmed.
    #[tokio::test]
    async fn the_batched_apply_lands_the_archived_state_set_at_the_inserted_version() {
        for (confirmed, local_text, cloud_text, archived) in [
            (true, "archived doc", "archived doc", true),
            (true, "typed here", "the cloud text", false),
            (false, "archived doc", "archived doc", false),
        ] {
            let (apply, _dir) = daemon_apply(0).await;
            bind_now(&apply).await;
            seed_local(&apply.ns, PEER, local_text, 1).await;
            if confirmed {
                let mut st = apply.sync_state.lock().await;
                st.mark_synced(PEER, 1);
                st.confirm_local(PEER, 1);
            }
            let state = apply.sync_state.clone();
            let page = vec![upsert_archived(
                PEER,
                1,
                cloud_text,
                "2000-01-01T00:00:00Z",
                10,
            )];
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let out = with_task_sync_state(state, async {
                apply_node_upserts_batched(&apply.ns, &pe, &apply.order_cache, &page).await
            })
            .await;
            assert!(!out.halted);
            let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
            assert_eq!(
                row.lifecycle_status == "archived",
                archived,
                "confirmed={confirmed} local={local_text:?}: {}",
                row.lifecycle_status
            );
            if !archived {
                assert_eq!(row.content, local_text);
            }
        }
    }

    /// The same tie with text typed here since the last sync is not overwritten.
    #[tokio::test]
    async fn the_archived_state_at_a_tied_version_does_not_replace_text_typed_here() {
        let (apply, _dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        seed_local(&apply.ns, PEER, "typed here", 1).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(PEER, 1);
            st.confirm_local(PEER, 1);
        }
        let state = apply.sync_state.clone();
        with_task_sync_state(state, async {
            apply
                .apply(upsert_archived(
                    PEER,
                    1,
                    "the cloud text",
                    "2000-01-01T00:00:00Z",
                    10,
                ))
                .await
                .unwrap();
        })
        .await;
        let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
        assert_eq!(row.content, "typed here");
        assert_eq!(row.lifecycle_status, "active");
    }

    /// The tie exception needs the row to be what the cloud last held: a row edited
    /// here (unconfirmed) keeps its state even when the text still reads the same.
    #[tokio::test]
    async fn the_archived_state_at_a_tied_version_waits_for_a_row_not_yet_confirmed() {
        let (apply, _dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        seed_local(&apply.ns, PEER, "archived doc", 1).await;
        // never marked or confirmed: nothing says the row holds what the cloud held
        let state = apply.sync_state.clone();
        with_task_sync_state(state, async {
            apply
                .apply(upsert_archived(
                    PEER,
                    1,
                    "archived doc",
                    "2000-01-01T00:00:00Z",
                    10,
                ))
                .await
                .unwrap();
        })
        .await;
        let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
        assert_eq!(row.lifecycle_status, "active");
    }

    /// A late copy of the insert (active) over a row that already holds the archived
    /// state at the same version is a stale re-delivery, not an un-archive.
    #[tokio::test]
    async fn a_late_active_copy_does_not_unarchive_the_row() {
        let (apply, _dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        seed_local(&apply.ns, PEER, "archived doc", 1).await;
        apply
            .ns
            .update_node(
                PEER,
                1,
                NodeUpdate {
                    lifecycle_status: Some("archived".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let v = apply.ns.get_node(PEER).await.unwrap().unwrap().version;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(PEER, v as u64);
            st.confirm_local(PEER, v as u64);
        }
        let state = apply.sync_state.clone();
        with_task_sync_state(state, async {
            apply
                .apply(upsert(PEER, v, "archived doc", "2000-01-01T00:00:00Z", 10))
                .await
                .unwrap();
        })
        .await;
        let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
        assert_eq!(row.lifecycle_status, "archived");
    }

    /// The other side of the same tie: text the person typed here since the row last
    /// matched the cloud IS set aside when the cloud's edit wins.
    #[tokio::test]
    async fn a_local_edit_on_a_version_tie_is_still_journaled() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        let journal = fresh_journal(&dir);
        seed_local(&apply.ns, PEER, "synced text", 1).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(PEER, 1);
            st.confirm_local(PEER, 1);
        }
        // The person edits here: local v2, never pushed.
        let v = apply.ns.get_node(PEER).await.unwrap().unwrap().version;
        apply
            .ns
            .update_node(
                PEER,
                v,
                NodeUpdate {
                    content: Some("typed offline".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let state = apply.sync_state.clone();
        with_task_journal(journal.clone(), async {
            with_task_sync_state(state, async {
                apply
                    .apply(upsert(
                        PEER,
                        2,
                        "the cloud edited",
                        "2099-01-02T00:00:00Z",
                        10,
                    ))
                    .await
                    .unwrap();
            })
            .await
        })
        .await;
        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].losing_content.as_deref(), Some("typed offline"));
    }

    /// A version tie the cloud won: the local row lands one above the sweep mark until
    /// the next push sweep. A removal in that window must not read the cloud's own text
    /// as a local edit.
    #[tokio::test]
    async fn a_version_tie_the_cloud_won_is_not_journaled_before_the_next_sweep() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        seed_local(&apply.ns, PEER, "my older text", 1).await;
        apply.sync_state.lock().await.mark_synced(PEER, 1); // in step at v1
                                                            // The cloud edited the same version later (a tie it wins on modified_at).
        apply
            .apply(upsert(PEER, 1, PEER_TEXT, "2099-01-01T00:00:00Z", 9))
            .await
            .unwrap();
        let row = apply.ns.get_node(PEER).await.unwrap().unwrap();
        assert_eq!((row.version, row.content.as_str()), (2, PEER_TEXT));
        {
            let st = apply.sync_state.lock().await;
            let n = st.get_node_state(PEER).unwrap();
            assert_eq!(n.last_synced_cloud_version, 1, "the sweep mark stays below");
            assert_eq!(
                n.confirmed_local_version, 2,
                "the landed version is recorded"
            );
        }

        // Both with the live state and after a restart.
        let saved = wipe_and_read(&apply, &apply.sync_state.clone(), &dir).await;
        assert!(saved.is_empty(), "{saved:?}");

        let (apply2, dir2) = daemon_apply(0).await;
        bind_now(&apply2).await;
        seed_local(&apply2.ns, PEER, "my older text", 1).await;
        apply2.sync_state.lock().await.mark_synced(PEER, 1);
        apply2
            .apply(upsert(PEER, 1, PEER_TEXT, "2099-01-01T00:00:00Z", 9))
            .await
            .unwrap();
        let state = restarted_state(&dir2);
        let saved = wipe_and_read(&apply2, &state, &dir2).await;
        assert!(saved.is_empty(), "after a restart: {saved:?}");
    }

    /// The positive cases, after a restart: a note this person wrote offline (never
    /// acknowledged) IS journaled, and so is an edit made after a pull landed.
    #[tokio::test]
    async fn an_offline_note_and_an_edit_after_a_pull_are_journaled_after_a_restart() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        apply
            .apply(upsert(PEER, 1, PEER_TEXT, "2026-06-16T10:05:00Z", 9))
            .await
            .unwrap();
        // Edited here after the pull landed.
        let v = apply.ns.get_node(PEER).await.unwrap().unwrap().version;
        apply
            .ns
            .update_node(
                PEER,
                v,
                nodespace_core::NodeUpdate {
                    content: Some("typed here after the pull".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // Written offline, never sent.
        const MINE: &str = "00000000-0000-4000-8000-000000c00002";
        seed_local(
            &apply.ns,
            MINE,
            "written offline, the cloud never got it",
            1,
        )
        .await;

        let state = restarted_state(&dir);
        let mut saved = wipe_and_read(&apply, &state, &dir).await;
        saved.sort_by(|a, b| a.node_id.cmp(&b.node_id));

        assert_eq!(saved.len(), 2, "{saved:?}");
        assert_eq!(saved[0].node_id, PEER);
        assert_eq!(saved[0].content, "typed here after the pull");
        assert_eq!(saved[1].node_id, MINE);
        assert_eq!(saved[1].content, "written offline, the cloud never got it");
        let raw = std::fs::read_to_string(dir.path().join("journal.jsonl")).unwrap();
        assert!(!raw.contains(PEER_TEXT), "the cloud's text leaked: {raw}");
    }

    /// REVIEW REPRO (A): the membership reconcile's gained-collection replay writes a
    /// peer's cloud row through `apply_change` with no write-ahead flag and no sync
    /// mark (reconnect.rs gained loop). The row's created_at is the cloud's (after
    /// this device's bind), so the wipe calls it CreatedWhileBoundNeverSynced and the
    /// saver, finding no state at all, journals the peer's text.
    #[tokio::test]
    async fn journal_gained_collection_replay_row_is_not_journaled() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        // Exactly what the gained loop does per row.
        assert!(
            super::super::reconnect::apply_gained_row(
                &apply.ns,
                &apply.sync_state,
                &pe,
                &oc,
                &upsert(PEER, 3, PEER_TEXT, "2026-06-16T10:05:00Z", 9),
            )
            .await
        );
        assert!(apply.ns.get_node(PEER).await.unwrap().is_some());

        let saved = wipe_and_read(&apply, &apply.sync_state.clone(), &dir).await;
        assert!(
            saved.is_empty(),
            "the peer's cloud text was journaled: {saved:?}"
        );
    }

    /// REVIEW REPRO (B): a live pull apply that FAILS returns before `settle_incoming`,
    /// leaving `incoming_from_cloud` durably set. A push ack (`mark_synced`) does not
    /// clear it either. Every later unsynced edit the person makes to that note is
    /// then skipped by the saver ("incoming") and wiped without a record.
    #[tokio::test]
    async fn journal_stale_incoming_flag_lets_an_unsynced_edit_escape() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        const MINE: &str = "00000000-0000-4000-8000-000000c00003";
        seed_local(&apply.ns, MINE, "my note, pushed", 1).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(MINE, 1); // pushed and acknowledged at v1
            st.confirm_local(MINE, 1);
            st.flush_node_marks().unwrap();
        }
        // A peer's edit to the note arrives live and its local apply fails.
        let saved_db = break_local_store(&dir);
        apply
            .apply(upsert(MINE, 2, PEER_TEXT, "2026-06-16T10:05:00Z", 9))
            .await
            .unwrap();
        repair_local_store(saved_db);
        assert!(
            !apply
                .sync_state
                .lock()
                .await
                .get_node_state(MINE)
                .unwrap()
                .incoming_from_cloud,
            "a failed apply must settle its write-ahead flag at once"
        );
        assert_eq!(
            apply.ns.get_node(MINE).await.unwrap().unwrap().content,
            "my note, pushed",
            "the failed apply wrote nothing"
        );
        // The person keeps editing; one edit is acknowledged, the next never is.
        let v = apply.ns.get_node(MINE).await.unwrap().unwrap().version;
        let n = apply
            .ns
            .update_node(
                MINE,
                v,
                nodespace_core::NodeUpdate {
                    content: Some("second edit, pushed".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(MINE, n.version as u64);
            st.confirm_local(MINE, n.version as u64);
            st.flush_node_marks().unwrap();
        }
        apply
            .ns
            .update_node(
                MINE,
                n.version,
                nodespace_core::NodeUpdate {
                    content: Some("third edit, the cloud never got it".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(
            !apply
                .sync_state
                .lock()
                .await
                .get_node_state(MINE)
                .unwrap()
                .incoming_from_cloud,
            "the failed apply left the write-ahead flag set"
        );

        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;
        assert!(
            saved
                .iter()
                .any(|n| n.content == "third edit, the cloud never got it"),
            "the unsynced edit escaped the journal: {saved:?}"
        );
    }

    fn upsert_created(id: &str, content: &str, created_at: &str) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": "text", "properties": {}, "content": content,
                    "version": 3, "modified_at": created_at, "created_at": created_at,
                    "sync_seq": 9,
                }))
                .unwrap(),
            ),
        }
    }

    async fn rv2_gain(apply: &DaemonApply, change: RemoteApply) {
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        assert!(
            super::super::reconnect::apply_gained_row(
                &apply.ns,
                &apply.sync_state,
                &pe,
                &oc,
                &change
            )
            .await
        );
    }

    /// RV2-1: a gained peer note the cloud created BEFORE this device bound is kept
    /// on the device after the removal (no sweep mark => NotWorkspaceData).
    #[tokio::test]
    async fn journal_gained_row_created_before_bind_is_wiped() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        rv2_gain(
            &apply,
            upsert_created(PEER, PEER_TEXT, "2020-01-01T00:00:00Z"),
        )
        .await;
        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;
        assert!(saved.is_empty(), "{saved:?}");
        assert!(
            apply.ns.get_node(PEER).await.unwrap().is_none(),
            "the peer's cloud note survived the removal wipe"
        );
    }

    /// RV2-2: a gained note (created after the bind) edited here and never pushed:
    /// confirmed > 0 with no sweep mark, so the CreatedWhileBound branch drops it.
    #[tokio::test]
    async fn journal_edit_to_a_gained_row_is_journaled() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        let after_bind = (Utc::now() + chrono::Duration::seconds(1)).to_rfc3339();
        rv2_gain(&apply, upsert_created(PEER, PEER_TEXT, &after_bind)).await;
        let v = apply.ns.get_node(PEER).await.unwrap().unwrap().version;
        apply
            .ns
            .update_node(
                PEER,
                v,
                nodespace_core::NodeUpdate {
                    content: Some("my edit, never pushed".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;
        assert!(
            saved.iter().any(|n| n.content == "my edit, never pushed"),
            "the unsynced edit escaped: {saved:?}"
        );
    }

    /// RV2-4: confirmed is monotonic and never forgotten when the local row goes. A note
    /// confirmed at local v6 (offline edits rebased to cloud v2), dropped on lost access
    /// and re-created by a regain at cloud v2: the person's next edit (v3) reads as
    /// cloud-held.
    #[tokio::test]
    async fn journal_edit_after_a_drop_and_recreate_at_a_lower_version_is_journaled() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        let after_bind = (Utc::now() + chrono::Duration::seconds(1)).to_rfc3339();
        seed_local(&apply.ns, PEER, "v1", 1).await;
        for i in 2..=6 {
            apply
                .ns
                .update_node(
                    PEER,
                    i - 1,
                    nodespace_core::NodeUpdate {
                        content: Some(format!("offline v{i}")),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(PEER, 2); // sweep rebase: cloud v2
            st.confirm_local(PEER, 6); // local snapshot v6
            st.flush_node_marks().unwrap();
        }
        apply.ns.delete_node_unchecked(PEER).await.unwrap(); // lost access
        rv2_gain(&apply, upsert_created(PEER, "cloud v3 text", &after_bind)).await; // regained
        let v = apply.ns.get_node(PEER).await.unwrap().unwrap().version;
        apply
            .ns
            .update_node(
                PEER,
                v,
                nodespace_core::NodeUpdate {
                    content: Some("edited after the regain".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        eprintln!("rv2-4 local version after edit = {}", v + 1);
        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;
        assert!(
            saved.iter().any(|n| n.content == "edited after the regain"),
            "the unsynced edit escaped: {saved:?}"
        );
    }

    /// RV2-3: a push ack for an older snapshot lands between a pull's write-ahead flag
    /// and its write; the daemon dies before the mark. confirm_local cleared the flag,
    /// so the peer's text reads as this person's edit.
    #[tokio::test]
    async fn journal_push_ack_mid_pull_then_crash_does_not_journal_cloud_text() {
        let (apply, dir) = daemon_apply(0).await;
        bind_now(&apply).await;
        const MINE: &str = "00000000-0000-4000-8000-000000c00009";
        seed_local(&apply.ns, MINE, "my note", 1).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(MINE, 1);
            st.confirm_local(MINE, 1);
            // the pull starts: write-ahead flag
            st.note_incoming(&[(
                MINE.to_string(),
                upsert_active(MINE, 2, PEER_TEXT, "2026-06-16T10:05:00Z", 9).synced_content(),
            )]);
            st.flush_node_marks().unwrap();
            // the older push ack arrives (record_pushed)
            st.confirm_local(MINE, 1);
            st.flush_node_marks().unwrap();
        }
        // the pull writes the peer's text, then the daemon dies before the mark
        apply
            .ns
            .update_node(
                MINE,
                1,
                nodespace_core::NodeUpdate {
                    content: Some(PEER_TEXT.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let state = restarted_state(&dir);
        let saved = wipe_and_read(&apply, &state, &dir).await;
        assert!(
            !saved.iter().any(|n| n.content == PEER_TEXT),
            "the cloud's text was journaled: {saved:?}"
        );
    }

    /// A pull-apply reports the version the LOCAL row landed at, and marks the sweep
    /// in that same space — never the cloud version the change carried.
    ///
    /// A sender that coalesced two keystrokes into one push moves cloud `1 → 3` in a
    /// single write. The receiver applies that as ONE local update, so its row lands
    /// at `2`. Reporting `3` would arm the push path's local-echo cache with a
    /// version this user's own next edit walks onto, and marking the sweep at `3`
    /// hides every later local edit from `find_unsynced_nodes` (`local 3 > synced 3`
    /// is false) — between them, the next edit is dropped and never re-pushed.
    #[tokio::test]
    async fn apply_reports_landed_local_version_not_cloud_version() {
        let (apply, _dir) = daemon_apply(0).await;
        seed_local(
            &apply.ns,
            "00000000-0000-4000-8000-000000b00004",
            "typed here",
            1,
        )
        .await;

        let landed = apply
            .apply(upsert(
                "00000000-0000-4000-8000-000000b00004",
                3,
                "from the other device",
                "2026-06-16T10:05:00Z",
                9,
            ))
            .await
            .unwrap();

        assert_eq!(
            apply
                .ns
                .get_node("00000000-0000-4000-8000-000000b00004")
                .await
                .unwrap()
                .unwrap()
                .version,
            2,
            "the store bumps the row to existing.version + 1, not to the cloud version"
        );
        assert_eq!(
            landed,
            Some(2),
            "the echo key must be the version the local row actually landed at"
        );
        let st = apply.sync_state.lock().await;
        assert_eq!(
            st.get_node_state("00000000-0000-4000-8000-000000b00004")
                .unwrap()
                .last_synced_cloud_version,
            2,
            "the sweep mark lives in local version space too"
        );
        // The user's next edit takes the row to 3 — the cloud version. The sweep must
        // still see it as unsynced, or a push that fails once is never retried.
        let local = HashMap::from([("00000000-0000-4000-8000-000000b00004".to_string(), 3u64)]);
        assert_eq!(
            st.find_unsynced_nodes(&local),
            vec!["00000000-0000-4000-8000-000000b00004".to_string()]
        );
    }

    /// An upsert the stale/LWW gate skips wrote nothing, so it must report no echo
    /// key at all: the local row's version belongs to an unpushed user edit, and
    /// arming the cache with it would suppress that edit's push. The sweep mark must
    /// likewise stay at what the cloud actually holds, leaving the edit visible.
    #[tokio::test]
    async fn apply_reports_nothing_when_the_stale_gate_skips() {
        let (apply, _dir) = daemon_apply(0).await;
        // Local is strictly ahead of cloud: an edit made here that hasn't pushed yet.
        seed_local(
            &apply.ns,
            "00000000-0000-4000-8000-000000b00004",
            "my unpushed edit",
            5,
        )
        .await;

        let landed = apply
            .apply(upsert(
                "00000000-0000-4000-8000-000000b00004",
                3,
                "stale cloud row",
                "2026-06-16T10:00:00Z",
                9,
            ))
            .await
            .unwrap();

        assert_eq!(
            landed, None,
            "nothing was written, so nothing may be echoed"
        );
        assert_eq!(
            apply
                .ns
                .get_node("00000000-0000-4000-8000-000000b00004")
                .await
                .unwrap()
                .unwrap()
                .content,
            "my unpushed edit",
            "the stale cloud row must not overwrite the newer local edit"
        );
        let st = apply.sync_state.lock().await;
        let local = HashMap::from([("00000000-0000-4000-8000-000000b00004".to_string(), 5u64)]);
        assert_eq!(
            st.find_unsynced_nodes(&local),
            vec!["00000000-0000-4000-8000-000000b00004".to_string()],
            "the unpushed local edit stays visible to the connect-heal sweep"
        );
    }

    /// The gate's three-way classification. The two skip states are what keeps
    /// `last_synced_cloud_version` honest: only `AlreadyConverged` describes a
    /// local row that holds the cloud content, so only it may be recorded synced
    /// at that cloud version.
    #[test]
    fn classify_cloud_upsert_separates_the_two_skips() {
        let older = ts("2026-06-16T10:00:00+00:00");
        let newer = ts("2026-06-16T10:05:00+00:00");
        // Local strictly ahead in version ⇒ stale re-delivery; the local row keeps
        // its own (unpushed) content, so this must NOT count as converged.
        assert_eq!(
            classify_cloud_upsert(3, newer, 2, older),
            UpsertGate::LocalRetained
        );
        // Local behind ⇒ apply (normal catch-up).
        assert_eq!(classify_cloud_upsert(1, newer, 2, older), UpsertGate::Apply);
        // Version TIE, cloud strictly newer ⇒ APPLY — the offline-reconnect fix
        // (old `>=` gate skipped this and stranded the loser forever).
        assert_eq!(classify_cloud_upsert(2, older, 2, newer), UpsertGate::Apply);
        // Version TIE, local strictly newer ⇒ skip, and the local row keeps its own
        // content (push-side LWW defends/rebases it). Not converged.
        assert_eq!(
            classify_cloud_upsert(2, newer, 2, older),
            UpsertGate::LocalRetained
        );
        // Version TIE, equal modified_at — our own write echoed back. Nothing to
        // write, but the row DOES hold this cloud content, so it stays markable.
        assert_eq!(
            classify_cloud_upsert(2, older, 2, older),
            UpsertGate::AlreadyConverged
        );
    }

    /// The echo case has to survive the round trip that produces it.
    ///
    /// The local store stamps `modified_at` from `Utc::now()`, which carries
    /// nanoseconds; the tenant schema's `TIMESTAMPTZ` keeps microseconds. So this
    /// device's own write comes back strictly EARLIER than the row it was sent from
    /// — an exact-equality test would read the echo as a locally-newer edit, refuse
    /// to record it, and leave the pull with no mark for a row it genuinely shares
    /// with the cloud. Compared at the cloud's resolution, it is converged.
    #[test]
    fn classify_cloud_upsert_recognises_an_echo_truncated_by_the_round_trip() {
        // Nanoseconds that round DOWN to the stored microsecond.
        let local = ts("2026-06-16T10:00:00.123456123+00:00");
        let round_tripped = ts("2026-06-16T10:00:00.123456+00:00");
        assert_eq!(
            classify_cloud_upsert(4, local, 4, round_tripped),
            UpsertGate::AlreadyConverged
        );
        // And nanoseconds that round UP — Postgres rounds to the nearest microsecond,
        // so the stored value is AHEAD of a truncation of the local one. Truncating
        // here would read this device's own echo as older than the cloud, apply it,
        // and rewrite the row with content it already holds.
        let local_rounds_up = ts("2026-06-16T10:00:00.123456789+00:00");
        let stored_rounded_up = ts("2026-06-16T10:00:00.123457+00:00");
        assert_eq!(
            classify_cloud_upsert(4, local_rounds_up, 4, stored_rounded_up),
            UpsertGate::AlreadyConverged
        );
        // A genuinely later local edit still wins the tie-break — the truncation
        // band is one microsecond, not a free pass.
        let genuinely_newer = ts("2026-06-16T10:00:00.223456789+00:00");
        assert_eq!(
            classify_cloud_upsert(4, genuinely_newer, 4, round_tripped),
            UpsertGate::LocalRetained
        );
        // And a strictly newer cloud row is still applied.
        let cloud_newer = ts("2026-06-16T10:00:01.000000+00:00");
        assert_eq!(
            classify_cloud_upsert(4, local, 4, cloud_newer),
            UpsertGate::Apply
        );
    }

    #[test]
    fn gained_replay_treats_only_deletes_as_deletes() {
        use nodespace_sync::pull::supabase::{SupabaseNode, SupabaseRelationship};
        // The from-0 gained replay must skip deletes (tombstone upserts +
        // hard node deletes) so it can't wipe a live local node reachable via
        // another collection. Live node upserts and edges must NOT be skipped.
        let node_json = |is_deleted: bool| -> Box<SupabaseNode> {
            Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "00000000-0000-4000-8000-000000b00004",
                    "node_type": "text",
                    "content": "",
                    "properties": {},
                    "version": 2,
                    "is_deleted": is_deleted,
                }))
                .unwrap(),
            )
        };

        // Deletes → skipped.
        assert!(is_node_delete(&RemoteApply::NodeUpsert {
            node: node_json(true)
        }));
        assert!(is_node_delete(&RemoteApply::NodeDelete {
            id: "00000000-0000-4000-8000-000000b00004".into()
        }));

        // Live content → applied (not a delete).
        assert!(!is_node_delete(&RemoteApply::NodeUpsert {
            node: node_json(false)
        }));
        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e1",
                "in_node": "00000000-0000-4000-8000-000000b0000b",
                "out_node": "00000000-0000-4000-8000-000000b00004",
                "relationship_type": "has_child",
            }))
            .unwrap(),
        );
        assert!(!is_node_delete(&RemoteApply::RelUpsert { rel }));
    }

    /// A pulled `member_of` edge must be reproduced locally so the desktop
    /// app's collection view (which lists `get_collection_members`) shows the
    /// member — and a `member_of` DELETE must remove it. Direction: the cloud
    /// stores in_node=collection / out_node=member; the local edge is the reverse,
    /// so `get_collection_members(collection)` (WHERE out_node = collection) finds it.
    #[tokio::test]
    async fn apply_member_of_populates_then_clears_collection() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // Both endpoints already landed (the node replay runs before the edge
        // sweep): a "collection" node and a member text node.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00010".into(),
            "text".into(),
            "a document".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let rel = |kind: &str| -> Box<SupabaseRelationship> {
            Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "e1",
                    "in_node": "00000000-0000-4000-8000-000000b00001",   // cloud: in = collection
                    "out_node": "00000000-0000-4000-8000-000000b00010",   // cloud: out = member
                    "relationship_type": kind,
                }))
                .unwrap(),
            )
        };

        // Upsert: the member shows up in the collection (the UI's exact query).
        let applied = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelUpsert {
                rel: rel("member_of"),
            },
        )
        .await
        .unwrap()
        .durable;
        assert!(
            applied,
            "member_of upsert with both endpoints present applies"
        );
        // `get_related_nodes(coll, member_of, "in")` runs the identical SQL to the
        // app's `get_collection_members` (JOIN ON in_node WHERE out_node = coll).
        let members = ns
            .get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
            .await
            .unwrap();
        assert_eq!(members.len(), 1, "the collection now lists its member");
        assert_eq!(members[0].id, "00000000-0000-4000-8000-000000b00010");

        // Delete: the member is removed from the collection.
        apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelDelete {
                rel: rel("member_of"),
            },
        )
        .await
        .unwrap();
        assert!(
            ns.get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
                .await
                .unwrap()
                .is_empty(),
            "member_of delete clears the collection membership"
        );
    }

    /// Realtime delivers a relationship DELETE as the primary key alone. A `member_of`
    /// edge applied from the cloud is recorded under its id, so that bare delete takes
    /// the note out of the collection here too; an id never recorded changes nothing.
    #[tokio::test]
    async fn a_pk_only_delete_of_a_member_of_edge_removes_the_membership() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let coll = "00000000-0000-4000-8000-000000b00001";
        let member = "00000000-0000-4000-8000-000000b00010";
        ns.create_node(Node::new_with_id(
            coll.into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            member.into(),
            "text".into(),
            "a document".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let id = nodespace_sync::push::postgrest::member_of_edge_id(coll, member);
        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": id,
                "in_node": coll,
                "out_node": member,
                "relationship_type": "member_of",
            }))
            .unwrap(),
        );
        apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelUpsert { rel },
        )
        .await
        .unwrap();
        let members = || async {
            ns.get_related_nodes(coll, "member_of", "in")
                .await
                .unwrap()
                .len()
        };
        assert_eq!(members().await, 1);

        // An id this device never recorded: nothing to remove.
        apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelDeleteById {
                id: "not-a-recorded-edge".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(members().await, 1, "an unknown id removes nothing");

        apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelDeleteById { id: id.clone() },
        )
        .await
        .unwrap();
        assert_eq!(
            members().await,
            0,
            "the recorded edge's bare delete removes it"
        );
        assert!(
            resolve_edge_endpoint(&order_cache, &id).await.is_none(),
            "and it is forgotten"
        );
    }

    /// A `member_of` edge whose member node hasn't landed yet must defer
    /// (`Ok(false)`) so the reconnect sweep holds its cursor and re-pulls it —
    /// never silently drop the membership.
    #[tokio::test]
    async fn apply_member_of_defers_when_endpoint_missing() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // Collection present, member node NOT yet applied.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e1",
                "in_node": "00000000-0000-4000-8000-000000b00001",
                "out_node": "missing-doc",
                "relationship_type": "member_of",
            }))
            .unwrap(),
        );
        let applied = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelUpsert { rel },
        )
        .await
        .unwrap()
        .durable;
        assert!(
            !applied,
            "a member_of edge whose member is absent defers (holds the cursor)"
        );
    }

    /// REGRESSION: a peer that pulled a has_child edge, then restarted its
    /// daemon before the edge was ever unparented, must still be able to
    /// resolve a later `RelDeleteById` for it — even though the process that
    /// applies the delete has NEVER, in its own in-memory history, seen this
    /// edge upserted.
    ///
    /// Simulates the two sessions explicitly rather than reusing one
    /// `EdgeCache`: "session 1" applies the upsert against a persistent cache
    /// backed by a `SyncStateManager` at a fixed path and saves it (flushing
    /// to the durable `has_child_edge_endpoints` table), then is dropped
    /// entirely. "Session 2" builds a BRAND NEW `SyncStateManager` from that
    /// same path (a fresh `load`, exactly what daemon startup does) and a
    /// brand new persistent `EdgeCache` seeded from it — never touched by
    /// session 1's in-memory state — and applies the delete through that.
    /// Realtime's PK-only delete payload (`RelDeleteById`) is the shape this
    /// exercises: the id is a one-way UUIDv5 hash of the endpoints, so
    /// nothing but a previously-recorded mapping can resolve it.
    #[tokio::test]
    async fn rel_delete_by_id_resolves_after_a_process_restart() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b0000d".into(),
            "text".into(),
            "a parent page".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00006".into(),
            "text".into(),
            "a child line".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "edge-1",
                "in_node": "00000000-0000-4000-8000-000000b0000d",
                "out_node": "00000000-0000-4000-8000-000000b00006",
                "relationship_type": "has_child",
            }))
            .unwrap(),
        );

        let state_path = dir.path().join("sync_state.json");

        // ── Session 1: pull the edge, persist, exit. ────────────────────────
        {
            let sync_state = Arc::new(Mutex::new(
                SyncStateManager::load(state_path.clone()).unwrap(),
            ));
            let order_cache: OrderCache =
                Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await));
            let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));

            let applied = apply_change(
                &ns,
                &pending_edges,
                &order_cache,
                RemoteApply::RelUpsert { rel: rel.clone() },
            )
            .await
            .unwrap();
            assert!(applied.durable, "the has_child upsert applies");
            assert_eq!(
                ns.get_children("00000000-0000-4000-8000-000000b0000d")
                    .await
                    .unwrap()
                    .len(),
                1,
                "the edge landed locally"
            );

            sync_state
                .lock()
                .await
                .save()
                .expect("session 1 flushes the edge-endpoints mapping to disk");
            // `sync_state` and `order_cache` are dropped here — nothing from
            // this session survives into session 2 except the file on disk.
        }

        // ── Session 2: a fresh process. Neither structure below has ever, in
        // its own history, seen `edge-1` upserted. ─────────────────────────
        let sync_state_2 = Arc::new(Mutex::new(SyncStateManager::load(state_path).unwrap()));
        let order_cache_2: OrderCache =
            Arc::new(Mutex::new(EdgeCache::persistent(&sync_state_2).await));
        let pending_edges_2 = Arc::new(Mutex::new(PendingEdges::default()));

        apply_change(
            &ns,
            &pending_edges_2,
            &order_cache_2,
            RemoteApply::RelDeleteById {
                id: "edge-1".to_string(),
            },
        )
        .await
        .unwrap();

        assert!(
            ns.get_children("00000000-0000-4000-8000-000000b0000d")
                .await
                .unwrap()
                .is_empty(),
            "a RelDeleteById must detach the edge using ONLY the durably-persisted \
             mapping — a peer that restarted since pulling this edge must still \
             converge on an unparent/move-to-root"
        );
    }

    /// Classification is the crux of cursor-advance correctness: a deterministic
    /// validation rejection must read as PERMANENT (skip + advance), while every
    /// other failure must read as TRANSIENT (hold + retry) so no recoverable edge is
    /// ever dropped. Keyed on the local store's stable `member_of_not_root` marker,
    /// wrapped exactly as `NodeService::create_relationship` surfaces it.
    #[test]
    fn classifies_permanent_vs_transient_relationship_errors() {
        // Root-only membership rejection — the one deterministic rejection we skip.
        let permanent = "Query failed: Failed to add to collection: member_of_not_root: \
             content node 'n1' (type 'text') has a parent, so it cannot be a member of \
             a collection directly — file its root node instead";
        assert!(
            is_permanent_relationship_rejection(permanent),
            "the root-only membership rejection must classify as permanent"
        );

        // Collection-hierarchy cycle rejection — the second deterministic rejection.
        // The hierarchy shape is fixed, so the reverse edge is refused on every retry.
        let cycle = "Collection hierarchy cycle detected: collection_cycle: 'B' is \
             already a descendant of 'A', so making it the parent would create a cycle";
        assert!(
            is_permanent_relationship_rejection(cycle),
            "the collection-hierarchy cycle rejection must classify as permanent"
        );

        // Everything else must default to transient — it may still apply on a later
        // pass, so the cursor must be held rather than skipping the edge.
        assert!(!is_permanent_relationship_rejection(
            "Node not found: missing-doc"
        ));
        assert!(!is_permanent_relationship_rejection(
            "Query failed: FOREIGN KEY constraint failed"
        ));
        assert!(!is_permanent_relationship_rejection("database is locked"));
        // A target-type mismatch is deliberately NOT permanent: a not-yet-synced
        // target can still arrive (or change type) on a later page.
        assert!(!is_permanent_relationship_rejection(
            "Invalid update: member_of target must be a collection node, got 'text'"
        ));
    }

    /// A member_of edge whose member is a NON-ROOT content node (it has a `has_child`
    /// parent) is permanently refused by the local store (ADR-059 §2). The apply must
    /// SKIP it — return `Ok(true)` so the reconnect loop advances its cursor past the
    /// edge — rather than defer forever and wedge incremental sync. The edge must not
    /// land in the collection.
    #[tokio::test]
    async fn apply_member_of_skips_non_root_member_and_advances() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // A collection, a root parent, and a child filed UNDER the parent — the child
        // is therefore a non-root content node and cannot hold a direct member_of edge.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b0000c".into(),
            "text".into(),
            "a parent".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00005".into(),
            "text".into(),
            "a child".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00005",
            "00000000-0000-4000-8000-000000b0000c",
            InsertPosition::End,
        )
        .await
        .unwrap();

        // cloud: in_node = collection, out_node = member.
        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e1",
                "in_node": "00000000-0000-4000-8000-000000b00001",
                "out_node": "00000000-0000-4000-8000-000000b00005",
                "relationship_type": "member_of",
            }))
            .unwrap(),
        );
        let applied = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelUpsert { rel },
        )
        .await
        .unwrap()
        .durable;
        assert!(
            applied,
            "a permanently-rejected non-root member_of edge is skipped and the cursor advances, not deferred"
        );
        // The offending edge was NOT written — the collection stays empty.
        assert!(
            ns.get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
                .await
                .unwrap()
                .is_empty(),
            "the skipped edge must not appear in the collection membership"
        );
    }

    /// A `member_of` edge whose two endpoints are collections already related the
    /// other way round would make a collection a descendant of itself. The local
    /// store's cycle guard refuses it deterministically — the hierarchy shape is
    /// fixed, so it recurs on every retry. The apply must SKIP it (return `Ok(true)`
    /// so the reconnect loop advances its cursor) rather than defer forever and wedge
    /// incremental sync, and the offending reverse edge must not land.
    #[tokio::test]
    async fn apply_member_of_skips_cyclic_edge_and_advances() {
        use nodespace_sync::pull::supabase::SupabaseRelationship;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // Two collections with A already a member of B. Filing B member_of A would
        // make B a descendant of itself → the store's cycle guard refuses it.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00002".into(),
            "collection".into(),
            "00000000-0000-4000-8000-000000b00014".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00003".into(),
            "collection".into(),
            "00000000-0000-4000-8000-000000b00015".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_relationship(
            "00000000-0000-4000-8000-000000b00002",
            "member_of",
            "00000000-0000-4000-8000-000000b00003",
            serde_json::json!({}),
        )
        .await
        .expect("A member_of B is a valid first edge");

        // cloud: the cycle-forming reverse edge B member_of A.
        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e_cycle",
                "in_node": "00000000-0000-4000-8000-000000b00002",
                "out_node": "00000000-0000-4000-8000-000000b00003",
                "relationship_type": "member_of",
            }))
            .unwrap(),
        );
        let applied = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            RemoteApply::RelUpsert { rel },
        )
        .await
        .unwrap()
        .durable;
        assert!(
            applied,
            "a permanently-rejected cyclic member_of edge is skipped and the cursor advances, not deferred forever"
        );
        // The reverse edge was refused — coll_a holds only its original A→B membership,
        // never a B→A member.
        assert!(
            ns.get_related_nodes("00000000-0000-4000-8000-000000b00002", "member_of", "in")
                .await
                .unwrap()
                .is_empty(),
            "the cyclic reverse edge must not appear as a member of coll_a"
        );
    }

    // ---- batched node-apply (apply_node_upserts_batched) --------------------

    async fn test_ns() -> (Arc<NodeService>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_test_fields(&ns).await;
        (ns, dir)
    }

    fn upsert(
        id: &str,
        version: i64,
        content: &str,
        modified_at: &str,
        sync_seq: i64,
    ) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "node_type": "text",
                    "properties": {},
                    "content": content,
                    "version": version,
                    "modified_at": modified_at,
                    "sync_seq": sync_seq,
                }))
                .unwrap(),
            ),
        }
    }

    /// [`upsert`] with the type-namespaced properties a stored text node carries, so
    /// the row's fingerprint can equal the one recorded when it was last synced.
    fn upsert_active(
        id: &str,
        version: i64,
        content: &str,
        modified_at: &str,
        sync_seq: i64,
    ) -> RemoteApply {
        let RemoteApply::NodeUpsert { mut node } =
            upsert(id, version, content, modified_at, sync_seq)
        else {
            unreachable!()
        };
        node.properties = serde_json::json!({ "text": {} });
        RemoteApply::NodeUpsert { node }
    }

    fn upsert_archived(
        id: &str,
        version: i64,
        content: &str,
        modified_at: &str,
        sync_seq: i64,
    ) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "node_type": "text",
                    "properties": {},
                    "content": content,
                    "version": version,
                    "lifecycle_status": "archived",
                    "modified_at": modified_at,
                    "sync_seq": sync_seq,
                }))
                .unwrap(),
            ),
        }
    }

    fn tombstone(id: &str, version: i64, sync_seq: i64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "node_type": "text",
                    "content": "",
                    "properties": {},
                    "version": version,
                    "sync_seq": sync_seq,
                    "is_deleted": true,
                }))
                .unwrap(),
            ),
        }
    }

    /// A tombstone carries the version the row had when it was deleted (a soft delete
    /// does not bump it), so it can arrive at exactly the version a local edit was based
    /// on. It still wins and the text is journaled once; applying it again finds no node
    /// and records nothing more.
    #[tokio::test]
    async fn tombstone_at_the_version_a_local_edit_is_based_on_journals_once() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "edit at the tombstone version").await;
        let version = ns.get_node(JID).await.unwrap().unwrap().version;

        with_task_journal(journal.clone(), async {
            for _ in 0..2 {
                apply_change(&ns, &pe, &oc, tombstone(JID, version, 10))
                    .await
                    .unwrap();
            }
        })
        .await;

        assert!(ns.get_node(JID).await.unwrap().is_none());
        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::DeleteWins);
        assert_eq!(
            rows[0].losing_content.as_deref(),
            Some("edit at the tombstone version")
        );
    }

    /// A cold page (nothing local) creates every node in one `bulk_create` and
    /// reports the page's max `sync_seq` as the caught-up watermark.
    #[tokio::test]
    async fn batched_apply_cold_creates_all_and_reports_watermark() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let page = vec![
            upsert(
                "00000000-0000-4000-8000-000000b00008",
                1,
                "alpha",
                "2026-07-20T10:00:00+00:00",
                10,
            ),
            upsert(
                "00000000-0000-4000-8000-000000b00009",
                1,
                "bravo",
                "2026-07-20T10:00:00+00:00",
                11,
            ),
            upsert(
                "00000000-0000-4000-8000-000000b0000a",
                1,
                "charlie",
                "2026-07-20T10:00:00+00:00",
                12,
            ),
        ];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!out.halted);
        assert_eq!(out.applied_count, 3);
        assert_eq!(out.applied_up_to, Some(12), "watermark = page max sync_seq");
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b00008")
                .await
                .unwrap()
                .unwrap()
                .content,
            "alpha"
        );
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b00009")
                .await
                .unwrap()
                .unwrap()
                .content,
            "bravo"
        );
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b0000a")
                .await
                .unwrap()
                .unwrap()
                .content,
            "charlie"
        );
        // Local-only title is derived (root node → strip_markdown(content)), matching
        // the per-row `create_node` path, so cold-pulled nodes stay title-searchable.
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b00008")
                .await
                .unwrap()
                .unwrap()
                .title
                .as_deref(),
            Some("alpha")
        );
    }

    /// The in-memory LWW gate mirrors the per-row path: a version-behind cloud row
    /// updates; a version-tie with an older cloud `modified_at` is skipped (local
    /// wins) — and a skip still counts toward the caught-up watermark.
    #[tokio::test]
    async fn batched_apply_updates_behind_and_skips_local_newer() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        // Both seeded at version 1 with a "now" modified_at.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b0000f".into(),
            "text".into(),
            "old".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00017".into(),
            "text".into(),
            "local".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let page = vec![
            // version 2 > local 1 → applies.
            upsert(
                "00000000-0000-4000-8000-000000b0000f",
                2,
                "new",
                "2026-07-20T10:00:00+00:00",
                30,
            ),
            // version tie (1 == 1) with an ancient cloud modified_at → local newer → skip.
            upsert(
                "00000000-0000-4000-8000-000000b00017",
                1,
                "clobber",
                "2000-01-01T00:00:00+00:00",
                31,
            ),
        ];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!out.halted);
        assert_eq!(
            out.applied_count, 2,
            "applied + skipped both count as caught-up"
        );
        assert_eq!(out.applied_up_to, Some(31));
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b0000f")
                .await
                .unwrap()
                .unwrap()
                .content,
            "new"
        );
        // Root update re-derives the title from the new content (parity with update_node).
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b0000f")
                .await
                .unwrap()
                .unwrap()
                .title
                .as_deref(),
            Some("new")
        );
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b00017")
                .await
                .unwrap()
                .unwrap()
                .content,
            "local",
            "a local-newer node is not clobbered"
        );
    }

    // ── A move's bump never shields stale text from a newer cloud edit ────────────

    const MOVED: &str = "00000000-0000-4000-8000-000000b00031";
    const NEW_PARENT: &str = "00000000-0000-4000-8000-000000b00032";

    /// A local row moved under a parent after it was last synced with `BASE`: core
    /// bumps the node's version and time for a move, so the row now reads "newer" than
    /// a cloud row of the same version although its content never changed. With
    /// `edited`, the person also changed the text before moving it.
    /// Returns the digest of the synced content (the text as first stored).
    async fn moved_local_row(ns: &Arc<NodeService>, edited: bool) -> String {
        seed_local(ns, NEW_PARENT, "new parent", 1).await;
        seed_local(ns, MOVED, "base text", 1).await;
        let synced =
            nodespace_sync::merge::fingerprint_of_node(&ns.get_node(MOVED).await.unwrap().unwrap());
        let mut version = 1;
        if edited {
            version = ns
                .update_node(
                    MOVED,
                    version,
                    NodeUpdate {
                        content: Some("my edit".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .version;
        }
        ns.move_node(MOVED, version, Some(NEW_PARENT), InsertPosition::End)
            .await
            .unwrap();
        synced
    }

    fn base_of(fingerprint: &str, cloud_version: u64) -> SyncedBase {
        SyncedBase {
            fingerprint: fingerprint.to_string(),
            cloud_version,
        }
    }

    /// A pulled seeded root (ADR-106) brings its synced fields and nothing of the
    /// device's own: this device's `_seed` provenance stays, a `_seed` the row carries is
    /// ignored, and the body filed beneath the root is neither replaced, doubled nor
    /// deleted.
    #[tokio::test]
    async fn a_pulled_seeded_root_keeps_this_devices_seed_state_and_its_own_body() {
        let (ns, dir) = test_ns().await;
        let root = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: Some("6a1f0a3e-5b7c-4d2e-9a11-0123456789ab".into()),
                node_type: "text".into(),
                content: "shipped name".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({"_seed": {"config_version": "mine"}}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let body = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "this device's own body".into(),
                parent_id: Some(root.clone()),
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let local = ns.get_node(&root).await.unwrap().unwrap();
        let core = nodespace_core::Node {
            content: "the owner's edited name".into(),
            version: local.version + 5,
            modified_at: ts("2099-01-01T00:00:00Z"),
            properties: serde_json::json!({"_seed": {"config_version": "theirs"}}),
            ..local.clone()
        };
        let journal = fresh_journal(&dir);

        let applied = with_task_journal(journal, async {
            apply_node_upsert(&ns, &root, &core, core.version, None)
                .await
                .unwrap()
        })
        .await;

        assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
        let after = ns.get_node(&root).await.unwrap().unwrap();
        assert_eq!(
            after.content, "the owner's edited name",
            "synced field applied"
        );
        assert_eq!(
            after.properties["_seed"]["config_version"], "mine",
            "a pulled _seed is ignored"
        );
        assert_ne!(
            after.properties["_seed"]["config_modified"],
            serde_json::json!(true),
            "the workspace's copy landing is not an edit by this device's person"
        );
        let children = ns.get_children(&root).await.unwrap();
        assert_eq!(children.len(), 1, "no body doubled or deleted");
        assert_eq!(children[0].id, body);
        assert_eq!(children[0].content, "this device's own body");
    }

    /// The first pull replaces a member's baseline root (ADR-106): a database created a moment
    /// ago has the later time, and a version tie would keep its own copy for good. While the
    /// row still holds what the bind recorded, the workspace's copy wins on a tie with an
    /// older time; once the member has edited it, it does not. The local `_seed` and body stay.
    #[tokio::test]
    async fn the_first_pull_replaces_a_baseline_root_on_a_version_tie_but_not_an_edited_one() {
        for edited in [false, true] {
            let (ns, dir) = test_ns().await;
            let root = ns
                .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                    id: Some("8c3f2c50-7d9e-4f40-9c33-23456789abcd".into()),
                    node_type: "text".into(),
                    content: "the member's shipped name".into(),
                    parent_id: None,
                    position: nodespace_core::services::InsertPositionOwned::End,
                    properties: serde_json::json!({"_seed": {"config_version": "mine"}}),
                    lifecycle_status: None,
                })
                .await
                .unwrap();
            let body = ns
                .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                    id: None,
                    node_type: "text".into(),
                    content: "own body".into(),
                    parent_id: Some(root.clone()),
                    position: nodespace_core::services::InsertPositionOwned::End,
                    properties: serde_json::json!({}),
                    lifecycle_status: None,
                })
                .await
                .unwrap();
            let baseline = ns.get_node(&root).await.unwrap().unwrap();
            let base = base_of(
                &nodespace_sync::merge::fingerprint_of_node(&baseline),
                baseline.version as u64,
            );
            if edited {
                ns.update_node(
                    &root,
                    baseline.version,
                    nodespace_core::NodeUpdate::new().with_content("the member's edit".into()),
                )
                .await
                .unwrap();
            }
            let local = ns.get_node(&root).await.unwrap().unwrap();
            // The same version, an older time: the gate alone keeps the local row.
            let core = nodespace_core::Node {
                content: "the workspace's name".into(),
                version: baseline.version,
                modified_at: ts("2000-01-01T00:00:00Z"),
                properties: serde_json::json!({}),
                ..baseline.clone()
            };
            let journal = fresh_journal(&dir);

            let applied = with_task_journal(journal, async {
                apply_node_upsert(&ns, &root, &core, core.version, Some(&base))
                    .await
                    .unwrap()
            })
            .await;

            let after = ns.get_node(&root).await.unwrap().unwrap();
            if edited {
                assert_eq!(applied, UpsertApplied::LocalRetained, "an edit is kept");
                assert_eq!(after.content, "the member's edit");
            } else {
                assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
                assert_eq!(after.content, "the workspace's name");
            }
            assert!(local.version >= baseline.version);
            assert_eq!(after.properties["_seed"]["config_version"], "mine");
            let children = ns.get_children(&root).await.unwrap();
            assert_eq!(children.len(), 1, "the body is not doubled or replaced");
            assert_eq!(children[0].id, body);
        }
    }

    /// The batched write for a seeded root has no version check of its own: a row edited
    /// since it was read is refused, as `update_node` would, and nothing is written.
    #[tokio::test]
    async fn a_seeded_root_edited_since_it_was_read_is_not_overwritten_by_the_pulled_write() {
        let (ns, _dir) = test_ns().await;
        let root = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: Some("9d4a3d61-8eaf-4a51-8d44-3456789abcde".into()),
                node_type: "text".into(),
                content: "shipped".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({"_seed": {"config_version": "mine"}}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let read = ns.get_node(&root).await.unwrap().unwrap();
        // The person types between the read and the write.
        ns.update_node(
            &root,
            read.version,
            nodespace_core::NodeUpdate::new().with_content("typed since".into()),
        )
        .await
        .unwrap();

        let refused = seeded_root_write(
            &ns,
            &root,
            read.version,
            nodespace_core::NodeUpdate::new().with_content("the workspace's".into()),
        )
        .await;
        assert!(
            matches!(refused, Err(NodeServiceError::VersionConflict { .. })),
            "{refused:?}"
        );
        assert_eq!(
            ns.get_node(&root).await.unwrap().unwrap().content,
            "typed since"
        );

        // At the version it was read at, the write goes through.
        let now = ns.get_node(&root).await.unwrap().unwrap();
        let written = seeded_root_write(
            &ns,
            &root,
            now.version,
            nodespace_core::NodeUpdate::new().with_content("the workspace's".into()),
        )
        .await
        .unwrap();
        assert_eq!(written.content, "the workspace's");
    }

    /// Only a seeded root takes the batched write: a plain node's pulled update still goes
    /// through `update_node`, whose post-commit check journals a unique-field collision the
    /// batched write would not.
    #[tokio::test]
    async fn a_per_row_pull_of_a_plain_node_still_goes_through_update_node() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        create_local_alice(&ns).await;
        ns.create_node(Node::new_with_id(
            PULLED_ALICE.into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "first_name": "Al", "email": "al@x.com" } }),
        ))
        .await
        .unwrap();
        assert!(collision_records(&ns).await.is_empty());

        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            person_upsert(PULLED_ALICE, "Alice (dup)", "a@x.com", 5),
        )
        .await;
        assert_eq!(applied.map(|a| a.durable), Ok(true));
        assert_eq!(
            ns.get_node(PULLED_ALICE).await.unwrap().unwrap().properties["person"]["email"],
            "a@x.com"
        );
        assert_eq!(
            collision_records(&ns).await.len(),
            1,
            "update_node journaled it"
        );
    }

    /// The cloud edited the text while this device only moved the note: a cloud row of
    /// the same version number and an OLDER time used to be "kept as the newer local
    /// edit", stranding this device on stale text with nothing left to push it. The
    /// local row holds only the synced content, so the newer cloud row applies and
    /// nothing is journaled.
    #[tokio::test]
    async fn a_newer_cloud_text_replaces_a_row_that_only_moved() {
        let (ns, dir) = test_ns().await;
        let synced = moved_local_row(&ns, false).await;
        let moved = ns.get_node(MOVED).await.unwrap().unwrap();
        let journal = fresh_journal(&dir);
        let core = nodespace_core::Node {
            content: "cloud text".into(),
            version: moved.version,
            modified_at: ts("2000-01-01T00:00:00Z"),
            ..moved.clone()
        };

        // Without the base the gate keeps the local row (its time is the later one).
        let gate_only = with_task_journal(journal.clone(), async {
            apply_node_upsert(&ns, MOVED, &core, core.version, None)
                .await
                .unwrap()
        })
        .await;
        assert_eq!(gate_only, UpsertApplied::LocalRetained);

        let applied = with_task_journal(journal.clone(), async {
            apply_node_upsert(&ns, MOVED, &core, core.version, Some(&base_of(&synced, 1)))
                .await
                .unwrap()
        })
        .await;

        assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
        assert_eq!(
            ns.get_node(MOVED).await.unwrap().unwrap().content,
            "cloud text"
        );
        assert!(
            journal.read_all().is_empty(),
            "no edit of the person's was superseded"
        );
    }

    /// The cloud's row is simply the newer on a version tie (the gate applies it
    /// without the base): the tie rule used to file the local text as "a superseded
    /// edit" although the person edited nothing, only moved the note.
    #[tokio::test]
    async fn overwriting_a_row_that_only_moved_is_not_journaled() {
        for with_base in [true, false] {
            let (ns, dir) = test_ns().await;
            let synced = moved_local_row(&ns, false).await;
            let moved = ns.get_node(MOVED).await.unwrap().unwrap();
            let journal = fresh_journal(&dir);
            let core = nodespace_core::Node {
                content: "cloud text".into(),
                version: moved.version,
                modified_at: ts("2099-01-01T00:00:00Z"),
                ..moved.clone()
            };
            let base = base_of(&synced, 1);

            let applied = with_task_journal(journal.clone(), async {
                apply_node_upsert(&ns, MOVED, &core, core.version, with_base.then_some(&base))
                    .await
                    .unwrap()
            })
            .await;

            assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
            assert_eq!(
                journal.read_all().len(),
                usize::from(!with_base),
                "journaled only without the base (with_base: {with_base})"
            );
        }
    }

    /// The person did edit the text before moving it: the local row is theirs, and the
    /// gate keeps it exactly as before.
    #[tokio::test]
    async fn a_row_edited_here_is_still_kept_over_an_older_cloud_row() {
        let (ns, _dir) = test_ns().await;
        let synced = moved_local_row(&ns, true).await;
        let moved = ns.get_node(MOVED).await.unwrap().unwrap();
        let core = nodespace_core::Node {
            content: "cloud text".into(),
            version: moved.version,
            modified_at: ts("2000-01-01T00:00:00Z"),
            ..moved.clone()
        };

        let applied =
            apply_node_upsert(&ns, MOVED, &core, core.version, Some(&base_of(&synced, 1)))
                .await
                .unwrap();

        assert_eq!(applied, UpsertApplied::LocalRetained);
        assert_eq!(
            ns.get_node(MOVED).await.unwrap().unwrap().content,
            "my edit"
        );
    }

    /// #769: the person edited the text here (offline), another device only moved the
    /// note, so the cloud row still holds the synced text with a later time. The edit
    /// must stay (and nothing is journaled): the cloud row has no content to give.
    /// Covers the version tie (newer cloud time) and a cloud row a version ahead.
    #[tokio::test]
    async fn a_cloud_row_with_only_the_synced_text_does_not_replace_an_edit_made_here() {
        for cloud_ahead in [0, 1] {
            let (ns, dir) = test_ns().await;
            let synced = moved_local_row(&ns, true).await;
            let edited = ns.get_node(MOVED).await.unwrap().unwrap();
            let journal = fresh_journal(&dir);
            // The mover's row: the synced text, a later time.
            let core = nodespace_core::Node {
                content: "base text".into(),
                version: edited.version + cloud_ahead,
                modified_at: ts("2099-01-01T00:00:00Z"),
                ..edited.clone()
            };

            let applied = with_task_journal(journal.clone(), async {
                apply_node_upsert(&ns, MOVED, &core, core.version, Some(&base_of(&synced, 1)))
                    .await
                    .unwrap()
            })
            .await;

            assert_eq!(applied, UpsertApplied::LocalRetained, "ahead {cloud_ahead}");
            assert_eq!(
                ns.get_node(MOVED).await.unwrap().unwrap().content,
                "my edit",
                "ahead {cloud_ahead}"
            );
            assert!(journal.read_all().is_empty(), "ahead {cloud_ahead}");
        }
    }

    /// The same for the batched page apply: the edit stays and the row is reported as
    /// declined, so the caller records no sync mark for it.
    #[tokio::test]
    async fn the_batched_apply_keeps_an_edit_over_a_cloud_row_with_only_the_synced_text() {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let synced = moved_local_row(&apply.ns, true).await;
        let edited = apply.ns.get_node(MOVED).await.unwrap().unwrap();
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(MOVED, 1);
            st.record_synced_content(MOVED, synced, 1);
        }
        let journal = fresh_journal(&dir);
        let page = vec![upsert_active(
            MOVED,
            edited.version,
            "base text",
            "2099-01-01T00:00:00Z",
            9,
        )];
        let pe = Arc::new(Mutex::new(PendingEdges::default()));

        let out = with_task_journal(journal.clone(), async {
            apply_node_upserts_batched(&apply.ns, &pe, &apply.order_cache, &page).await
        })
        .await;

        assert!(!out.halted);
        assert!(out.gate_declined.contains(MOVED), "{:?}", out.gate_declined);
        assert_eq!(
            apply.ns.get_node(MOVED).await.unwrap().unwrap().content,
            "my edit"
        );
        assert!(journal.read_all().is_empty());
    }

    /// A member's baseline root as a bind leaves it: the row, its sync marks, its recorded
    /// content and the hold on it (ADR-106). `edited` is a person's edit made since.
    async fn baseline_root(apply: &DaemonApply, edited: bool) -> String {
        let root = "5e1d4c72-9fa0-4b62-8e55-456789abcdef".to_string();
        apply
            .ns
            .create_node(Node::new_with_id(
                root.clone(),
                "text".into(),
                "the member's shipped name".into(),
                serde_json::json!({"_seed": {"config_version": "mine"}}),
            ))
            .await
            .unwrap();
        let baseline = apply.ns.get_node(&root).await.unwrap().unwrap();
        {
            let mut st = apply.sync_state.lock().await;
            let v = baseline.version as u64;
            st.mark_synced(&root, v);
            st.confirm_local(&root, v);
            st.record_synced_content(
                &root,
                nodespace_sync::merge::fingerprint_of_node(&baseline),
                v,
            );
            st.hold_unconfirmed_roots([&root]);
        }
        if edited {
            apply
                .ns
                .update_node(
                    &root,
                    baseline.version,
                    NodeUpdate {
                        content: Some("the member's edit".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        root
    }

    /// The batched pull replaces a baseline root on a version tie with an older cloud time
    /// (a database created a moment ago has the later time); a root the member has edited
    /// is kept, and a kept edit releases the hold (the workspace holds the row).
    #[tokio::test]
    async fn the_batched_first_pull_replaces_a_baseline_root_and_keeps_an_edited_one() {
        for edited in [false, true] {
            let (mut apply, dir) = daemon_apply(0).await;
            apply.order_cache =
                Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
            let root = baseline_root(&apply, edited).await;
            let version = apply.ns.get_node(&root).await.unwrap().unwrap().version;
            let journal = fresh_journal(&dir);
            let page = vec![upsert_active(
                &root,
                version,
                "the workspace's name",
                "2000-01-01T00:00:00Z",
                9,
            )];
            let pe = Arc::new(Mutex::new(PendingEdges::default()));

            let out = with_task_journal(journal, async {
                apply_node_upserts_batched(&apply.ns, &pe, &apply.order_cache, &page).await
            })
            .await;

            assert!(!out.halted);
            let after = apply.ns.get_node(&root).await.unwrap().unwrap();
            if edited {
                assert!(out.gate_declined.contains(&root), "{:?}", out.gate_declined);
                assert_eq!(after.content, "the member's edit", "the edit is kept");
            } else {
                assert!(!out.gate_declined.contains(&root));
                assert_eq!(
                    after.content, "the workspace's name",
                    "the workspace's copy wins"
                );
            }
            assert_eq!(after.properties["_seed"]["config_version"], "mine");
            if edited {
                // Nothing landed, so nothing else would clear the hold: the page itself does,
                // since the workspace holds the row. (A replaced root is released by the
                // caller's landing mark, which this call does not make.)
                assert!(
                    !apply.sync_state.lock().await.is_unconfirmed_root(&root),
                    "the workspace holds the row, so the hold is released"
                );
                assert_eq!(
                    apply
                        .sync_state
                        .lock()
                        .await
                        .get_node_state(&root)
                        .map(|s| s.last_synced_cloud_version),
                    Some(0),
                    "the bind's mark is dropped with the hold"
                );
            }
        }
    }

    /// The live per-row pull that keeps a member's edit of a baseline root releases the
    /// hold too: otherwise the kept edit would be withheld from the push for good.
    #[tokio::test]
    async fn a_live_pull_that_keeps_an_edited_baseline_root_releases_its_hold() {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let root = baseline_root(&apply, true).await;
        let version = apply.ns.get_node(&root).await.unwrap().unwrap().version;
        let handle = apply.sync_state.lock().await.unconfirmed_roots_handle();
        let gate = nodespace_sync::built_in_policy::BuiltInGate::new(apply.ns.clone())
            .with_unconfirmed_roots(handle);
        assert!(gate.withholds_node(&root).await, "held before the pull");
        let journal = fresh_journal(&dir);

        let landed = with_task_journal(journal, async {
            apply
                .apply(upsert_active(
                    &root,
                    version,
                    "the workspace's name",
                    "2000-01-01T00:00:00Z",
                    9,
                ))
                .await
                .unwrap()
        })
        .await;

        assert_eq!(landed, None, "nothing was written");
        assert_eq!(
            apply.ns.get_node(&root).await.unwrap().unwrap().content,
            "the member's edit"
        );
        assert!(!apply.sync_state.lock().await.is_unconfirmed_root(&root));
        assert!(
            !gate.withholds_node(&root).await,
            "the kept edit goes through the ordinary push path"
        );
    }

    /// The live per-row pull path reads the base from the sync state: the edit stays.
    #[tokio::test]
    async fn the_live_pull_keeps_an_edit_over_a_cloud_row_with_only_the_synced_text() {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let synced = moved_local_row(&apply.ns, true).await;
        let edited = apply.ns.get_node(MOVED).await.unwrap().unwrap();
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(MOVED, 1);
            st.record_synced_content(MOVED, synced, 1);
        }
        let journal = fresh_journal(&dir);
        let landed = with_task_journal(journal.clone(), async {
            apply
                .apply(upsert_active(
                    MOVED,
                    edited.version,
                    "base text",
                    "2099-01-01T00:00:00Z",
                    9,
                ))
                .await
                .unwrap()
        })
        .await;

        assert_eq!(landed, None, "nothing was written");
        assert_eq!(
            apply.ns.get_node(MOVED).await.unwrap().unwrap().content,
            "my edit"
        );
        assert!(journal.read_all().is_empty());
    }

    /// Both sides changed the text: the edit-vs-edit rule is untouched (the cloud's
    /// newer text wins on the tie and the local text is journaled).
    #[tokio::test]
    async fn a_cloud_row_with_new_text_still_replaces_an_edit_and_journals_it() {
        let (ns, dir) = test_ns().await;
        let synced = moved_local_row(&ns, true).await;
        let edited = ns.get_node(MOVED).await.unwrap().unwrap();
        let journal = fresh_journal(&dir);
        let core = nodespace_core::Node {
            content: "cloud text".into(),
            version: edited.version,
            modified_at: ts("2099-01-01T00:00:00Z"),
            ..edited.clone()
        };

        let applied = with_task_journal(journal.clone(), async {
            apply_node_upsert(&ns, MOVED, &core, core.version, Some(&base_of(&synced, 1)))
                .await
                .unwrap()
        })
        .await;

        assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
        assert_eq!(journal.read_all().len(), 1);
    }

    /// A re-delivery of a cloud row this device already holds (or an older one) is not
    /// a newer cloud edit, whatever the local row looks like.
    #[tokio::test]
    async fn a_redelivered_cloud_row_does_not_replace_a_moved_row() {
        let (ns, _dir) = test_ns().await;
        let synced = moved_local_row(&ns, false).await;
        let moved = ns.get_node(MOVED).await.unwrap().unwrap();
        // The cloud's v2 comes round again, an older text than the device's base of v3.
        let core = nodespace_core::Node {
            content: "older cloud text".into(),
            version: 2,
            modified_at: ts("2000-01-01T00:00:00Z"),
            ..moved.clone()
        };

        let applied = apply_node_upsert(&ns, MOVED, &core, 2, Some(&base_of(&synced, 3)))
            .await
            .unwrap();

        assert_eq!(applied, UpsertApplied::LocalRetained);
        assert_eq!(
            ns.get_node(MOVED).await.unwrap().unwrap().content,
            "base text"
        );
    }

    /// The live pull path reads the base from the durable sync state behind its cache,
    /// applies the newer cloud text over a row that only moved, and records the cloud's
    /// row as the new base.
    #[tokio::test]
    async fn the_live_pull_applies_a_newer_cloud_text_over_a_moved_row_and_records_it() {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let synced = moved_local_row(&apply.ns, false).await;
        let moved = apply.ns.get_node(MOVED).await.unwrap().unwrap();
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(MOVED, 1);
            st.record_synced_content(MOVED, synced, 1);
        }
        let journal = fresh_journal(&dir);

        let landed = with_task_journal(journal.clone(), async {
            apply
                .apply(upsert(
                    MOVED,
                    moved.version,
                    "cloud text",
                    "2000-01-01T00:00:00Z",
                    9,
                ))
                .await
                .unwrap()
        })
        .await;

        assert!(landed.is_some(), "the cloud row was written locally");
        assert_eq!(
            apply.ns.get_node(MOVED).await.unwrap().unwrap().content,
            "cloud text"
        );
        let st = apply.sync_state.lock().await;
        let entry = st.get_node_state(MOVED).unwrap();
        assert_eq!(
            entry.synced_content.as_deref(),
            Some(
                nodespace_sync::merge::content_fingerprint(
                    "text",
                    "cloud text",
                    &serde_json::json!({}),
                    "active"
                )
                .as_str()
            ),
            "the landed cloud text is the new merge base"
        );
        assert_eq!(entry.synced_cloud_version, moved.version.max(0) as u64);
        assert!(journal.read_all().is_empty());
    }

    // ── An older cloud parent edge never undoes a move not yet pushed ─────────────

    const EDGE_A: &str = "00000000-0000-4000-8000-000000b00041";
    const EDGE_B: &str = "00000000-0000-4000-8000-000000b00042";
    const EDGE_CHILD: &str = "00000000-0000-4000-8000-000000b00043";

    fn parent_edge_at(parent: &str, child: &str, created_at: &str) -> RemoteApply {
        RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": nodespace_sync::push::supabase::edge_id(parent, child, "has_child"),
                    "in_node": parent,
                    "out_node": child,
                    "relationship_type": "has_child",
                    "properties": { "order": 1.0 },
                    "sync_seq": 7,
                    "created_at": created_at,
                }))
                .unwrap(),
            ),
        }
    }

    async fn apply_with_edge_cache() -> (DaemonApply, tempfile::TempDir) {
        let (apply, dir) = apply_with_edge_cache_and_parents().await;
        seed_local(&apply.ns, EDGE_CHILD, "child", 1).await;
        (apply, dir)
    }

    /// [`apply_with_edge_cache`] with the two parents only: the child's node has not
    /// landed.
    async fn apply_with_edge_cache_and_parents() -> (DaemonApply, tempfile::TempDir) {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        for (id, content) in [(EDGE_A, "parent a"), (EDGE_B, "parent b")] {
            seed_local(&apply.ns, id, content, 1).await;
        }
        (apply, dir)
    }

    async fn parent_of(ns: &Arc<NodeService>, child: &str) -> Option<String> {
        ns.get_parent(child).await.unwrap().map(|p| p.id)
    }

    /// The child is under A as the cloud has it, then this device moves it under B
    /// while offline. The cloud still holds the old A edge; replayed after
    /// the reconnect it used to move the note straight back, and the move was lost.
    #[tokio::test]
    async fn an_older_cloud_parent_edge_does_not_move_back_a_note_moved_here() {
        let (apply, _dir) = apply_with_edge_cache().await;
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_A)
        );
        let version = apply
            .ns
            .get_node(EDGE_CHILD)
            .await
            .unwrap()
            .unwrap()
            .version;
        apply
            .ns
            .move_node(EDGE_CHILD, version, Some(EDGE_B), InsertPosition::End)
            .await
            .unwrap();

        // The cloud's A edge, older than the move.
        let landed = apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();

        assert_eq!(landed, None);
        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_B),
            "the move made here stands until the sweep pushes it"
        );
    }

    /// A cloud edge written AFTER the local move is the newer move: it applies, and the
    /// move made here that lost is saved in the journal with where it put the note and
    /// where the note ended.
    #[tokio::test]
    async fn a_newer_cloud_parent_edge_moves_a_note_moved_here() {
        let (apply, dir) = apply_with_edge_cache().await;
        let journal = fresh_journal(&dir);
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        let version = apply
            .ns
            .get_node(EDGE_CHILD)
            .await
            .unwrap()
            .unwrap()
            .version;
        apply
            .ns
            .move_node(EDGE_CHILD, version, Some(EDGE_B), InsertPosition::End)
            .await
            .unwrap();

        with_task_journal(journal.clone(), async {
            apply
                .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2099-01-01T00:00:00Z"))
                .await
                .unwrap();
        })
        .await;

        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_A)
        );
        let recorded = journal.read_all();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].node_id, EDGE_CHILD);
        assert_eq!(recorded[0].losing_parent_id.as_deref(), Some(EDGE_B));
        assert_eq!(recorded[0].winning_parent_id.as_deref(), Some(EDGE_A));
    }

    /// The same for the removal that realtime delivers as the edge's id alone.
    #[tokio::test]
    async fn a_cloud_removal_by_id_ends_the_record_of_a_local_move() {
        let (apply, _dir) = apply_with_edge_cache().await;
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(EDGE_CHILD, 1);
            st.note_local_parent_edge(EDGE_CHILD, EDGE_A, false, Utc::now());
        }

        apply
            .apply(RemoteApply::RelDeleteById {
                id: nodespace_sync::push::supabase::edge_id(EDGE_A, EDGE_CHILD, "has_child"),
            })
            .await
            .unwrap();

        assert_eq!(
            apply
                .sync_state
                .lock()
                .await
                .reparented_at(EDGE_CHILD, EDGE_A),
            None
        );
    }

    /// A restored database can still hold the record of a move made here. When the cold
    /// sweep then takes the cloud's parent for the note, that record no longer says where
    /// the note is, so it is forgotten like any other pulled parent.
    #[tokio::test]
    async fn a_cold_sweep_taking_the_cloud_parent_ends_the_record_of_a_local_move() {
        let (apply, _dir) = apply_with_edge_cache().await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(EDGE_CHILD, 1);
            st.note_local_parent_edge(EDGE_CHILD, EDGE_B, false, Utc::now());
        }
        let applies = vec![has_child_upsert(EDGE_A, EDGE_CHILD, Some(1.0), 10)];
        let outcome = apply_cold_rel_sweep_batched(
            &apply.ns,
            &apply.pending_edges,
            &apply.order_cache,
            &applies,
        )
        .await;
        assert_eq!(outcome, ColdRelSweep::Applied);
        assert_eq!(
            apply
                .sync_state
                .lock()
                .await
                .reparented_at(EDGE_CHILD, EDGE_B),
            None,
            "the stale record of a move made here is forgotten"
        );
    }

    /// A database with parent edges of its own (restored from a backup, rebuilt,
    /// overwritten in place, rebound with its data) can reach the cold sweep. Here the
    /// note is under A, the edge this device held from the cloud, and a peer has since
    /// moved it under B. core's bulk insert skips a child that already has a parent, so
    /// the sweep must not record B's edge as held, end the note's move record, or call
    /// the batch applied: it falls back, and the per-row path moves the note under B.
    #[tokio::test]
    async fn a_cold_sweep_over_a_note_that_has_a_parent_here_falls_back() {
        let (apply, _dir) = apply_with_edge_cache().await;
        apply
            .ns
            .create_parent_edge(EDGE_CHILD, EDGE_A, InsertPosition::End)
            .await
            .unwrap();
        let held = nodespace_sync::push::supabase::edge_id(EDGE_A, EDGE_CHILD, "has_child");
        cache_edge_endpoint(&apply.order_cache, &held, EDGE_A, EDGE_CHILD).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(EDGE_CHILD, 1);
            st.note_local_parent_edge(EDGE_CHILD, EDGE_A, false, Utc::now());
        }
        let peers_move = parent_edge_at(EDGE_B, EDGE_CHILD, "2099-01-01T00:00:00Z");

        let outcome = apply_cold_rel_sweep_batched(
            &apply.ns,
            &apply.pending_edges,
            &apply.order_cache,
            std::slice::from_ref(&peers_move),
        )
        .await;

        assert_eq!(outcome, ColdRelSweep::FellBack);
        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_A)
        );
        let peers_edge = nodespace_sync::push::supabase::edge_id(EDGE_B, EDGE_CHILD, "has_child");
        assert!(
            resolve_edge_endpoint(&apply.order_cache, &peers_edge)
                .await
                .is_none(),
            "the skipped edge is not recorded as held"
        );
        assert!(
            apply
                .sync_state
                .lock()
                .await
                .reparented_at(EDGE_CHILD, EDGE_A)
                .is_some(),
            "the note's move record stays for the per-row judgement"
        );

        // The per-row fallback the caller runs on `FellBack`.
        apply_change(
            &apply.ns,
            &apply.pending_edges,
            &apply.order_cache,
            peers_move,
        )
        .await
        .unwrap();
        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_B)
        );
    }

    /// This device moved the note under B, a peer then moved it back under A (the cloud's
    /// edge is newer than the move), and this device only REORDERED the note among B's
    /// children afterwards, which core stamps on the same edge. The reorder is no move:
    /// the peer's newer edge applies.
    #[tokio::test]
    async fn a_reorder_after_a_move_does_not_beat_a_newer_cloud_parent_edge() {
        let (apply, dir) = apply_with_edge_cache().await;
        let journal = fresh_journal(&dir);
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        let version = apply
            .ns
            .get_node(EDGE_CHILD)
            .await
            .unwrap()
            .unwrap()
            .version;
        apply
            .ns
            .move_node(EDGE_CHILD, version, Some(EDGE_B), InsertPosition::End)
            .await
            .unwrap();
        let moved_at = Utc::now();
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let peer_move_at = Utc::now();
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let version = apply
            .ns
            .get_node(EDGE_CHILD)
            .await
            .unwrap()
            .unwrap()
            .version;
        apply
            .ns
            .move_node(EDGE_CHILD, version, Some(EDGE_B), InsertPosition::End)
            .await
            .unwrap();
        {
            // The live push saw the move and the reorder.
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(EDGE_CHILD, 1);
            st.note_local_parent_edge(EDGE_CHILD, EDGE_B, false, moved_at);
            st.note_local_parent_edge(EDGE_CHILD, EDGE_B, false, Utc::now());
        }

        with_task_journal(journal.clone(), async {
            apply
                .apply(parent_edge_at(
                    EDGE_A,
                    EDGE_CHILD,
                    &peer_move_at.to_rfc3339(),
                ))
                .await
                .unwrap();
        })
        .await;

        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_A),
            "the peer's move is the newer one"
        );
        assert_eq!(
            apply
                .sync_state
                .lock()
                .await
                .reparented_at(EDGE_CHILD, EDGE_B),
            None,
            "the note no longer sits where this device moved it: the record of that move goes"
        );
    }

    /// The cloud taking a note out from under its parent (the removal of the parent edge)
    /// also ends the record of a move made here under that parent.
    #[tokio::test]
    async fn a_cloud_removal_of_the_parent_edge_ends_the_record_of_a_local_move() {
        let (apply, _dir) = apply_with_edge_cache().await;
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        {
            let mut st = apply.sync_state.lock().await;
            st.mark_synced(EDGE_CHILD, 1);
            st.note_local_parent_edge(EDGE_CHILD, EDGE_A, false, Utc::now());
            assert!(st.reparented_at(EDGE_CHILD, EDGE_A).is_some());
        }
        let RemoteApply::RelUpsert { rel } =
            parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z")
        else {
            unreachable!()
        };

        apply.apply(RemoteApply::RelDelete { rel }).await.unwrap();

        assert_eq!(
            apply
                .sync_state
                .lock()
                .await
                .reparented_at(EDGE_CHILD, EDGE_A),
            None
        );
    }

    /// A parent edge this device itself applied from the cloud moments ago has a LOCAL
    /// time later than an older cloud edge's, but it is not a move made here: the
    /// replay's next edge (the peer's real move, written a little earlier than it was
    /// applied here) must still apply.
    #[tokio::test]
    async fn a_parent_edge_applied_from_the_cloud_is_not_mistaken_for_a_local_move() {
        let (apply, dir) = apply_with_edge_cache().await;
        let journal = fresh_journal(&dir);
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();

        with_task_journal(journal.clone(), async {
            apply
                .apply(parent_edge_at(EDGE_B, EDGE_CHILD, "2020-01-02T00:00:00Z"))
                .await
                .unwrap();
        })
        .await;

        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_B)
        );
        assert!(
            journal.read_all().is_empty(),
            "the edge this device had was the cloud's own: no move of its own was lost"
        );
    }

    /// This device took the note out from under its parent (a move to the root, not yet
    /// pushed), and the cloud's old edge for that parent is replayed: the edge is one this
    /// device already held, so it is the cloud being behind and the note stays a root. An
    /// edge it never held is another device's newer move and applies.
    #[tokio::test]
    async fn a_replayed_parent_edge_does_not_put_a_note_moved_to_the_root_back() {
        let (apply, _dir) = apply_with_edge_cache().await;
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        let version = apply
            .ns
            .get_node(EDGE_CHILD)
            .await
            .unwrap()
            .unwrap()
            .version;
        apply
            .ns
            .move_node(EDGE_CHILD, version, None, InsertPosition::End)
            .await
            .unwrap();
        assert_eq!(parent_of(&apply.ns, EDGE_CHILD).await, None);

        // The old edge the cloud still holds: already applied here once.
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await,
            None,
            "the move to the root stands until the sweep pushes it"
        );

        // A parent edge this device never held: another device moved the note.
        apply
            .apply(parent_edge_at(EDGE_B, EDGE_CHILD, "2099-01-01T00:00:00Z"))
            .await
            .unwrap();
        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_B)
        );
    }

    /// An edge that waited for its node attaches a node that has only just landed as a
    /// root: that is the normal state of such a node, not a move made here.
    #[tokio::test]
    async fn a_buffered_parent_edge_attaches_the_node_that_just_landed() {
        let (apply, _dir) = apply_with_edge_cache_and_parents().await;
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        assert_eq!(apply.pending_edges.lock().await.len(), 1);
        seed_local(&apply.ns, EDGE_CHILD, "child", 1).await;

        drain_pending_edges(
            &apply.ns,
            &apply.pending_edges,
            &apply.order_cache,
            EDGE_CHILD,
        )
        .await;

        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_A)
        );
    }

    /// The cloud gave the note a new parent: the edge from the previous parent is gone
    /// from the cloud, so this device no longer treats it as the cloud's. A move back to
    /// that parent made here is then a move made here (a stale entry would read as the
    /// cloud's own edge and the move be dropped).
    #[tokio::test]
    async fn a_new_cloud_parent_makes_the_device_forget_the_replaced_edge() {
        let (apply, _dir) = apply_with_edge_cache().await;
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        apply
            .apply(parent_edge_at(EDGE_B, EDGE_CHILD, "2020-01-02T00:00:00Z"))
            .await
            .unwrap();

        let st = apply.sync_state.lock().await;
        let a_edge = nodespace_sync::push::supabase::edge_id(EDGE_A, EDGE_CHILD, "has_child");
        let b_edge = nodespace_sync::push::supabase::edge_id(EDGE_B, EDGE_CHILD, "has_child");
        assert!(
            st.edge_endpoints(&a_edge).is_none(),
            "the replaced edge is forgotten"
        );
        assert!(st.edge_endpoints(&b_edge).is_some(), "the new one is held");
    }

    /// A cloud parent edge that arrived before its node and waited in the buffer gets the
    /// same protection once it applies: older than a move made here meanwhile, it is
    /// dropped; newer, it applies and the move that lost is journaled.
    #[tokio::test]
    async fn a_buffered_cloud_parent_edge_respects_a_move_made_here_meanwhile() {
        for (edge_at, cloud_wins) in [
            ("2020-01-01T00:00:00Z", false),
            ("2099-01-01T00:00:00Z", true),
        ] {
            let (apply, dir) = apply_with_edge_cache_and_parents().await;
            let journal = fresh_journal(&dir);
            // The child's node has not landed when the cloud's A edge arrives: buffered.
            apply
                .apply(parent_edge_at(EDGE_A, EDGE_CHILD, edge_at))
                .await
                .unwrap();
            assert_eq!(apply.pending_edges.lock().await.len(), 1);
            // The node lands (without the buffer draining) and is moved under B here.
            seed_local(&apply.ns, EDGE_CHILD, "child", 1).await;
            apply
                .ns
                .create_parent_edge(EDGE_CHILD, EDGE_B, InsertPosition::End)
                .await
                .unwrap();

            with_task_journal(journal.clone(), async {
                drain_pending_edges(
                    &apply.ns,
                    &apply.pending_edges,
                    &apply.order_cache,
                    EDGE_CHILD,
                )
                .await;
            })
            .await;

            let expected = if cloud_wins { EDGE_A } else { EDGE_B };
            assert_eq!(
                parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
                Some(expected),
                "cloud edge at {edge_at}"
            );
            assert_eq!(journal.read_all().len(), usize::from(cloud_wins));
            assert!(apply.pending_edges.lock().await.is_empty());
        }
    }

    /// The reconnect replay's batched gate honours the same base.
    #[tokio::test]
    async fn the_batched_replay_applies_a_newer_cloud_text_over_a_moved_row() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(_dir.path().join("sync_state.json")).unwrap(),
        ));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::persistent(&state).await));
        let synced = moved_local_row(&ns, false).await;
        let moved = ns.get_node(MOVED).await.unwrap().unwrap();
        state.lock().await.record_synced_content(MOVED, synced, 1);

        let page = vec![upsert(
            MOVED,
            moved.version,
            "cloud text",
            "2000-01-01T00:00:00Z",
            9,
        )];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;

        assert!(!out.halted);
        assert!(
            out.gate_declined.is_empty(),
            "the row was applied, not declined: {:?}",
            out.gate_declined
        );
        assert_eq!(
            ns.get_node(MOVED).await.unwrap().unwrap().content,
            "cloud text"
        );
    }

    /// The batched replay reports which rows the gate DECLINED, so the reconnect
    /// caller can keep them out of its mark-synced pass.
    ///
    /// Every row in the page is covered by the page's `sync_seq` watermark, so
    /// without this report the caller marks all of them — including rows whose
    /// upsert was refused because the local copy is ahead. That records
    /// `last_synced_cloud_version` for content the local row never held, which the
    /// connect-heal sweep later reads as evidence it may rebase a write onto the
    /// cloud row.
    ///
    /// The own-echo skip (version tie, identical `modified_at`) is deliberately NOT
    /// reported: that row genuinely holds the cloud content, and marking it is what
    /// stops the sweep re-uploading the whole tenant on every reconnect.
    #[tokio::test]
    async fn batched_apply_reports_the_declined_rows_and_not_the_echo() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        for (id, content) in [
            ("00000000-0000-4000-8000-000000b0001a", "old"),
            (
                "00000000-0000-4000-8000-000000b0000e",
                "unpushed local edit",
            ),
            ("00000000-0000-4000-8000-000000b00018", "our own write"),
        ] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                content.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        // Push "00000000-0000-4000-8000-000000b0000e" past the cloud version so its row is a stale re-delivery.
        let current = ns
            .get_node("00000000-0000-4000-8000-000000b0000e")
            .await
            .unwrap()
            .unwrap();
        ns.update_node(
            "00000000-0000-4000-8000-000000b0000e",
            current.version,
            NodeUpdate {
                content: Some("edited again while offline".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let ahead = ns
            .get_node("00000000-0000-4000-8000-000000b0000e")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ahead.version, 2);
        // The echo row carries the local row's own version AND timestamp — the pair
        // the gate recognises as this device's write coming back.
        let echo = ns
            .get_node("00000000-0000-4000-8000-000000b00018")
            .await
            .unwrap()
            .unwrap();

        let page = vec![
            // Cloud ahead → applies.
            upsert(
                "00000000-0000-4000-8000-000000b0001a",
                2,
                "new",
                "2026-07-20T10:00:00+00:00",
                40,
            ),
            // Local strictly ahead → declined; the local row keeps its own content.
            upsert(
                "00000000-0000-4000-8000-000000b0000e",
                1,
                "clobber",
                "2000-01-01T00:00:00+00:00",
                41,
            ),
            // Version tie, identical modified_at → our own echo; converged.
            upsert(
                "00000000-0000-4000-8000-000000b00018",
                echo.version,
                "our own write",
                &echo.modified_at.to_rfc3339(),
                42,
            ),
        ];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;

        assert!(!out.halted);
        assert_eq!(
            out.applied_up_to,
            Some(42),
            "a declined row is still caught-up for the cursor — only the sync MARK is withheld"
        );
        assert_eq!(
            out.gate_declined,
            HashSet::from(["00000000-0000-4000-8000-000000b0000e".to_string()]),
            "only the row whose upsert was refused is unmarkable"
        );
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b0000e")
                .await
                .unwrap()
                .unwrap()
                .content,
            "edited again while offline",
            "the declined row kept its own content — which is why marking it synced \
             at the cloud version would be a false claim"
        );
    }

    /// A non-root node re-derives `title` to `None` on update (its `has_child` parent
    /// makes it a child), exactly as the per-row `update_node` path does — the batched
    /// path must clear a stale title, not leave it.
    #[tokio::test]
    async fn batched_apply_update_clears_child_title() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b0000c".into(),
            "text".into(),
            "Parent".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00005".into(),
            "text".into(),
            "orig".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // Created before the edge → title is currently derived as a root ("orig").
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b00005")
                .await
                .unwrap()
                .unwrap()
                .title
                .as_deref(),
            Some("orig")
        );
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00005",
            "00000000-0000-4000-8000-000000b0000c",
            InsertPosition::End,
        )
        .await
        .unwrap();

        let page = vec![upsert(
            "00000000-0000-4000-8000-000000b00005",
            2,
            "changed",
            "2026-07-20T10:00:00+00:00",
            60,
        )];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!out.halted);
        let child = ns
            .get_node("00000000-0000-4000-8000-000000b00005")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(child.content, "changed");
        assert_eq!(
            child.title, None,
            "a child node re-derives title to None on update (stale title cleared)"
        );
    }

    /// A mixed page — create, update, stale-skip, and a tombstone delete — applies
    /// each correctly in one call, and the tombstone removes the local node.
    #[tokio::test]
    async fn batched_apply_mixed_page_create_update_skip_tombstone() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b0000f".into(),
            "text".into(),
            "old".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00019".into(),
            "text".into(),
            "bye".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let page = vec![
            upsert(
                "00000000-0000-4000-8000-000000c00001",
                1,
                "brand new",
                "2026-07-20T10:00:00+00:00",
                40,
            ),
            upsert(
                "00000000-0000-4000-8000-000000b0000f",
                2,
                "updated",
                "2026-07-20T10:00:00+00:00",
                41,
            ),
            tombstone("00000000-0000-4000-8000-000000b00019", 2, 42),
        ];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!out.halted);
        assert_eq!(out.applied_count, 3);
        assert_eq!(out.applied_up_to, Some(42));
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000c00001")
                .await
                .unwrap()
                .unwrap()
                .content,
            "brand new"
        );
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b0000f")
                .await
                .unwrap()
                .unwrap()
                .content,
            "updated"
        );
        assert!(
            ns.get_node("00000000-0000-4000-8000-000000b00019")
                .await
                .unwrap()
                .is_none(),
            "tombstone delete-wins removes the local node"
        );
    }

    /// A non-NodeUpsert change (never produced by the node replay, but defended
    /// against) routes the whole page through the per-row fallback rather than the
    /// batched writes — and still applies the node upserts in it.
    #[tokio::test]
    async fn batched_apply_falls_back_on_non_upsert_change() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let page = vec![
            upsert(
                "00000000-0000-4000-8000-000000b00008",
                1,
                "alpha",
                "2026-07-20T10:00:00+00:00",
                50,
            ),
            RemoteApply::NodeDelete {
                id: "nonexistent".into(),
            },
        ];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!out.halted);
        assert_eq!(out.applied_count, 2);
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-000000b00008")
                .await
                .unwrap()
                .unwrap()
                .content,
            "alpha"
        );
    }

    fn has_child_upsert(parent: &str, child: &str, order: Option<f64>, seq: i64) -> RemoteApply {
        let props = match order {
            Some(o) => serde_json::json!({ "order": o }),
            None => serde_json::json!({}),
        };
        RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": format!("e-{parent}-{child}"),
                    "in_node": parent,
                    "out_node": child,
                    "relationship_type": "has_child",
                    "properties": props,
                    "sync_seq": seq,
                }))
                .unwrap(),
            ),
        }
    }

    /// The cold-sweep batch applies has_child edges in one shot and reproduces the
    /// cloud sibling order (parent's children come back sorted by the cloud `order`).
    #[tokio::test]
    async fn cold_rel_sweep_batches_has_child_in_cloud_order() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        for id in [
            "00000000-0000-4000-8000-000000b0000b",
            "00000000-0000-4000-8000-000000b00008",
            "00000000-0000-4000-8000-000000b00009",
            "00000000-0000-4000-8000-000000b0000a",
        ] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                id.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        let applies = vec![
            has_child_upsert(
                "00000000-0000-4000-8000-000000b0000b",
                "00000000-0000-4000-8000-000000b00008",
                Some(2.0),
                10,
            ),
            has_child_upsert(
                "00000000-0000-4000-8000-000000b0000b",
                "00000000-0000-4000-8000-000000b00009",
                Some(1.0),
                11,
            ),
            has_child_upsert(
                "00000000-0000-4000-8000-000000b0000b",
                "00000000-0000-4000-8000-000000b0000a",
                Some(3.0),
                12,
            ),
        ];
        let ok = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &applies).await;
        assert_eq!(
            ok,
            ColdRelSweep::Applied,
            "cold sweep batch applied the whole set"
        );
        let kids: Vec<String> = ns
            .get_children("00000000-0000-4000-8000-000000b0000b")
            .await
            .unwrap()
            .into_iter()
            .map(|k| k.id)
            .collect();
        assert_eq!(
            kids,
            vec![
                "00000000-0000-4000-8000-000000b00009",
                "00000000-0000-4000-8000-000000b00008",
                "00000000-0000-4000-8000-000000b0000a"
            ],
            "children sorted by the cloud order"
        );
        {
            let mut cache = oc.lock().await;
            let parent = "00000000-0000-4000-8000-000000b0000b".to_string();
            for (child, order) in [
                ("00000000-0000-4000-8000-000000b00008", 2.0),
                ("00000000-0000-4000-8000-000000b00009", 1.0),
                ("00000000-0000-4000-8000-000000b0000a", 3.0),
            ] {
                assert_eq!(
                    cache.order.get(&(parent.clone(), child.to_string())),
                    Some(order),
                    "the sweep seeds the sibling order cache"
                );
            }
        }
    }

    /// A has_child edge with no explicit `order` can't be safely batch-placed, so the
    /// whole cold sweep bails to the per-row path (which appends via Uncertain).
    #[tokio::test]
    async fn cold_rel_sweep_bails_when_has_child_lacks_order() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        for id in [
            "00000000-0000-4000-8000-000000b0000b",
            "00000000-0000-4000-8000-000000b00008",
        ] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                id.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        let applies = vec![has_child_upsert(
            "00000000-0000-4000-8000-000000b0000b",
            "00000000-0000-4000-8000-000000b00008",
            None,
            10,
        )];
        let ok = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &applies).await;
        assert_eq!(
            ok,
            ColdRelSweep::FellBack,
            "an order-less has_child bails to per-row"
        );
    }

    /// One edge of a cold page names a child this device does not hold (the node replay
    /// halted before it): the bulk lands the other edges without a foreign-key failure, the
    /// log names the missing child, the edge is buffered with the cursor held below it, and
    /// the child's landing attaches it and says so. Before, the one edge rolled the whole
    /// bulk back and sent every edge of the page down the per-row path.
    #[tokio::test]
    async fn a_cold_sweep_edge_naming_a_missing_child_is_named_buffered_and_attached_later() {
        #[derive(Clone, Default)]
        struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
            type Writer = LogBuf;
            fn make_writer(&'a self) -> LogBuf {
                self.clone()
            }
        }
        super::super::tests::libsql_first();
        crate::test_log::keep_every_callsite_enabled();
        let logs = LogBuf::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish(),
        );

        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        const PARENT: &str = "00000000-0000-4000-8000-000000b1000b";
        const HERE_1: &str = "00000000-0000-4000-8000-000000b10001";
        const HERE_2: &str = "00000000-0000-4000-8000-000000b10002";
        const LATE: &str = "00000000-0000-4000-8000-000000b10003";
        for id in [PARENT, HERE_1, HERE_2] {
            seed_local(&ns, id, id, 1).await;
        }
        let applies = vec![
            has_child_upsert(PARENT, HERE_1, Some(1.0), 10),
            has_child_upsert(PARENT, LATE, Some(2.0), 11),
            has_child_upsert(PARENT, HERE_2, Some(3.0), 12),
        ];

        let outcome = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &applies).await;
        assert_eq!(
            outcome,
            ColdRelSweep::Deferred {
                first_deferred_seq: 11
            },
            "the cursor is held below the buffered edge"
        );
        assert_eq!(cold_rel_cursor_advance(&outcome, Some(12)), Some(10));
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(
            !text.contains("bulk has_child failed"),
            "the bulk does not trip on the missing child: {text}"
        );
        let line = text
            .lines()
            .find(|l| l.contains("buffered until it lands"))
            .unwrap_or_else(|| panic!("the buffered edge is logged: {text}"));
        assert!(line.contains(LATE), "the missing child is named: {line}");
        assert!(line.contains("missing_children=1"), "{line}");
        assert!(line.contains("missing_parents=0"), "{line}");
        assert!(
            !line.contains(HERE_1),
            "present nodes are not named: {line}"
        );
        assert_eq!(
            pe.lock().await.len(),
            1,
            "the edge to the missing child is buffered"
        );
        let kids: HashSet<String> = ns
            .get_children(PARENT)
            .await
            .unwrap()
            .into_iter()
            .map(|k| k.id)
            .collect();
        assert_eq!(
            kids,
            HashSet::from([HERE_1.to_string(), HERE_2.to_string()])
        );

        // The child lands: the buffered edge attaches, and the log says so.
        apply_change(
            &ns,
            &pe,
            &oc,
            upsert(LATE, 1, "late", "2026-01-01T00:00:00Z", 13),
        )
        .await
        .unwrap();
        assert!(pe.lock().await.is_empty());
        assert_eq!(parent_of(&ns, LATE).await.as_deref(), Some(PARENT));
        let ordered: Vec<String> = ns
            .get_children(PARENT)
            .await
            .unwrap()
            .into_iter()
            .map(|k| k.id)
            .collect();
        assert_eq!(
            ordered,
            vec![HERE_1.to_string(), LATE.to_string(), HERE_2.to_string()],
            "the late child takes its cloud place among the bulk-applied siblings"
        );
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let line = text
            .lines()
            .find(|l| l.contains("buffered edges examined after their node landed"))
            .unwrap_or_else(|| panic!("the attach is logged: {text}"));
        assert!(line.contains("attached=1"), "{line}");
        assert!(line.contains("still_waiting=0"), "{line}");
    }

    /// The other end: a cold page's link names a parent this device does not hold while its
    /// child is here. The bulk lands the other link without a foreign-key failure, the log
    /// names the missing parent, the link waits with the cursor held below it, and the
    /// parent's landing attaches the child under it.
    #[tokio::test]
    async fn a_cold_sweep_edge_naming_a_missing_parent_is_named_buffered_and_attached_later() {
        #[derive(Clone, Default)]
        struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
            type Writer = LogBuf;
            fn make_writer(&'a self) -> LogBuf {
                self.clone()
            }
        }
        super::super::tests::libsql_first();
        crate::test_log::keep_every_callsite_enabled();
        let logs = LogBuf::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish(),
        );

        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        const PARENT_HERE: &str = "00000000-0000-4000-8000-000000b2000a";
        const PARENT_LATE: &str = "00000000-0000-4000-8000-000000b2000b";
        const CHILD_1: &str = "00000000-0000-4000-8000-000000b20001";
        const CHILD_2: &str = "00000000-0000-4000-8000-000000b20002";
        for id in [PARENT_HERE, CHILD_1, CHILD_2] {
            seed_local(&ns, id, id, 1).await;
        }
        let applies = vec![
            has_child_upsert(PARENT_HERE, CHILD_1, Some(1.0), 20),
            has_child_upsert(PARENT_LATE, CHILD_2, Some(1.0), 21),
        ];

        let outcome = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &applies).await;
        assert_eq!(
            outcome,
            ColdRelSweep::Deferred {
                first_deferred_seq: 21
            },
            "the cursor is held below the link waiting for its parent"
        );
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(
            !text.contains("bulk has_child failed"),
            "the bulk does not trip on the missing parent: {text}"
        );
        let line = text
            .lines()
            .find(|l| l.contains("buffered until it lands"))
            .unwrap_or_else(|| panic!("the buffered link is logged: {text}"));
        assert!(
            line.contains(PARENT_LATE),
            "the missing parent is named: {line}"
        );
        assert!(line.contains("missing_parents=1"), "{line}");
        assert!(line.contains("missing_children=0"), "{line}");
        assert_eq!(parent_of(&ns, CHILD_1).await.as_deref(), Some(PARENT_HERE));
        assert_eq!(parent_of(&ns, CHILD_2).await, None, "not attached yet");
        assert_eq!(pe.lock().await.len(), 1, "the link is buffered");

        // The parent lands: the buffered link attaches the child under it.
        apply_change(
            &ns,
            &pe,
            &oc,
            upsert(PARENT_LATE, 1, "late parent", "2026-01-01T00:00:00Z", 22),
        )
        .await
        .unwrap();
        assert!(pe.lock().await.is_empty());
        assert_eq!(parent_of(&ns, CHILD_2).await.as_deref(), Some(PARENT_LATE));
    }

    /// The cold-sweep batch also applies `member_of` (via `bulk_add_to_collections`),
    /// mapping cloud `in_node=collection, out_node=member` to the local membership so
    /// the collection lists its member.
    #[tokio::test]
    async fn cold_rel_sweep_batches_member_of() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00010".into(),
            "text".into(),
            "d".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // Cloud member_of: in_node = collection, out_node = member.
        let mo = RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "00000000-0000-4000-8000-000000b0001b",
                    "in_node": "00000000-0000-4000-8000-000000b00001",
                    "out_node": "00000000-0000-4000-8000-000000b00010",
                    "relationship_type": "member_of",
                    "properties": {},
                    "sync_seq": 5,
                }))
                .unwrap(),
            ),
        };
        let ok = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &[mo]).await;
        assert_eq!(ok, ColdRelSweep::Applied, "member_of batch applied");
        // Same query the desktop collection view runs (member = out_node = collection).
        let members = ns
            .get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
            .await
            .unwrap();
        assert_eq!(members.len(), 1, "the collection lists its member");
        assert_eq!(members[0].id, "00000000-0000-4000-8000-000000b00010");
    }

    /// A removal made here that is still owed to the cloud must not be undone by a pull
    /// of the same edge, whichever apply path delivers it: the per-row apply, the cold
    /// sweep's bulk, and the buffered edge that waited for its member.
    #[tokio::test]
    async fn a_pull_does_not_put_back_a_membership_whose_removal_is_still_owed() {
        let (ns, dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::persistent(&state).await));
        let coll = "00000000-0000-4000-8000-000000b00001";
        let member = "00000000-0000-4000-8000-000000b00010";
        for (id, ty) in [(coll, "collection"), (member, "text")] {
            ns.create_node(Node::new_with_id(
                id.into(),
                ty.into(),
                "x".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        let edge = || RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": nodespace_sync::push::postgrest::member_of_edge_id(coll, member),
                    "in_node": coll,
                    "out_node": member,
                    "relationship_type": "member_of",
                    "properties": {},
                    "sync_seq": 5,
                }))
                .unwrap(),
            ),
        };
        let members = || async {
            ns.get_related_nodes(coll, "member_of", "in")
                .await
                .unwrap()
                .len()
        };
        state.lock().await.mark_pending_member_removal(coll, member);

        // Per row.
        let applied = apply_change(&ns, &pe, &oc, edge()).await.unwrap();
        assert!(
            applied.durable,
            "skipped, not retried: the cursor may move on"
        );
        assert_eq!(members().await, 0, "per-row apply left it removed");
        // The cold sweep's bulk.
        let _ = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &[edge()]).await;
        assert_eq!(members().await, 0, "the bulk left it removed");
        // The buffered edge.
        pe.lock().await.push(PendingEdge::MemberOf {
            member: member.into(),
            collection: coll.into(),
        });
        drain_pending_edges(&ns, &pe, &oc, member).await;
        assert_eq!(members().await, 0, "the drained edge left it removed");
        assert!(pe.lock().await.is_empty(), "and it is not kept for retry");

        // Once the delete has settled, the same edge applies again.
        state
            .lock()
            .await
            .clear_pending_member_removal(coll, member);
        apply_change(&ns, &pe, &oc, edge()).await.unwrap();
        assert_eq!(members().await, 1);
    }

    /// A live `member_of` edge that beats its member is buffered, not dropped: when
    /// the member lands, draining the buffer files it into the collection.
    #[tokio::test]
    async fn a_live_member_of_edge_before_its_member_is_buffered_and_lands_later() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let coll = "00000000-0000-4000-8000-000000b00001";
        let member = "00000000-0000-4000-8000-000000b00011";
        ns.create_node(Node::new_with_id(
            coll.into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let edge = RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": nodespace_sync::push::postgrest::member_of_edge_id(coll, member),
                    "in_node": coll,
                    "out_node": member,
                    "relationship_type": "member_of",
                    "properties": {},
                }))
                .unwrap(),
            ),
        };

        let applied = apply_change(&ns, &pe, &oc, edge).await.unwrap();
        assert!(!applied.durable, "deferred: the cursor is held");
        assert_eq!(pe.lock().await.len(), 1, "the early edge is buffered");

        ns.create_node(Node::new_with_id(
            member.into(),
            "text".into(),
            "arrived".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        drain_pending_edges(&ns, &pe, &oc, member).await;
        let members = ns.get_related_nodes(coll, "member_of", "in").await.unwrap();
        assert_eq!(members.len(), 1, "the member is in its collection");
        assert!(pe.lock().await.is_empty());
    }

    /// The cloud deletes an edge that is still waiting in the buffer for its member: the
    /// member landing afterwards must not file it into the collection. Both delete shapes
    /// (the full record, and the primary key alone), for `member_of` and `has_child`.
    #[tokio::test]
    async fn a_delete_purges_the_buffered_edge_so_the_late_node_does_not_recreate_it() {
        let coll = "00000000-0000-4000-8000-000000b00001";
        let member = "00000000-0000-4000-8000-000000b00012";
        let parent = "00000000-0000-4000-8000-000000b00002";
        let child = "00000000-0000-4000-8000-000000b00013";
        let mk = |id: &str, a: &str, b: &str, ty: &str| -> Box<_> {
            Box::new(
                serde_json::from_value::<nodespace_sync::pull::supabase::SupabaseRelationship>(
                    serde_json::json!({
                        "id": id, "in_node": a, "out_node": b,
                        "relationship_type": ty, "properties": {},
                    }),
                )
                .unwrap(),
            )
        };
        let member_id = nodespace_sync::push::postgrest::member_of_edge_id(coll, member);
        for shape in 0..3 {
            let (ns, _dir) = test_ns().await;
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            for (id, ty) in [(coll, "collection"), (parent, "text")] {
                ns.create_node(Node::new_with_id(
                    id.into(),
                    ty.into(),
                    "x".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            }
            // Both endpoints' partners are missing, so both edges are buffered.
            apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: mk(&member_id, coll, member, "member_of"),
                },
            )
            .await
            .unwrap();
            apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: mk("hc-1", parent, child, "has_child"),
                },
            )
            .await
            .unwrap();
            assert_eq!(pe.lock().await.len(), 2, "both early edges are buffered");

            match shape {
                0 => {
                    apply_change(
                        &ns,
                        &pe,
                        &oc,
                        RemoteApply::RelDelete {
                            rel: mk(&member_id, coll, member, "member_of"),
                        },
                    )
                    .await
                    .unwrap();
                    assert_eq!(pe.lock().await.len(), 1, "the member_of edge is purged");
                    apply_change(
                        &ns,
                        &pe,
                        &oc,
                        RemoteApply::RelDelete {
                            rel: mk("hc-1", parent, child, "has_child"),
                        },
                    )
                    .await
                    .unwrap();
                }
                1 => {
                    apply_change(
                        &ns,
                        &pe,
                        &oc,
                        RemoteApply::RelDeleteById {
                            id: member_id.clone(),
                        },
                    )
                    .await
                    .unwrap();
                    assert_eq!(pe.lock().await.len(), 1, "the member_of edge is purged");
                    // A has_child edge that never applied is not named by an id the buffer
                    // holds; its full-record delete is the one that purges it.
                    apply_change(
                        &ns,
                        &pe,
                        &oc,
                        RemoteApply::RelDelete {
                            rel: mk("hc-1", parent, child, "has_child"),
                        },
                    )
                    .await
                    .unwrap();
                }
                _ => {
                    // The by-id delete of a has_child edge that was recorded as applied.
                    cache_edge_endpoint(&oc, "hc-1", parent, child).await;
                    apply_change(
                        &ns,
                        &pe,
                        &oc,
                        RemoteApply::RelDeleteById { id: "hc-1".into() },
                    )
                    .await
                    .unwrap();
                    assert_eq!(pe.lock().await.len(), 1, "the has_child edge is purged");
                    apply_change(
                        &ns,
                        &pe,
                        &oc,
                        RemoteApply::RelDeleteById {
                            id: member_id.clone(),
                        },
                    )
                    .await
                    .unwrap();
                }
            }
            assert!(pe.lock().await.is_empty(), "shape {shape}: nothing is left");

            for (id, ty) in [(member, "text"), (child, "text")] {
                ns.create_node(Node::new_with_id(
                    id.into(),
                    ty.into(),
                    "arrived".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
                drain_pending_edges(&ns, &pe, &oc, id).await;
            }
            assert!(
                ns.get_related_nodes(coll, "member_of", "in")
                    .await
                    .unwrap()
                    .is_empty(),
                "shape {shape}: the deleted membership is not recreated"
            );
            assert!(
                ns.get_parent(child).await.unwrap().is_none(),
                "shape {shape}: the deleted parent edge is not recreated"
            );
        }
    }

    /// The reconnect sweep tracks a deferred `member_of` edge by its link, so the relationship
    /// cursor can advance once the buffer no longer holds it.
    #[test]
    fn a_member_of_edge_has_a_link_like_a_has_child_edge() {
        let rel = |ty: &str| -> Box<_> {
            Box::new(
                serde_json::from_value::<nodespace_sync::pull::supabase::SupabaseRelationship>(
                    serde_json::json!({
                        "id": "e", "in_node": "coll", "out_node": "member",
                        "relationship_type": ty, "properties": {},
                    }),
                )
                .unwrap(),
            )
        };
        assert_eq!(
            link_of(&RemoteApply::RelUpsert {
                rel: rel("member_of")
            }),
            Some((
                "member_of".to_string(),
                "coll".to_string(),
                "member".to_string()
            ))
        );
        assert_eq!(
            link_of(&RemoteApply::RelUpsert {
                rel: rel("has_child")
            }),
            Some((
                "has_child".to_string(),
                "coll".to_string(),
                "member".to_string()
            ))
        );
        assert_eq!(
            link_of(&RemoteApply::RelUpsert {
                rel: rel("mentions")
            }),
            None
        );
    }

    /// A `member_of` delete that carries the full old record removes the edge and
    /// forgets its recorded endpoints, in memory and in the durable table.
    #[tokio::test]
    async fn a_member_of_delete_with_the_full_record_forgets_the_recorded_endpoints() {
        let (ns, dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::persistent(&state).await));
        let coll = "00000000-0000-4000-8000-000000b00001";
        let member = "00000000-0000-4000-8000-000000b00010";
        for (id, ty) in [(coll, "collection"), (member, "text")] {
            ns.create_node(Node::new_with_id(
                id.into(),
                ty.into(),
                "x".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        let id = nodespace_sync::push::postgrest::member_of_edge_id(coll, member);
        let rel = || {
            Box::new(
                serde_json::from_value::<nodespace_sync::pull::supabase::SupabaseRelationship>(
                    serde_json::json!({
                        "id": id,
                        "in_node": coll,
                        "out_node": member,
                        "relationship_type": "member_of",
                        "properties": {},
                    }),
                )
                .unwrap(),
            )
        };

        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: rel() })
            .await
            .unwrap();
        assert!(state.lock().await.edge_endpoints(&id).is_some());
        assert!(oc.lock().await.endpoints.contains_key(&id));

        apply_change(&ns, &pe, &oc, RemoteApply::RelDelete { rel: rel() })
            .await
            .unwrap();
        assert!(ns
            .get_related_nodes(coll, "member_of", "in")
            .await
            .unwrap()
            .is_empty());
        assert!(!oc.lock().await.endpoints.contains_key(&id), "memory");
        assert!(state.lock().await.edge_endpoints(&id).is_none(), "durable");
    }

    const TASK_A: &str = "00000000-0000-4000-8000-000000c00001";
    const TASK_B: &str = "00000000-0000-4000-8000-000000c00002";

    async fn typed_env() -> (
        Arc<NodeService>,
        Arc<Mutex<PendingEdges>>,
        Arc<Mutex<SyncStateManager>>,
        OrderCache,
        tempfile::TempDir,
    ) {
        let (ns, dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::persistent(&state).await));
        (ns, pe, state, oc, dir)
    }

    async fn make_node(ns: &Arc<NodeService>, id: &str, ty: &str) {
        ns.create_node(Node::new_with_id(
            id.into(),
            ty.into(),
            "x".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    }

    fn typed_row(
        from: &str,
        to: &str,
        kind: &str,
        props: serde_json::Value,
    ) -> Box<nodespace_sync::pull::supabase::SupabaseRelationship> {
        Box::new(
            serde_json::from_value(serde_json::json!({
                "id": nodespace_sync::push::supabase::edge_id(from, to, kind),
                "in_node": from, "out_node": to, "relationship_type": kind,
                "properties": props, "sync_seq": 7,
            }))
            .unwrap(),
        )
    }

    async fn held_props(
        ns: &Arc<NodeService>,
        from: &str,
        kind: &str,
        to: &str,
    ) -> Option<serde_json::Value> {
        ns.get_related_nodes_with_edges(from, kind, "out")
            .await
            .unwrap()
            .into_iter()
            .find(|(n, _)| n.id == to)
            .map(|(_, props)| props)
    }

    const PAGE: &str = "00000000-0000-4000-8000-000000c0c001";
    const COMMENT: &str = "00000000-0000-4000-8000-000000c0c002";
    const REPLY: &str = "00000000-0000-4000-8000-000000c0c003";

    /// A comment or reply row as the workspace sends it.
    fn thread_row(id: &str, node_type: &str, content: &str, version: i64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": node_type, "properties": {},
                    "content": content, "version": version, "sync_seq": 40 + version,
                }))
                .unwrap(),
            ),
        }
    }

    fn comment_on(target: &str, link: serde_json::Value) -> RemoteApply {
        RemoteApply::RelUpsert {
            rel: typed_row(COMMENT, target, nodespace_core::models::COMMENT_ON, link),
        }
    }

    fn reply_link() -> RemoteApply {
        RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": nodespace_sync::push::supabase::edge_id(COMMENT, REPLY, "has_child"),
                    "in_node": COMMENT, "out_node": REPLY, "relationship_type": "has_child",
                    "properties": { "order": 1.0 }, "sync_seq": 9,
                }))
                .unwrap(),
            ),
        }
    }

    /// A device with the page the comments are on.
    async fn comment_env() -> (
        Arc<NodeService>,
        Arc<Mutex<PendingEdges>>,
        Arc<Mutex<SyncStateManager>>,
        OrderCache,
        tempfile::TempDir,
    ) {
        let env = typed_env().await;
        env.0
            .create_node(Node::new_with_id(
                PAGE.into(),
                "text".into(),
                "The quick brown fox".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        env
    }

    /// The comments on the page as (id, text, replies' texts).
    async fn comments_on_page(ns: &Arc<NodeService>) -> Vec<(String, String, Vec<String>)> {
        ns.get_comments(PAGE)
            .await
            .unwrap()
            .into_iter()
            .map(|t| {
                (
                    t.comment.id,
                    t.comment.content,
                    t.replies.into_iter().map(|r| r.content).collect(),
                )
            })
            .collect()
    }

    async fn link_state(state: &Arc<Mutex<SyncStateManager>>) -> Option<TypedEdgeState> {
        let id = nodespace_sync::push::supabase::edge_id(
            COMMENT,
            PAGE,
            nodespace_core::models::COMMENT_ON,
        );
        state.lock().await.typed_edge(&id).map(|e| e.state)
    }

    /// A comment that arrives before its link is held, silently, and is created with the link
    /// when that arrives: on its node, synced, nothing left set aside or shown.
    #[tokio::test]
    async fn a_comment_that_arrives_before_its_link_is_created_with_it() {
        let (ns, pe, state, oc, _dir) = comment_env().await;
        let held = apply_change(
            &ns,
            &pe,
            &oc,
            thread_row(COMMENT, "comment", "Looks right", 1),
        )
        .await
        .unwrap();
        assert!(held.parked, "held until its link arrives");
        assert!(ns.get_node(COMMENT).await.unwrap().is_none());
        assert_eq!(
            state.lock().await.status_notice(),
            None,
            "a held comment is not shown"
        );

        let applied = apply_change(&ns, &pe, &oc, comment_on(PAGE, serde_json::json!({})))
            .await
            .unwrap();
        assert!(applied.durable);
        assert_eq!(
            comments_on_page(&ns).await,
            vec![(COMMENT.to_string(), "Looks right".to_string(), vec![])]
        );
        let st = state.lock().await;
        assert_eq!(st.parked_row_count(), 0, "the held row is released");
        assert!(
            st.synced_node_ids().contains(COMMENT),
            "marked synced, so not pushed back"
        );
        drop(st);
        assert_eq!(link_state(&state).await, Some(TypedEdgeState::Synced));
    }

    /// A link that arrives before its comment waits, and the comment lands with it.
    #[tokio::test]
    async fn a_link_that_arrives_before_its_comment_waits_and_lands_with_it() {
        let (ns, pe, state, oc, _dir) = comment_env().await;
        let waiting = apply_change(&ns, &pe, &oc, comment_on(PAGE, serde_json::json!({})))
            .await
            .unwrap();
        assert!(!waiting.durable, "the link waits for its comment");
        let landed = apply_change(
            &ns,
            &pe,
            &oc,
            thread_row(COMMENT, "comment", "Looks right", 2),
        )
        .await
        .unwrap();
        assert_eq!(landed.local_version, Some(2));
        assert_eq!(comments_on_page(&ns).await.len(), 1);
        assert!(pe.lock().await.is_empty(), "the link left the buffer");
        assert_eq!(link_state(&state).await, Some(TypedEdgeState::Synced));
        assert_eq!(state.lock().await.status_notice(), None);
    }

    /// A range comment keeps the words it is on.
    #[tokio::test]
    async fn a_range_comment_keeps_the_words_it_is_on() {
        let (ns, pe, _state, oc, _dir) = comment_env().await;
        let range = serde_json::json!({ "start": 4, "end": 9, "quote": "quick" });
        apply_change(&ns, &pe, &oc, comment_on(PAGE, range))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, thread_row(COMMENT, "comment", "Which?", 1))
            .await
            .unwrap();
        let thread = ns.get_comments(PAGE).await.unwrap().remove(0);
        assert_eq!(
            thread.range,
            Some(nodespace_core::models::CommentRange {
                start: 4,
                end: 9,
                quote: "quick".into()
            })
        );
        assert!(!thread.highlight_lost);
    }

    /// A reply lands under its comment whichever arrives first, its row or its parent link; a
    /// reply whose comment is itself held lands when the comment does.
    #[tokio::test]
    async fn a_reply_lands_under_its_comment_in_any_order() {
        // Row first, then link.
        let (ns, pe, _state, oc, _dir) = comment_env().await;
        apply_change(&ns, &pe, &oc, thread_row(COMMENT, "comment", "Q", 1))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, comment_on(PAGE, serde_json::json!({})))
            .await
            .unwrap();
        let held = apply_change(&ns, &pe, &oc, thread_row(REPLY, "comment-reply", "A", 1))
            .await
            .unwrap();
        assert!(held.parked);
        apply_change(&ns, &pe, &oc, reply_link()).await.unwrap();
        assert_eq!(comments_on_page(&ns).await[0].2, vec!["A".to_string()]);

        // Link first, then row.
        let (ns, pe, _state, oc, _dir) = comment_env().await;
        apply_change(&ns, &pe, &oc, thread_row(COMMENT, "comment", "Q", 1))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, comment_on(PAGE, serde_json::json!({})))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, reply_link()).await.unwrap();
        apply_change(&ns, &pe, &oc, thread_row(REPLY, "comment-reply", "A", 1))
            .await
            .unwrap();
        assert_eq!(comments_on_page(&ns).await[0].2, vec!["A".to_string()]);

        // The reply and its link before the comment's link.
        let (ns, pe, state, oc, _dir) = comment_env().await;
        apply_change(&ns, &pe, &oc, thread_row(COMMENT, "comment", "Q", 1))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, thread_row(REPLY, "comment-reply", "A", 1))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, reply_link()).await.unwrap();
        assert!(ns.get_node(REPLY).await.unwrap().is_none());
        apply_change(&ns, &pe, &oc, comment_on(PAGE, serde_json::json!({})))
            .await
            .unwrap();
        assert_eq!(comments_on_page(&ns).await[0].2, vec!["A".to_string()]);
        let st = state.lock().await;
        assert_eq!(st.parked_row_count(), 0);
        assert!(st.synced_node_ids().contains(REPLY));
    }

    /// An edited comment applies as an edit; a comment whose node is deleted goes with it.
    #[tokio::test]
    async fn an_edit_applies_and_a_comment_follows_its_deleted_node() {
        let (ns, pe, _state, oc, _dir) = comment_env().await;
        apply_change(&ns, &pe, &oc, thread_row(COMMENT, "comment", "Draft", 1))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, comment_on(PAGE, serde_json::json!({})))
            .await
            .unwrap();
        apply_change(&ns, &pe, &oc, thread_row(COMMENT, "comment", "Edited", 2))
            .await
            .unwrap();
        assert_eq!(comments_on_page(&ns).await[0].1, "Edited");

        apply_change(&ns, &pe, &oc, RemoteApply::NodeDelete { id: PAGE.into() })
            .await
            .unwrap();
        assert!(ns.get_node(PAGE).await.unwrap().is_none());
        assert!(
            ns.get_node(COMMENT).await.unwrap().is_none(),
            "the comment followed its node"
        );
    }

    /// A comment on a node this device cannot read never gets its link (the workspace sends an
    /// edge only when both ends are readable): it is not applied, and nothing is shown.
    #[tokio::test]
    async fn a_comment_on_a_node_this_device_cannot_read_is_held_unshown() {
        let (ns, pe, state, oc, _dir) = comment_env().await;
        let held = apply_change(&ns, &pe, &oc, thread_row(COMMENT, "comment", "Secret", 1))
            .await
            .unwrap();
        assert!(held.parked && held.durable, "settled for the cursor");
        assert!(ns.get_node(COMMENT).await.unwrap().is_none());
        assert_eq!(
            retry_parked_rows(&ns, &pe, &oc).await,
            0,
            "a start applies nothing"
        );
        let st = state.lock().await;
        assert_eq!(st.status_notice(), None, "not reported");
        assert_eq!(st.parked_row_count(), 1, "kept for the link");
    }

    /// The comments and links a device set aside before it could apply comments (the comment
    /// refused, its link recorded as not applied) apply at the next start, and stop being shown.
    #[tokio::test]
    async fn comments_set_aside_before_apply_at_the_next_start() {
        let (ns, pe, state, oc, _dir) = comment_env().await;
        let RemoteApply::NodeUpsert { node } = thread_row(COMMENT, "comment", "Old", 3) else {
            unreachable!()
        };
        assert!(
            park_refused_row(
                &ns,
                &oc,
                &node,
                refused_reason(
                    "Invalid update: A comment is created on a node by the comment operations"
                ),
                String::new(),
            )
            .await
        );
        state.lock().await.set_typed_edge(&TypedEdge::not_applied(
            COMMENT,
            PAGE,
            nodespace_core::models::COMMENT_ON,
            &format!(
                "{}: Invalid update: 'comment_on' is written only by the comment operations",
                nodespace_sync::state::APPLY_REFUSAL_PREFIX
            ),
            &serde_json::json!({}),
        ));
        assert!(
            state.lock().await.status_notice().is_some(),
            "shown before the start"
        );

        retry_parked_rows(&ns, &pe, &oc).await;
        assert_eq!(comments_on_page(&ns).await[0].1, "Old");
        assert_eq!(link_state(&state).await, Some(TypedEdgeState::Synced));
        let st = state.lock().await;
        assert_eq!(st.parked_row_count(), 0);
        assert_eq!(st.status_notice(), None, "no longer listed");
    }

    /// A catch-up page holding a comment takes the per-row path, which holds the comment for
    /// its link instead of failing the whole batch on it.
    #[tokio::test]
    async fn a_catch_up_page_with_a_comment_holds_it_for_its_link() {
        let (ns, pe, _state, oc, _dir) = comment_env().await;
        let page = vec![
            upsert(TASK_A, 1, "a note", "2026-12-10T00:00:00Z", 50),
            thread_row(COMMENT, "comment", "Q", 1),
        ];
        let outcome = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!outcome.halted);
        assert!(ns.get_node(TASK_A).await.unwrap().is_some());
        apply_change(&ns, &pe, &oc, comment_on(PAGE, serde_json::json!({})))
            .await
            .unwrap();
        assert_eq!(comments_on_page(&ns).await.len(), 1);
    }

    /// Every kind of edge a task can hold applies from the workspace's row, with the
    /// properties it carries, and is recorded as held by the workspace.
    #[tokio::test]
    async fn a_pulled_typed_edge_applies_with_its_properties_and_is_recorded() {
        for kind in ["blocks", "relates_to", "duplicates"] {
            let (ns, pe, state, oc, _dir) = typed_env().await;
            make_node(&ns, TASK_A, "task").await;
            make_node(&ns, TASK_B, "task").await;
            let applied = apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row(TASK_A, TASK_B, kind, serde_json::json!({ "why": "dup" })),
                },
            )
            .await
            .unwrap();
            assert!(applied.durable, "{kind}");
            assert_eq!(
                held_props(&ns, TASK_A, kind, TASK_B).await,
                Some(serde_json::json!({ "why": "dup" })),
                "{kind}"
            );
            let id = nodespace_sync::push::supabase::edge_id(TASK_A, TASK_B, kind);
            assert_eq!(
                state.lock().await.typed_edge(&id).unwrap().state,
                TypedEdgeState::Synced,
                "{kind}"
            );
        }
    }

    /// A changed property on an edge the device already holds replaces the old ones.
    #[tokio::test]
    async fn a_pulled_typed_edge_with_new_properties_updates_the_held_edge() {
        let (ns, pe, _state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        make_node(&ns, TASK_B, "task").await;
        for props in [serde_json::json!({ "n": 1 }), serde_json::json!({ "n": 2 })] {
            apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row(TASK_A, TASK_B, "blocks", props),
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(
            held_props(&ns, TASK_A, "blocks", TASK_B).await,
            Some(serde_json::json!({ "n": 2 }))
        );
    }

    /// An edge that arrives before its target waits (the cursor is held), and applies
    /// when the node lands.
    #[tokio::test]
    async fn a_typed_edge_that_beats_its_target_waits_and_applies_when_it_lands() {
        let (ns, pe, _state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({ "k": 1 })),
            },
        )
        .await
        .unwrap();
        assert!(!applied.durable, "the cursor is held while the edge waits");
        assert!(buffered_links(&pe).await.contains(&(
            "blocks".to_string(),
            TASK_A.to_string(),
            TASK_B.to_string()
        )));
        assert!(held_props(&ns, TASK_A, "blocks", TASK_B).await.is_none());

        make_node(&ns, TASK_B, "task").await;
        drain_pending_edges(&ns, &pe, &oc, TASK_B).await;
        assert_eq!(
            held_props(&ns, TASK_A, "blocks", TASK_B).await,
            Some(serde_json::json!({ "k": 1 }))
        );
        assert!(pe.lock().await.is_empty());
    }

    /// A relationship a person declared applies like a built-in one once its declaration is
    /// here; one that is not declared is refused for good, recorded and shown, and does not
    /// hold the cursor.
    #[tokio::test]
    async fn a_declared_relationship_applies_and_an_undeclared_one_is_refused_and_shown() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "text").await;
        make_node(&ns, TASK_B, "text").await;
        let undeclared = apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(
                    TASK_A,
                    TASK_B,
                    "described_by",
                    serde_json::json!({ "p": 1 }),
                ),
            },
        )
        .await
        .unwrap();
        assert!(undeclared.durable, "a refusal must not wedge the pull");
        assert!(held_props(&ns, TASK_A, "described_by", TASK_B)
            .await
            .is_none());
        {
            let st = state.lock().await;
            let notice = st.status_notice().unwrap();
            assert!(notice.contains("described_by"), "{notice}");
        }
        assert_eq!(
            retry_parked_rows(&ns, &pe, &oc).await,
            0,
            "still undeclared"
        );
        nodespace_core::schema::handle_update_schema(
            &ns,
            serde_json::json!({ "schema_id": "text", "add_relationships": [{
                "name": "described_by", "targetType": "text", "direction": "out",
                "cardinality": "many", "reverseName": "describes", "reverseCardinality": "many" }] }),
        )
        .await
        .unwrap();
        // Applied again only when a schema changes: nothing but the retry that production runs
        // on a schema event (and at session start) re-applies it, with the properties it carried.
        assert_eq!(retry_parked_rows(&ns, &pe, &oc).await, 1);
        assert_eq!(
            held_props(&ns, TASK_A, "described_by", TASK_B).await,
            Some(serde_json::json!({ "p": 1 }))
        );
        assert!(
            state.lock().await.status_notice().is_none(),
            "delivered, so no longer refused"
        );
    }

    /// A delete that carries the whole row, and one that carries only the id (the common
    /// realtime case, resolved from the record even in a new session), both remove the edge.
    #[tokio::test]
    async fn a_pulled_typed_edge_delete_removes_the_edge_by_row_or_by_id() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        make_node(&ns, TASK_B, "task").await;
        let id = nodespace_sync::push::supabase::edge_id(TASK_A, TASK_B, "blocks");
        apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
            },
        )
        .await
        .unwrap();
        // By id, from a cache that never saw the upsert (a restarted session).
        let fresh: OrderCache = Arc::new(Mutex::new(EdgeCache::persistent(&state).await));
        apply_change(
            &ns,
            &pe,
            &fresh,
            RemoteApply::RelDeleteById { id: id.clone() },
        )
        .await
        .unwrap();
        assert!(held_props(&ns, TASK_A, "blocks", TASK_B).await.is_none());
        assert!(state.lock().await.typed_edge(&id).is_none());

        apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
            },
        )
        .await
        .unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelDelete {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
            },
        )
        .await
        .unwrap();
        assert!(held_props(&ns, TASK_A, "blocks", TASK_B).await.is_none());
    }

    /// A delete of an edge still waiting in the buffer (named by its id) keeps the node's
    /// landing from creating it.
    #[tokio::test]
    async fn a_typed_edge_delete_by_id_cancels_the_edge_waiting_for_its_node() {
        let (ns, pe, _state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
            },
        )
        .await
        .unwrap();
        let id = nodespace_sync::push::supabase::edge_id(TASK_A, TASK_B, "blocks");
        apply_change(&ns, &pe, &oc, RemoteApply::RelDeleteById { id })
            .await
            .unwrap();
        make_node(&ns, TASK_B, "task").await;
        drain_pending_edges(&ns, &pe, &oc, TASK_B).await;
        assert!(held_props(&ns, TASK_A, "blocks", TASK_B).await.is_none());
    }

    /// Makes the typed-edge writes of this test thread fail as if the local store failed with an
    /// error that says nothing about the edge, until it is dropped.
    struct StoreFails;
    impl StoreFails {
        fn begin() -> Self {
            INJECT_TYPED_STORE_ERROR.with(|c| c.set(true));
            StoreFails
        }
    }
    impl Drop for StoreFails {
        fn drop(&mut self) {
            INJECT_TYPED_STORE_ERROR.with(|c| c.set(false));
        }
    }

    /// A store error that says nothing about the edge holds the pull (an `Err`, so the cursor
    /// stays and the row is pulled again) and records nothing: not a refusal, not a notice.
    #[tokio::test]
    async fn a_transient_store_error_holds_the_pull_and_records_no_refusal() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        make_node(&ns, TASK_B, "task").await;
        let _fails = StoreFails::begin();
        let result = apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
            },
        )
        .await;
        assert!(result.is_err(), "the pull is held");
        let st = state.lock().await;
        assert!(st.typed_edge_ids().is_empty(), "no record of any kind");
        assert!(st.status_notice().is_none());
    }

    /// One permanent store failure must not stall the pull for ever: after a few in a row the
    /// edge is recorded as not applied and shown, the cursor moves on, and the retry that runs on
    /// the tick applies it once the store works.
    #[tokio::test]
    async fn an_edge_the_store_keeps_failing_on_is_given_up_shown_and_retried() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        make_node(&ns, TASK_B, "task").await;
        let row = || RemoteApply::RelUpsert {
            rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
        };
        {
            let _fails = StoreFails::begin();
            for _ in 1..MAX_TRANSIENT_ATTEMPTS {
                assert!(apply_change(&ns, &pe, &oc, row()).await.is_err());
            }
            let last = apply_change(&ns, &pe, &oc, row()).await.unwrap();
            assert!(last.durable, "the cursor may move on");
            let st = state.lock().await;
            let refused = st.typed_edges_in(TypedEdgeState::Refused);
            assert_eq!(refused.len(), 1);
            assert!(refused[0].is_apply_refusal());
            assert!(st.status_notice().unwrap().contains("kept failing"));
        }
        assert_eq!(retry_parked_rows(&ns, &pe, &oc).await, 1);
        assert!(held_props(&ns, TASK_A, "blocks", TASK_B).await.is_some());
        assert!(state.lock().await.status_notice().is_none());
        // The count starts again after a success.
        assert!(oc.lock().await.typed_failures.is_empty());
    }

    /// The reason shown for an edge the store keeps failing on is cut to the length every other
    /// reason is, and the table of failure counts stays bounded.
    #[tokio::test]
    async fn the_give_up_reason_is_truncated_and_the_failure_counts_are_bounded() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        make_node(&ns, TASK_B, "task").await;
        let _fails = StoreFails::begin();
        for _ in 0..MAX_TRANSIENT_ATTEMPTS {
            let _ = apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
                },
            )
            .await;
        }
        let refused = state.lock().await.typed_edges_in(TypedEdgeState::Refused);
        assert_eq!(refused.len(), 1);
        let limit = nodespace_sync::state::APPLY_REFUSAL_PREFIX.len()
            + ": the local store kept failing ()".len()
            + MAX_REFUSAL_REASON
            + "...".len();
        assert!(
            refused[0].reason.len() <= limit,
            "{}",
            refused[0].reason.len()
        );
        assert!(refused[0].reason.ends_with("...)"));

        // Edges that are never seen again must not leave their counts behind for ever.
        for i in 0..=MAX_TRACKED_TRANSIENT_EDGES {
            let target = format!("00000000-0000-4000-8000-{:012x}", 0xf00000 + i);
            let _ = apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row(TASK_A, &target, "blocks", serde_json::json!({})),
                },
            )
            .await;
        }
        assert!(oc.lock().await.typed_failures.len() <= MAX_TRACKED_TRANSIENT_EDGES);
    }

    /// The same for an edge that waited for its node: a failing store re-queues it (nothing is
    /// recorded), and after the same number of attempts it is given up and shown.
    #[tokio::test]
    async fn a_buffered_typed_edge_survives_store_errors_and_is_then_given_up() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
            },
        )
        .await
        .unwrap();
        make_node(&ns, TASK_B, "task").await;
        let _fails = StoreFails::begin();
        for attempt in 1..MAX_TRANSIENT_ATTEMPTS {
            drain_pending_edges(&ns, &pe, &oc, TASK_B).await;
            assert_eq!(pe.lock().await.len(), 1, "attempt {attempt}: re-queued");
            assert!(
                state.lock().await.typed_edge_ids().is_empty(),
                "attempt {attempt}: nothing recorded"
            );
        }
        drain_pending_edges(&ns, &pe, &oc, TASK_B).await;
        assert!(pe.lock().await.is_empty(), "given up");
        let st = state.lock().await;
        assert_eq!(st.typed_edges_in(TypedEdgeState::Refused).len(), 1);
        assert!(st.status_notice().unwrap().contains("kept failing"));
    }

    fn typed_row_seq(
        from: &str,
        to: &str,
        kind: &str,
        seq: i64,
    ) -> Box<nodespace_sync::pull::supabase::SupabaseRelationship> {
        Box::new(
            serde_json::from_value(serde_json::json!({
                "id": nodespace_sync::push::supabase::edge_id(from, to, kind),
                "in_node": from, "out_node": to, "relationship_type": kind,
                "properties": {}, "sync_seq": seq,
            }))
            .unwrap(),
        )
    }

    const OWNER_A: &str = "00000000-0000-4000-8000-000000c10001";
    const OWNER_B: &str = "00000000-0000-4000-8000-000000c10002";
    const OWNED: &str = "00000000-0000-4000-8000-000000c10003";

    /// Three notes and two one-valued relationships: `owns` (an item has one owner, reverse
    /// cardinality one) and `assigned` (an owner has one item, forward cardinality one).
    async fn one_valued_env() -> (
        Arc<NodeService>,
        Arc<Mutex<PendingEdges>>,
        Arc<Mutex<SyncStateManager>>,
        OrderCache,
        tempfile::TempDir,
    ) {
        let (ns, pe, state, oc, dir) = typed_env().await;
        for id in [OWNER_A, OWNER_B, OWNED] {
            make_node(&ns, id, "text").await;
        }
        for (name, forward, reverse) in [("owns", "many", "one"), ("assigned", "one", "many")] {
            nodespace_core::schema::handle_update_schema(
                &ns,
                serde_json::json!({ "schema_id": "text", "add_relationships": [{
                    "name": name, "targetType": "text", "direction": "out",
                    "cardinality": forward, "reverseName": format!("{name}_rev"),
                    "reverseCardinality": reverse }] }),
            )
            .await
            .unwrap();
        }
        (ns, pe, state, oc, dir)
    }

    async fn owners_of(ns: &Arc<NodeService>, kind: &str) -> Vec<String> {
        let mut held = Vec::new();
        for owner in [OWNER_A, OWNER_B] {
            if held_props(ns, owner, kind, OWNED).await.is_some() {
                held.push(owner.to_string());
            }
        }
        held
    }

    /// Two devices set different owners; the workspace holds both rows. Whatever order they
    /// reach this device in, the row with the higher `sync_seq` is the one held: every device
    /// converges on the newest.
    #[tokio::test]
    async fn two_values_of_a_one_valued_relationship_converge_on_the_newest_in_any_order() {
        for older_first in [true, false] {
            let (ns, pe, state, oc, _dir) = one_valued_env().await;
            let rows = [
                typed_row_seq(OWNER_A, OWNED, "owns", 5),
                typed_row_seq(OWNER_B, OWNED, "owns", 9),
            ];
            let order: Vec<usize> = if older_first { vec![0, 1] } else { vec![1, 0] };
            for i in order {
                let applied = apply_change(
                    &ns,
                    &pe,
                    &oc,
                    RemoteApply::RelUpsert {
                        rel: rows[i].clone(),
                    },
                )
                .await
                .unwrap();
                assert!(applied.durable);
            }
            assert_eq!(
                owners_of(&ns, "owns").await,
                vec![OWNER_B.to_string()],
                "older_first={older_first}"
            );
            // The row that lost is not recorded as held, so no reconcile reads it as removed here.
            let st = state.lock().await;
            let lost = nodespace_sync::push::supabase::edge_id(OWNER_A, OWNED, "owns");
            assert!(st.typed_edge(&lost).is_none(), "older_first={older_first}");
            let won = nodespace_sync::push::supabase::edge_id(OWNER_B, OWNED, "owns");
            assert_eq!(st.typed_edge(&won).unwrap().seq, 9);
        }
    }

    /// The same for a relationship that holds one target per source.
    #[tokio::test]
    async fn a_forward_one_valued_relationship_keeps_the_newest_target() {
        let (ns, pe, _state, oc, _dir) = one_valued_env().await;
        for (target, seq) in [(OWNER_B, 9), (OWNED, 5)] {
            apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row_seq(OWNER_A, target, "assigned", seq),
                },
            )
            .await
            .unwrap();
        }
        assert!(held_props(&ns, OWNER_A, "assigned", OWNER_B)
            .await
            .is_some());
        assert!(held_props(&ns, OWNER_A, "assigned", OWNED).await.is_none());
    }

    /// A value made here and not delivered yet will be sent after the workspace's row, so it
    /// is the newer one: the pulled row does not replace it.
    #[tokio::test]
    async fn a_value_made_here_and_not_delivered_wins_over_a_pulled_row() {
        let (ns, pe, state, oc, _dir) = one_valued_env().await;
        ns.create_relationship(OWNER_A, "owns", OWNED, serde_json::json!({}))
            .await
            .unwrap();
        state.lock().await.set_typed_edge(&TypedEdge::new(
            OWNER_A,
            OWNED,
            "owns",
            TypedEdgeState::Owed,
        ));
        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row_seq(OWNER_B, OWNED, "owns", 99),
            },
        )
        .await
        .unwrap();
        assert!(applied.durable);
        assert_eq!(owners_of(&ns, "owns").await, vec![OWNER_A.to_string()]);
    }

    /// A local edge with no record (made before Sync, or of a kind nothing has pushed) is not
    /// known to be newer than anything: the workspace's row replaces it, it does not block it.
    #[tokio::test]
    async fn a_local_edge_with_no_record_does_not_block_the_workspace_value() {
        let (ns, pe, _state, oc, _dir) = one_valued_env().await;
        ns.create_relationship(OWNER_A, "owns", OWNED, serde_json::json!({}))
            .await
            .unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row_seq(OWNER_B, OWNED, "owns", 3),
            },
        )
        .await
        .unwrap();
        assert_eq!(owners_of(&ns, "owns").await, vec![OWNER_B.to_string()]);
    }

    /// The workspace row set aside for a value made here is not lost for good: when the
    /// workspace refuses that value, the row is applied (the refused value is evicted and the
    /// workspace's value stands); when the value is delivered instead, the stale row is dropped.
    #[tokio::test]
    async fn a_superseded_row_is_applied_when_the_local_value_is_refused_and_dropped_when_delivered(
    ) {
        for delivered in [false, true] {
            let (ns, pe, state, oc, _dir) = one_valued_env().await;
            ns.create_relationship(OWNER_A, "owns", OWNED, serde_json::json!({ "mine": 1 }))
                .await
                .unwrap();
            state.lock().await.set_typed_edge(&TypedEdge::new(
                OWNER_A,
                OWNED,
                "owns",
                TypedEdgeState::Owed,
            ));
            let mut row = typed_row_seq(OWNER_B, OWNED, "owns", 99);
            row.properties = serde_json::json!({ "theirs": 1 });
            let applied = apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: row })
                .await
                .unwrap();
            assert!(applied.durable);
            assert_eq!(owners_of(&ns, "owns").await, vec![OWNER_A.to_string()]);
            let theirs = nodespace_sync::push::supabase::edge_id(OWNER_B, OWNED, "owns");
            assert_eq!(
                state.lock().await.typed_edge(&theirs).unwrap().state,
                TypedEdgeState::Superseded,
                "kept while the local value is undelivered"
            );
            // Nothing changes while the local value is still owed.
            assert_eq!(retry_parked_rows(&ns, &pe, &oc).await, 0);
            assert_eq!(owners_of(&ns, "owns").await, vec![OWNER_A.to_string()]);

            if delivered {
                state.lock().await.set_typed_edge(
                    &TypedEdge::new(OWNER_A, OWNED, "owns", TypedEdgeState::Synced).with_seq(120),
                );
                assert_eq!(retry_parked_rows(&ns, &pe, &oc).await, 0);
                assert_eq!(owners_of(&ns, "owns").await, vec![OWNER_A.to_string()]);
                assert!(
                    state.lock().await.typed_edge(&theirs).is_none(),
                    "stale, dropped"
                );
            } else {
                state.lock().await.set_typed_edge(&TypedEdge::refused(
                    OWNER_A,
                    OWNED,
                    "owns",
                    nodespace_sync::state::ACCESS_REFUSAL,
                ));
                assert_eq!(retry_parked_rows(&ns, &pe, &oc).await, 1);
                assert_eq!(owners_of(&ns, "owns").await, vec![OWNER_B.to_string()]);
                assert_eq!(
                    held_props(&ns, OWNER_B, "owns", OWNED).await,
                    Some(serde_json::json!({ "theirs": 1 }))
                );
                let st = state.lock().await;
                assert_eq!(
                    st.typed_edge(&theirs).unwrap().state,
                    TypedEdgeState::Synced
                );
            }
        }
    }

    /// A project and a person both declare `tasks` with one source per target: a project's row
    /// never evicts a person's assignee row (and the other way round); only a source of the same
    /// type competes.
    #[tokio::test]
    async fn only_a_source_of_the_same_type_competes_for_a_reverse_one_relationship() {
        let (ns, pe, _state, oc, _dir) = typed_env().await;
        let person_a = "00000000-0000-4000-8000-000000c20001";
        let person_b = "00000000-0000-4000-8000-000000c20002";
        let project = "00000000-0000-4000-8000-000000c20003";
        let task = "00000000-0000-4000-8000-000000c20004";
        for id in [person_a, person_b] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "person".into(),
                String::new(),
                serde_json::json!({ "person": { "first_name": "Ada" } }),
            ))
            .await
            .unwrap();
        }
        make_node(&ns, project, "project").await;
        make_node(&ns, task, "task").await;
        // The project's row has the highest order: it must not block the newer person's row.
        for (from, seq) in [(person_a, 5), (project, 50), (person_b, 9)] {
            apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row_seq(from, task, "tasks", seq),
                },
            )
            .await
            .unwrap();
            if from == project {
                assert!(
                    held_props(&ns, person_a, "tasks", task).await.is_some(),
                    "the project did not evict the assignee"
                );
            }
        }
        assert!(
            held_props(&ns, project, "tasks", task).await.is_some(),
            "the project stays"
        );
        assert!(
            held_props(&ns, person_b, "tasks", task).await.is_some(),
            "the newer person is the assignee"
        );
        assert!(
            held_props(&ns, person_a, "tasks", task).await.is_none(),
            "the older person was replaced"
        );
    }

    /// A many-valued relationship is not touched by any of this.
    #[tokio::test]
    async fn a_many_valued_relationship_keeps_every_value() {
        let (ns, pe, _state, oc, _dir) = one_valued_env().await;
        make_node(&ns, TASK_A, "task").await;
        make_node(&ns, TASK_B, "task").await;
        let third = "00000000-0000-4000-8000-000000c10004";
        make_node(&ns, third, "task").await;
        for (to, seq) in [(TASK_B, 9), (third, 5)] {
            apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row_seq(TASK_A, to, "blocks", seq),
                },
            )
            .await
            .unwrap();
        }
        assert!(held_props(&ns, TASK_A, "blocks", TASK_B).await.is_some());
        assert!(held_props(&ns, TASK_A, "blocks", third).await.is_some());
    }

    /// What a local store error says about a typed edge: a missing end waits, a refusal of the
    /// edge as it stands is shown and retried when a schema changes, and anything else (busy,
    /// a failed transaction) says nothing about the edge and is tried again.
    #[test]
    fn a_local_store_error_is_classified_by_what_it_says_about_the_edge() {
        assert_eq!(
            classify_typed_error(&NodeServiceError::node_not_found("x")),
            TypedError::MissingEnd
        );
        assert_eq!(
            classify_typed_error(&NodeServiceError::invalid_update("not declared")),
            TypedError::Declined
        );
        for transient in [
            NodeServiceError::QueryFailed("database is locked".into()),
            NodeServiceError::TransactionFailed {
                context: "busy".into(),
            },
        ] {
            assert_eq!(classify_typed_error(&transient), TypedError::Transient);
        }
    }

    /// Past the cap, the typed edges waiting for an end that never arrives give up: the
    /// oldest is recorded as not applied and shown, and the buffer stays bounded.
    #[tokio::test]
    async fn typed_edges_waiting_for_an_end_that_never_arrives_are_bounded_and_shown() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        for i in 0..=MAX_PENDING_TYPED_EDGES {
            let target = format!("00000000-0000-4000-8000-{:012x}", 0xe00000 + i);
            let applied = apply_change(
                &ns,
                &pe,
                &oc,
                RemoteApply::RelUpsert {
                    rel: typed_row(TASK_A, &target, "blocks", serde_json::json!({})),
                },
            )
            .await
            .unwrap();
            assert!(!applied.durable);
        }
        let held = pe
            .lock()
            .await
            .iter()
            .filter(|e| matches!(e, PendingEdge::Typed { .. }))
            .count();
        assert_eq!(held, MAX_PENDING_TYPED_EDGES);
        let st = state.lock().await;
        let refused = st.typed_edges_in(TypedEdgeState::Refused);
        assert_eq!(refused.len(), 1, "the oldest gave up");
        assert!(refused[0].is_apply_refusal());
        assert!(st.status_notice().unwrap().contains("has not arrived"));
    }

    /// An edge made here and not delivered yet (or removed here and the delete not
    /// delivered) is not undone by a pull of the workspace's older row.
    #[tokio::test]
    async fn a_pull_does_not_undo_a_typed_edge_change_still_owed_to_the_workspace() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        make_node(&ns, TASK_B, "task").await;
        state.lock().await.set_typed_edge(&TypedEdge::new(
            TASK_A,
            TASK_B,
            "blocks",
            TypedEdgeState::RemovalOwed,
        ));
        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(TASK_A, TASK_B, "blocks", serde_json::json!({})),
            },
        )
        .await
        .unwrap();
        assert!(applied.durable);
        assert!(held_props(&ns, TASK_A, "blocks", TASK_B).await.is_none());
    }

    /// The owner's `has_role` edge and the settings singleton's edges are never applied
    /// from the workspace, whatever it sends.
    #[tokio::test]
    async fn a_device_only_edge_row_is_never_applied() {
        let (ns, pe, state, oc, _dir) = typed_env().await;
        make_node(&ns, TASK_A, "task").await;
        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelUpsert {
                rel: typed_row(
                    TASK_A,
                    "database-settings-singleton",
                    "blocks",
                    serde_json::json!({}),
                ),
            },
        )
        .await
        .unwrap();
        assert!(applied.durable);
        assert!(state.lock().await.typed_edge_ids().is_empty());
    }

    /// A mixed page: some `member_of` edges have both endpoints present, one is
    /// missing its member. The present ones bulk-land, the missing one defers to
    /// `pending_edges` (it does NOT roll the whole page back to per-row), and once
    /// its member node arrives `drain_pending_edges` applies it. Guards the FK-
    /// resilient bulk against the "one racing edge forces slow per-row" trickle.
    #[tokio::test]
    async fn cold_rel_sweep_defers_member_of_with_missing_endpoint() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // Present member; the second member ("00000000-0000-4000-8000-000000b00011") hasn't landed yet.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00012".into(),
            "text".into(),
            "here".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let member_of = |member: &str, id: &str, seq: i64| RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "in_node": "00000000-0000-4000-8000-000000b00001",   // cloud: in = collection
                    "out_node": member,  // cloud: out = member
                    "relationship_type": "member_of",
                    "properties": {},
                    "sync_seq": seq,
                }))
                .unwrap(),
            ),
        };
        let applies = vec![
            member_of(
                "00000000-0000-4000-8000-000000b00012",
                "00000000-0000-4000-8000-000000b0001b",
                5,
            ),
            member_of(
                "00000000-0000-4000-8000-000000b00011",
                "00000000-0000-4000-8000-000000b0001c",
                8,
            ),
        ];

        let ok = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &applies).await;
        assert_eq!(
            ok,
            ColdRelSweep::Deferred {
                first_deferred_seq: 8
            },
            "a single missing-endpoint edge defers (reporting its seq) rather than dropping the page to full per-row"
        );

        // The present edge landed via the bulk; the missing one is buffered.
        let members = ns
            .get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
            .await
            .unwrap();
        assert_eq!(
            members.iter().map(|m| m.id.clone()).collect::<Vec<_>>(),
            vec!["00000000-0000-4000-8000-000000b00012".to_string()],
            "only the both-endpoints-present member bulk-landed"
        );
        assert_eq!(pe.lock().await.len(), 1, "the racing edge is deferred");

        // The missing member node finally arrives → draining re-applies its edge.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00011".into(),
            "text".into(),
            "arrived".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        drain_pending_edges(&ns, &pe, &oc, "00000000-0000-4000-8000-000000b00011").await;

        let members = ns
            .get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
            .await
            .unwrap();
        let mut ids: Vec<String> = members.into_iter().map(|m| m.id).collect();
        ids.sort();
        assert_eq!(
            ids,
            vec![
                "00000000-0000-4000-8000-000000b00011".to_string(),
                "00000000-0000-4000-8000-000000b00012".to_string()
            ],
            "the deferred edge is applied once its member lands"
        );
        assert!(
            pe.lock().await.is_empty(),
            "the buffer is drained after the endpoint arrives"
        );
    }

    /// Restart-durability guard: when a sweep defers a member_of edge (its endpoint is
    /// still trickling in), the cursor advance the caller derives must stay STRICTLY
    /// BELOW that edge's `sync_seq` — even when a present-endpoint edge on the same page
    /// carries a HIGHER seq. Advancing to the page max would jump past the in-memory-only
    /// deferred edge, and a restart before it drains would lose it forever (never
    /// re-pulled). This exercises `cold_rel_cursor_advance`, the exact function
    /// `reconnect.rs` uses to turn the sweep outcome into a cursor move.
    #[tokio::test]
    async fn cold_rel_sweep_deferred_cursor_holds_before_deferred_edge() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00012".into(),
            "text".into(),
            "here".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        // The present edge carries a HIGHER seq (10) than the deferred one (7): a naive
        // advance to the page max (10) would skip past the buffered edge at 7.
        let present_seq: u64 = 10;
        let deferred_seq: u64 = 7;
        let member_of = |member: &str, id: &str, seq: u64| RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "in_node": "00000000-0000-4000-8000-000000b00001",
                    "out_node": member,
                    "relationship_type": "member_of",
                    "properties": {},
                    "sync_seq": seq,
                }))
                .unwrap(),
            ),
        };
        let applies = vec![
            member_of(
                "00000000-0000-4000-8000-000000b00012",
                "00000000-0000-4000-8000-000000b0001b",
                present_seq,
            ),
            member_of(
                "00000000-0000-4000-8000-000000b00011",
                "00000000-0000-4000-8000-000000b0001c",
                deferred_seq,
            ),
        ];

        let outcome = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &applies).await;
        assert_eq!(
            outcome,
            ColdRelSweep::Deferred {
                first_deferred_seq: deferred_seq
            },
            "the sweep reports the earliest deferred edge's seq"
        );

        // The caller advances to at most one below the deferred edge (page max is 10).
        let advance = cold_rel_cursor_advance(&outcome, Some(present_seq));
        assert_eq!(
            advance,
            Some(deferred_seq - 1),
            "cursor holds one below the deferred edge, not at the page max"
        );
        assert!(
            advance.unwrap() < deferred_seq,
            "the advanced cursor must stay BEFORE the deferred edge so a restart re-pulls it"
        );
    }

    /// A member_of edge buffered for a member that turns out to be a NON-ROOT content
    /// node must be DROPPED when it drains, not re-buffered. The store permanently
    /// refuses it (ADR-059 §2), so re-buffering would loop forever; dropping keeps the
    /// drain path from wedging. Composes with the permanent/transient classification.
    #[tokio::test]
    async fn drain_drops_permanently_rejected_member_of() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b0000c".into(),
            "text".into(),
            "a parent".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00005".into(),
            "text".into(),
            "a child".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // The child is filed under a parent → non-root → cannot hold a direct member_of.
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00005",
            "00000000-0000-4000-8000-000000b0000c",
            InsertPosition::End,
        )
        .await
        .unwrap();

        // Simulate the buffered edge (as the cold sweep would have deferred it before
        // the child's parent edge landed).
        pe.lock().await.push(PendingEdge::MemberOf {
            member: "00000000-0000-4000-8000-000000b00005".into(),
            collection: "00000000-0000-4000-8000-000000b00001".into(),
        });

        // Draining now re-attempts the edge; the store permanently rejects it.
        drain_pending_edges(&ns, &pe, &oc, "00000000-0000-4000-8000-000000b00005").await;

        assert!(
            pe.lock().await.is_empty(),
            "a permanently-rejected member_of edge is dropped on drain, not re-buffered"
        );
        assert!(
            ns.get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
                .await
                .unwrap()
                .is_empty(),
            "the non-root member is not added to the collection"
        );
    }

    /// A membership that arrived before its member and was buffered is recorded as a
    /// cloud edge when it finally attaches, so a later bare delete or an offline
    /// removal can be told from a membership that never synced.
    #[tokio::test]
    async fn a_drained_member_of_edge_is_recorded_as_a_cloud_edge() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let coll = "00000000-0000-4000-8000-000000b00001";
        let member = "00000000-0000-4000-8000-000000b00010";
        for (id, ty) in [(coll, "collection"), (member, "text")] {
            ns.create_node(Node::new_with_id(
                id.into(),
                ty.into(),
                "x".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        pe.lock().await.push(PendingEdge::MemberOf {
            member: member.into(),
            collection: coll.into(),
        });

        drain_pending_edges(&ns, &pe, &oc, member).await;

        let id = nodespace_sync::push::postgrest::member_of_edge_id(coll, member);
        assert_eq!(
            resolve_edge_endpoint(&oc, &id).await,
            Some((coll.to_string(), member.to_string()))
        );
    }

    /// A present-endpoint NON-ROOT member (it has a `has_child` parent) must still be
    /// permanently rejected — the endpoint pre-filter does not bypass ADR-059 §2. The
    /// bulk rolls back and the sweep returns `false`, handing the page to the per-row
    /// fallback whose `apply_change` classification skips the edge and advances the
    /// cursor (composition with the permanent/transient split), leaving it unwritten.
    #[tokio::test]
    async fn cold_rel_sweep_member_of_non_root_bails_to_per_row() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00001".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b0000c".into(),
            "text".into(),
            "a parent".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00005".into(),
            "text".into(),
            "a child".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // The child is filed under a parent → non-root → cannot be a direct member.
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00005",
            "00000000-0000-4000-8000-000000b0000c",
            InsertPosition::End,
        )
        .await
        .unwrap();

        let non_root = RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "00000000-0000-4000-8000-000000b0001b",
                    "in_node": "00000000-0000-4000-8000-000000b00001",
                    "out_node": "00000000-0000-4000-8000-000000b00005",
                    "relationship_type": "member_of",
                    "properties": {},
                    "sync_seq": 5,
                }))
                .unwrap(),
            ),
        };
        let ok = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &[non_root]).await;
        assert_eq!(
            ok,
            ColdRelSweep::FellBack,
            "a present-endpoint non-root member still hits the permanent rejection and bails to per-row"
        );
        assert!(
            pe.lock().await.is_empty(),
            "a permanently-rejected edge is not buffered — the per-row path skips it"
        );
        // The bulk rolled back, so nothing was written; the per-row fallback (run by
        // the caller) is what skips the edge and advances the cursor.
        assert!(
            ns.get_related_nodes("00000000-0000-4000-8000-000000b00001", "member_of", "in")
                .await
                .unwrap()
                .is_empty(),
            "the offending edge is not written by the bulk"
        );
    }

    // Two valid node ids (UUIDs — `is_valid_node_id` accepts UUIDs and dates), so
    // the `nodespace://` markers in test content are extracted as real mentions.
    const SRC_ID: &str = "11111111-1111-4111-8111-111111111111";
    const TGT_ID: &str = "22222222-2222-4222-8222-222222222222";

    async fn sync_ns(dir: &std::path::Path) -> Arc<NodeService> {
        let mut store = Arc::new(
            SqliteStore::new(dir.join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ))
    }

    fn node_upsert_with_content(id: &str, content: &str) -> RemoteApply {
        use nodespace_sync::pull::supabase::SupabaseNode;
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value::<SupabaseNode>(serde_json::json!({
                    "id": id,
                    "node_type": "text",
                    "properties": {},
                    "content": content,
                    "version": 1,
                }))
                .unwrap(),
            ),
        }
    }

    /// A mention whose target lands AFTER its source (a higher `sync_seq`, applied
    /// on a later page) is skipped at source-apply time — `create_mention` fails
    /// its endpoint-exists check — so a cold-pulled device shows the source with an
    /// empty cross-reference and the target with an empty backlink. The mentions
    /// reconcile sweep, run once every replayed endpoint is present, must create
    /// the previously-skipped mention so BOTH the outgoing link and the target's
    /// backlink appear.
    #[tokio::test]
    async fn mentions_sweep_creates_backlink_when_target_lands_after_source() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let content = format!("See [Target](nodespace://{TGT_ID}) for details");

        // Source lands first; its mention target is not present yet.
        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            content.clone(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // The per-node reconcile at apply time cannot create the mention — target
        // absent — exactly the durability gap that empties cross-references.
        reconcile_mentions(&ns, SRC_ID, &content).await;
        assert!(
            ns.get_mentions(SRC_ID).await.unwrap().is_empty(),
            "mention is skipped while the target is absent"
        );

        // The target lands on a later replay page.
        ns.create_node(Node::new_with_id(
            TGT_ID.into(),
            "text".into(),
            "Target doc".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        // The sweep re-derives mentions for the batch now that both endpoints exist.
        reconcile_mentions_sweep(
            &ns,
            &[
                node_upsert_with_content(SRC_ID, &content),
                node_upsert_with_content(TGT_ID, "Target doc"),
            ],
        )
        .await;

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()],
            "the sweep creates the outgoing mention edge"
        );
        assert_eq!(
            ns.get_mentioned_by(TGT_ID).await.unwrap(),
            vec![SRC_ID.to_string()],
            "the target's backlink now appears on the cold-pulled device"
        );
    }

    /// The sweep is idempotent: a re-run over an already-complete mention set is a
    /// no-op (no duplicate edge, no error), and it ignores nodes that carry no
    /// `nodespace://` marker and tombstoned upserts.
    #[tokio::test]
    async fn mentions_sweep_is_idempotent_and_skips_markerless_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let content = format!("Ref [T](nodespace://{TGT_ID})");

        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            content.clone(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            TGT_ID.into(),
            "text".into(),
            "plain content, no markers".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let batch = [
            node_upsert_with_content(SRC_ID, &content),
            node_upsert_with_content(TGT_ID, "plain content, no markers"),
        ];
        reconcile_mentions_sweep(&ns, &batch).await;
        reconcile_mentions_sweep(&ns, &batch).await; // second pass must not duplicate

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()],
            "still exactly one mention after a repeated sweep"
        );
        // The markerless target node was never scanned for outgoing mentions.
        assert!(ns.get_mentions(TGT_ID).await.unwrap().is_empty());
    }

    /// LWW-local-wins: when a newer LOCAL edit won the apply (the batched apply
    /// skipped the write and kept local content), the sweep must derive mentions
    /// from the ACTUAL LOCAL content — not the older cloud content on the
    /// `RemoteApply` — or it would delete a mention the winning local content still
    /// references. Concrete: B offline-added `nodespace://Y` (newer, unpushed); the
    /// cloud row still references only `nodespace://X`. The sweep must keep the
    /// local mention to Y. (Fails against a batch-content sweep, passes with the
    /// local-content fix.)
    #[tokio::test]
    async fn mentions_sweep_keeps_local_mention_when_local_edit_won_lww() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let other = "33333333-3333-4333-8333-333333333333"; // the cloud's "X"
        let local_content = format!("Newer local edit ref [Y](nodespace://{TGT_ID})");

        // The winning local content references Y; both endpoints present locally.
        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            local_content.clone(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            TGT_ID.into(),
            "text".into(),
            "00000000-0000-4000-8000-000000b00013".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            other.into(),
            "text".into(),
            "X".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_mention(SRC_ID, TGT_ID).await.unwrap();

        // The sweep batch carries the OLDER cloud content for src (references X, not
        // Y) — the row the apply skipped because local was newer.
        let cloud_content = format!("Older cloud content ref [X](nodespace://{other})");
        reconcile_mentions_sweep(&ns, &[node_upsert_with_content(SRC_ID, &cloud_content)]).await;

        // B's valid local mention to Y must SURVIVE (deriving from local content),
        // and the sweep must NOT fabricate a mention to X that local content dropped.
        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()],
            "local-won mention to Y survives; stale cloud mention to X is not created"
        );
        assert_eq!(
            ns.get_mentioned_by(TGT_ID).await.unwrap(),
            vec![SRC_ID.to_string()],
            "Y's backlink is preserved under LWW-local-wins"
        );
    }

    /// Mention REMOVAL is content-derived: when a source's content drops its
    /// `nodespace://` marker, `reconcile_mentions` (run on every node upsert)
    /// deletes the local mention edge so the stale cross-reference / backlink is
    /// removed on the receiving device. This is the delete half of mention
    /// replication — no cloud edge is involved.
    #[tokio::test]
    async fn reconcile_mentions_removes_edge_when_content_drops_marker() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let content = format!("Ref [T](nodespace://{TGT_ID})");

        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            content.clone(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            TGT_ID.into(),
            "text".into(),
            "Target".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_mention(SRC_ID, TGT_ID).await.unwrap();
        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );

        // The source's content no longer references the target → the mention (and
        // the target's backlink) must be removed.
        reconcile_mentions(&ns, SRC_ID, "the reference was deleted").await;
        assert!(
            ns.get_mentions(SRC_ID).await.unwrap().is_empty(),
            "outgoing mention removed when the marker leaves the content"
        );
        assert!(
            ns.get_mentioned_by(TGT_ID).await.unwrap().is_empty(),
            "the target's backlink is cleared too"
        );
    }

    /// The live path: a note and the note it links to arrive as two separate
    /// changes, the source first (an import's documents reach a device in the order
    /// the cloud stored them, so a link into a later document finds no target when
    /// its source lands). The link must appear once the target lands, without the
    /// source being edited again or a reconnect replay.
    #[tokio::test]
    async fn a_mention_into_a_note_that_lands_later_appears_on_the_live_path() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let content = format!("See [Target](nodespace://{TGT_ID}) for details");

        apply_change(&ns, &pe, &oc, node_upsert_with_content(SRC_ID, &content))
            .await
            .unwrap();
        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
        apply_change(
            &ns,
            &pe,
            &oc,
            node_upsert_with_content(TGT_ID, "Target doc"),
        )
        .await
        .unwrap();

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()],
            "the link is created when its target lands"
        );
        assert_eq!(
            ns.get_mentioned_by(TGT_ID).await.unwrap(),
            vec![SRC_ID.to_string()]
        );
    }

    /// The same ordering through the batched apply a catch-up page takes: the source's
    /// page commits first, the target's page after.
    #[tokio::test]
    async fn a_mention_into_a_note_on_a_later_page_appears_on_the_batched_path() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let content = format!("See [Target](nodespace://{TGT_ID}) for details");

        apply_node_upserts_batched(&ns, &pe, &oc, &[node_upsert_with_content(SRC_ID, &content)])
            .await;
        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
        apply_node_upserts_batched(&ns, &pe, &oc, &[node_upsert_with_content(TGT_ID, "Target")])
            .await;

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );
    }

    fn mention_edge_id() -> String {
        nodespace_sync::push::supabase::edge_id(SRC_ID, TGT_ID, "mentions")
    }

    fn mention_rel() -> Box<nodespace_sync::pull::supabase::SupabaseRelationship> {
        Box::new(
            serde_json::from_value(serde_json::json!({
                "id": mention_edge_id(),
                "in_node": SRC_ID,
                "out_node": TGT_ID,
                "relationship_type": "mentions",
                "properties": {},
                "sync_seq": 7,
            }))
            .unwrap(),
        )
    }

    /// A source holding a marker whose target was not here at the time has no edge:
    /// the shape an import leaves on a device that never re-derived the source.
    async fn source_with_marker_and_no_edge(ns: &Arc<NodeService>) {
        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            format!("See [Target](nodespace://{TGT_ID}) for details"),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
    }

    async fn plain_target(ns: &Arc<NodeService>) {
        ns.create_node(Node::new_with_id(
            TGT_ID.into(),
            "text".into(),
            "Target".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    }

    /// A pulled mention edge is made when the receiver holds both nodes and the
    /// source's content holds the marker, and its id is recorded so a delete that
    /// carries only the id can be resolved.
    #[tokio::test]
    async fn a_pulled_mention_edge_is_made_when_both_nodes_and_the_marker_are_here() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        source_with_marker_and_no_edge(&ns).await;
        plain_target(&ns).await;

        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );
        assert_eq!(
            resolve_edge_endpoint(&oc, &mention_edge_id()).await,
            Some((SRC_ID.to_string(), TGT_ID.to_string()))
        );
    }

    /// An edge that reaches a device before its target is parked and made when the
    /// target lands, with no further edge from the cloud.
    #[tokio::test]
    async fn a_pulled_mention_edge_waits_for_its_target() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        source_with_marker_and_no_edge(&ns).await;

        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();
        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
        assert_eq!(waiting(&oc).await, 1, "the edge is parked");

        apply_change(&ns, &pe, &oc, node_upsert_with_content(TGT_ID, "Target"))
            .await
            .unwrap();

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );
        assert_eq!(waiting(&oc).await, 0);
    }

    /// An edge that reaches a device before its source is parked and made when the
    /// source's content lands.
    #[tokio::test]
    async fn a_pulled_mention_edge_waits_for_its_source() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        plain_target(&ns).await;

        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();
        assert!(ns.get_mentioned_by(TGT_ID).await.unwrap().is_empty());

        let content = format!("See [Target](nodespace://{TGT_ID}) for details");
        apply_change(&ns, &pe, &oc, node_upsert_with_content(SRC_ID, &content))
            .await
            .unwrap();

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );
        assert_eq!(waiting(&oc).await, 0, "nothing stays parked");
    }

    /// Content is the authority: an edge whose marker the source's content does not
    /// hold is not made, and a local edge the content does not support is dropped.
    #[tokio::test]
    async fn content_wins_over_a_pulled_mention_edge() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            "the reference was taken out".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        plain_target(&ns).await;
        // A stray local edge the content does not support.
        ns.create_mention(SRC_ID, TGT_ID).await.unwrap();

        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();

        assert!(
            ns.get_mentions(SRC_ID).await.unwrap().is_empty(),
            "the stray edge is dropped"
        );
        assert!(
            resolve_edge_endpoint(&oc, &mention_edge_id())
                .await
                .is_none(),
            "an edge that was not made is not recorded"
        );
    }

    /// An edge into a node this device does not hold is never made, even when a node
    /// of that id lands later without the marker in its source.
    #[tokio::test]
    async fn a_pulled_mention_edge_is_not_made_for_a_removed_endpoint() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        source_with_marker_and_no_edge(&ns).await;
        plain_target(&ns).await;
        let v = ns.get_node(TGT_ID).await.unwrap().unwrap().version;
        ns.delete_node(TGT_ID, v).await.unwrap();

        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();

        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
        assert!(ns.get_node(TGT_ID).await.unwrap().is_none());
    }

    /// The source's text no longer holds the marker, as after the edit that removed the
    /// mention reached this device.
    async fn drop_the_marker(ns: &Arc<NodeService>) {
        let v = ns.get_node(SRC_ID).await.unwrap().unwrap().version;
        ns.update_node(
            SRC_ID,
            v,
            nodespace_core::NodeUpdate::new()
                .with_content("the reference was taken out".to_string()),
        )
        .await
        .unwrap();
    }

    /// A delete that carries only the edge id finds the edge through the recorded
    /// endpoints and removes it here.
    #[tokio::test]
    async fn a_mention_edge_delete_by_id_resolves_through_the_recorded_endpoints() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        source_with_marker_and_no_edge(&ns).await;
        plain_target(&ns).await;
        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();
        assert_eq!(ns.get_mentions(SRC_ID).await.unwrap().len(), 1);
        drop_the_marker(&ns).await;
        ns.create_mention(SRC_ID, TGT_ID).await.unwrap();

        apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelDeleteById {
                id: mention_edge_id(),
            },
        )
        .await
        .unwrap();

        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
        assert!(resolve_edge_endpoint(&oc, &mention_edge_id())
            .await
            .is_none());
    }

    /// A delete row that names its endpoints removes the edge as well.
    #[tokio::test]
    async fn a_mention_edge_delete_row_removes_the_local_edge() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        source_with_marker_and_no_edge(&ns).await;
        plain_target(&ns).await;
        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();

        drop_the_marker(&ns).await;
        ns.create_mention(SRC_ID, TGT_ID).await.unwrap();

        apply_change(&ns, &pe, &oc, RemoteApply::RelDelete { rel: mention_rel() })
            .await
            .unwrap();

        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
    }

    /// Content is the authority: while the source's text still holds the marker, a
    /// delete of the edge from the cloud leaves the local edge.
    #[tokio::test]
    async fn a_mention_edge_delete_leaves_the_edge_while_the_marker_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        source_with_marker_and_no_edge(&ns).await;
        plain_target(&ns).await;
        apply_change(&ns, &pe, &oc, RemoteApply::RelUpsert { rel: mention_rel() })
            .await
            .unwrap();

        apply_change(&ns, &pe, &oc, RemoteApply::RelDelete { rel: mention_rel() })
            .await
            .unwrap();

        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );
    }

    const TGT2_ID: &str = "33333333-3333-4333-8333-333333333333";
    const SRC2_ID: &str = "44444444-4444-4444-8444-444444444444";

    fn fresh_cache() -> OrderCache {
        Arc::new(Mutex::new(EdgeCache::default()))
    }

    async fn waiting(oc: &OrderCache) -> usize {
        oc.lock().await.pending_mentions.len
    }

    /// A waiting link follows what the source holds when the target lands: the source
    /// is edited here to drop the link after it started waiting, so the target landing
    /// must not bring the link back.
    #[tokio::test]
    async fn a_waiting_mention_is_not_made_after_its_source_dropped_the_link() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        let content = format!("See [Target](nodespace://{TGT_ID}) for details");

        apply_change(&ns, &pe, &oc, node_upsert_with_content(SRC_ID, &content))
            .await
            .unwrap();
        assert_eq!(waiting(&oc).await, 1, "the link waits for its target");
        let v = ns.get_node(SRC_ID).await.unwrap().unwrap().version;
        ns.update_node(
            SRC_ID,
            v,
            nodespace_core::NodeUpdate::new().with_content("no link any more".to_string()),
        )
        .await
        .unwrap();
        apply_change(&ns, &pe, &oc, node_upsert_with_content(TGT_ID, "Target"))
            .await
            .unwrap();

        assert!(ns.get_mentions(SRC_ID).await.unwrap().is_empty());
        assert!(ns.get_mentioned_by(TGT_ID).await.unwrap().is_empty());
        assert_eq!(waiting(&oc).await, 0);
    }

    /// A source deleted here while its link waited is forgotten, not kept for good.
    #[tokio::test]
    async fn a_waiting_mention_of_a_deleted_source_is_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        let two = format!("[a](nodespace://{TGT_ID}) [b](nodespace://{TGT2_ID})");

        apply_change(&ns, &pe, &oc, node_upsert_with_content(SRC_ID, &two))
            .await
            .unwrap();
        assert_eq!(waiting(&oc).await, 2);
        let v = ns.get_node(SRC_ID).await.unwrap().unwrap().version;
        ns.delete_node(SRC_ID, v).await.unwrap();
        apply_change(&ns, &pe, &oc, node_upsert_with_content(TGT_ID, "Target"))
            .await
            .unwrap();

        assert!(ns.get_node(SRC_ID).await.unwrap().is_none());
        assert_eq!(
            waiting(&oc).await,
            0,
            "the link to the other, still missing target is dropped with the source"
        );
    }

    #[tokio::test]
    async fn several_sources_waiting_on_one_target_are_all_linked() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        let content = format!("See [Target](nodespace://{TGT_ID})");

        for src in [SRC_ID, SRC2_ID] {
            apply_change(&ns, &pe, &oc, node_upsert_with_content(src, &content))
                .await
                .unwrap();
        }
        apply_change(&ns, &pe, &oc, node_upsert_with_content(TGT_ID, "Target"))
            .await
            .unwrap();

        let mut by = ns.get_mentioned_by(TGT_ID).await.unwrap();
        by.sort();
        assert_eq!(by, vec![SRC_ID.to_string(), SRC2_ID.to_string()]);
        assert_eq!(waiting(&oc).await, 0);
    }

    #[tokio::test]
    async fn one_source_with_several_missing_targets_gets_each_link_as_it_lands() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        let two = format!("[a](nodespace://{TGT_ID}) [b](nodespace://{TGT2_ID})");

        apply_change(&ns, &pe, &oc, node_upsert_with_content(SRC_ID, &two))
            .await
            .unwrap();
        assert_eq!(waiting(&oc).await, 2);
        apply_change(&ns, &pe, &oc, node_upsert_with_content(TGT_ID, "A"))
            .await
            .unwrap();
        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );
        assert_eq!(waiting(&oc).await, 1, "the other link still waits");
        apply_change(&ns, &pe, &oc, node_upsert_with_content(TGT2_ID, "B"))
            .await
            .unwrap();
        let mut got = ns.get_mentions(SRC_ID).await.unwrap();
        got.sort();
        assert_eq!(got, vec![TGT_ID.to_string(), TGT2_ID.to_string()]);
        assert_eq!(waiting(&oc).await, 0);
    }

    /// A link to an AI chat the pull keeps out can never be made, so it is not kept.
    #[tokio::test]
    async fn a_link_to_a_withheld_chat_is_not_registered() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let gate = ChatGate::by_type_only();
        gate.note_chat(TGT_ID);
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default().with_chat_gate(gate)));
        let content = format!("See [Chat](nodespace://{TGT_ID}) and [b](nodespace://{TGT2_ID})");

        apply_change(&ns, &pe, &oc, node_upsert_with_content(SRC_ID, &content))
            .await
            .unwrap();

        assert_eq!(
            waiting(&oc).await,
            1,
            "only the link to the ordinary missing note waits"
        );
        assert!(oc
            .lock()
            .await
            .pending_mentions
            .by_target
            .contains_key(TGT2_ID));
    }

    /// The local row kept its own newer text (the cloud version is older): its links
    /// derive from that text. The older cloud text has no link and must not delete it.
    #[tokio::test]
    async fn a_retained_local_row_keeps_its_mention_when_the_older_cloud_text_has_none() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = fresh_cache();
        ns.create_node(Node::new_with_id(
            TGT_ID.into(),
            "text".into(),
            "Target".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            "plain".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.update_node(
            SRC_ID,
            1,
            nodespace_core::NodeUpdate::new()
                .with_content(format!("now links [T](nodespace://{TGT_ID})")),
        )
        .await
        .unwrap();
        ns.create_mention(SRC_ID, TGT_ID).await.unwrap();

        // The cloud's version 1 is older than the local version 2.
        apply_change(&ns, &pe, &oc, node_upsert_with_content(SRC_ID, "plain"))
            .await
            .unwrap();

        assert_eq!(
            ns.get_node(SRC_ID).await.unwrap().unwrap().content,
            format!("now links [T](nodespace://{TGT_ID})")
        );
        assert_eq!(
            ns.get_mentions(SRC_ID).await.unwrap(),
            vec![TGT_ID.to_string()]
        );
    }

    /// A re-derive that shows the source no longer wants a link ends that wait.
    #[tokio::test]
    async fn a_rederive_that_drops_a_link_ends_its_wait() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let oc = fresh_cache();
        ns.create_node(Node::new_with_id(
            SRC_ID.into(),
            "text".into(),
            "x".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let two = format!("[a](nodespace://{TGT_ID}) [b](nodespace://{TGT2_ID})");
        reconcile_mentions_remembering(&ns, &oc, SRC_ID, &two).await;
        assert_eq!(waiting(&oc).await, 2);

        let one = format!("[b](nodespace://{TGT2_ID})");
        reconcile_mentions_remembering(&ns, &oc, SRC_ID, &one).await;

        assert_eq!(waiting(&oc).await, 1);
        assert!(!oc
            .lock()
            .await
            .pending_mentions
            .by_target
            .contains_key(TGT_ID));
    }

    #[test]
    fn the_unresolved_mention_buffer_is_bounded_evicts_and_warns_once() {
        let mut p = PendingMentions::default();
        p.add("t", "a");
        p.add("t", "a");
        p.add("t", "b");
        assert_eq!(p.len, 2);
        let mut taken = p.take("t");
        taken.sort();
        assert_eq!(taken, vec!["a".to_string(), "b".to_string()]);
        assert!(p.take("t").is_empty());
        assert_eq!(p.len, 0);
        for i in 0..MAX_PENDING_MENTIONS {
            p.add(&format!("t{i}"), "s");
        }
        assert_eq!(p.len, MAX_PENDING_MENTIONS);
        assert!(!p.warned_full);
        p.add("newest", "s");
        assert!(p.warned_full, "the first overflow warns");
        assert!(
            !p.by_target.contains_key("t0") && p.by_target.contains_key("t1"),
            "the oldest link is the one dropped"
        );
        for i in 0..100 {
            p.add(&format!("n{i}"), "s");
        }
        assert_eq!(p.len, MAX_PENDING_MENTIONS, "still capped, not blocked");
        assert!(
            p.by_target.contains_key("n99"),
            "the newest link is kept; an old one made room"
        );
        // Both indexes agree.
        let by_source: usize = p.by_source.values().map(|t| t.len()).sum();
        assert_eq!(by_source, p.len);
        assert_eq!(p.order.len(), p.len);
        assert_eq!(p.seq_of.len(), p.len);
        // Draining below the cap re-arms the warning.
        let _ = p.take("newest");
        assert!(!p.warned_full);
    }

    // ---- possible-duplicate convergence indicator (ADR-065) ----

    /// A remote `person` upsert with the given id and email, as the pull path decodes it.
    fn person_upsert(id: &str, name: &str, email: &str, version: i64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "node_type": "person",
                    "content": "",
                    "properties": { "person": { "first_name": name, "email": email } },
                    "version": version,
                }))
                .unwrap(),
            ),
        }
    }

    /// The acceptance criterion: two persons sharing a unique email, applied via the
    /// pull path, BOTH land and every apply returns `Ok(true)` (cursor advances). A
    /// uniqueness collision must NEVER reject, skip, or roll back a synced write —
    /// mirroring two offline devices converging with both nodes present.
    #[tokio::test]
    async fn convergence_never_rejects_duplicate_upsert() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        let first = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            person_upsert(
                "00000000-0000-4000-8000-000000b0001d",
                "Alice",
                "a@x.com",
                1,
            ),
        )
        .await;
        let second = apply_change(
            &ns,
            &pending_edges,
            &order_cache,
            person_upsert(
                "00000000-0000-4000-8000-000000b0001e",
                "Alice (dup)",
                "a@x.com",
                1,
            ),
        )
        .await;

        assert_eq!(
            first.map(|a| a.durable),
            Ok(true),
            "first duplicate applies + advances cursor"
        );
        assert_eq!(
            second.map(|a| a.durable),
            Ok(true),
            "the colliding duplicate ALSO applies + advances cursor — never rejected"
        );
        assert!(
            ns.get_node("00000000-0000-4000-8000-000000b0001d")
                .await
                .unwrap()
                .is_some(),
            "first persists"
        );
        assert!(
            ns.get_node("00000000-0000-4000-8000-000000b0001e")
                .await
                .unwrap()
                .is_some(),
            "the colliding duplicate persists too — both nodes present"
        );
    }

    // ---- a pulled duplicate is journaled at apply time ----------------------

    const EXISTING_ALICE: &str = "00000000-0000-4000-8000-000000b00016";
    const PULLED_ALICE: &str = "00000000-0000-4000-8000-000000b00007";

    async fn create_local_alice(ns: &Arc<NodeService>) {
        ns.create_node(Node::new_with_id(
            EXISTING_ALICE.into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "first_name": "Alice", "email": "a@x.com" } }),
        ))
        .await
        .unwrap();
    }

    /// Every open unique-field collision record in the local journal.
    async fn collision_records(
        ns: &Arc<NodeService>,
    ) -> Vec<nodespace_core::models::ConflictRecord> {
        ns.list_conflicts(
            Some(nodespace_core::models::ConflictStatus::Open),
            Some(nodespace_core::models::ConflictKind::UniqueFieldCollision),
            None,
        )
        .await
        .unwrap()
    }

    fn assert_alice_record(rec: &nodespace_core::models::ConflictRecord) {
        let mut ids = rec.node_ids.clone();
        ids.sort();
        let mut want = vec![EXISTING_ALICE.to_string(), PULLED_ALICE.to_string()];
        want.sort();
        assert_eq!(ids, want, "the record names both participants");
        assert_eq!(rec.detail["node_type"], "person");
        assert_eq!(rec.detail["field"], "email");
        assert_eq!(rec.detail["value"], "a@x.com");
    }

    /// A node pulled one at a time that collides with an existing local node on a
    /// unique field is journaled during the apply, once; applying the same row
    /// again adds no second record.
    #[tokio::test]
    async fn per_row_pull_of_a_duplicate_journals_one_record_at_apply() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        create_local_alice(&ns).await;
        // The local create journals nothing: there is no second node yet.
        assert!(collision_records(&ns).await.is_empty());

        for _ in 0..2 {
            apply_change(
                &ns,
                &pe,
                &oc,
                person_upsert(PULLED_ALICE, "Alice (dup)", "a@x.com", 1),
            )
            .await
            .unwrap();
        }
        let records = collision_records(&ns).await;
        assert_eq!(records.len(), 1, "one record, however often it is applied");
        assert_alice_record(&records[0]);
    }

    /// The reconnect fast path (batched replay) journals a pulled duplicate too:
    /// one colliding with a local node and one colliding with another node of the
    /// same page. Re-applying the page adds no record.
    #[tokio::test]
    async fn batched_pull_of_a_duplicate_journals_one_record_at_apply() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        create_local_alice(&ns).await;

        let page = |rows: Vec<(&str, &str, &str)>| -> Vec<RemoteApply> {
            rows.into_iter()
                .enumerate()
                .map(|(i, (id, name, email))| {
                    let mut c = person_upsert(id, name, email, 1);
                    if let RemoteApply::NodeUpsert { node } = &mut c {
                        node.sync_seq = 10 + i as i64;
                    }
                    c
                })
                .collect()
        };
        let rows = vec![
            (PULLED_ALICE, "Alice (dup)", "a@x.com"),
            ("00000000-0000-4000-8000-000000c0001e", "Bob", "b@x.com"),
            (
                "00000000-0000-4000-8000-000000c0001f",
                "Bob (dup)",
                "B@x.com",
            ),
        ];
        for pass in 0..2 {
            let out = apply_node_upserts_batched(&ns, &pe, &oc, &page(rows.clone())).await;
            assert!(!out.halted, "a uniqueness collision never halts the page");
            if pass == 0 {
                // Two colliding rows of one page each find the other; the record is
                // still written once, so it counts one occurrence, as per-row does.
                let first = collision_records(&ns).await;
                assert!(
                    first.iter().all(|r| r.occurrences == 1),
                    "first apply counts one occurrence: {first:?}"
                );
            }
        }
        let records = collision_records(&ns).await;
        assert_eq!(
            records.len(),
            2,
            "one record per colliding pair: {records:?}"
        );
        let alice = records
            .iter()
            .find(|r| r.node_ids.contains(&PULLED_ALICE.to_string()))
            .expect("the pull-vs-local collision is journaled");
        assert_alice_record(alice);
        assert!(
            records.iter().any(|r| r
                .node_ids
                .contains(&"00000000-0000-4000-8000-000000c0001f".to_string())
                && r.node_ids
                    .contains(&"00000000-0000-4000-8000-000000c0001e".to_string())),
            "the within-page collision (case-insensitive) is journaled"
        );
    }

    /// A person already held locally whose email, in a newer cloud row of a batched
    /// page, changes to another local person's is journaled: the update branch scans
    /// too.
    #[tokio::test]
    async fn batched_pull_that_updates_a_row_into_a_duplicate_journals_it() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        create_local_alice(&ns).await;
        ns.create_node(Node::new_with_id(
            PULLED_ALICE.into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "first_name": "Al", "email": "al@x.com" } }),
        ))
        .await
        .unwrap();
        assert!(collision_records(&ns).await.is_empty());

        let mut row = person_upsert(PULLED_ALICE, "Alice (dup)", "a@x.com", 5);
        if let RemoteApply::NodeUpsert { node } = &mut row {
            node.sync_seq = 10;
        }
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &[row]).await;
        assert!(!out.halted);
        assert_eq!(
            ns.get_node(PULLED_ALICE).await.unwrap().unwrap().properties["person"]["email"],
            "a@x.com",
            "the update applied"
        );
        let records = collision_records(&ns).await;
        assert_eq!(records.len(), 1, "{records:?}");
        assert_alice_record(&records[0]);
        assert_eq!(records[0].occurrences, 1);
    }

    /// A full pass over the schemas makes a user type's localOnly fields (own and inherited
    /// through `extends`) known to the synchronous row builders.
    #[tokio::test]
    async fn refreshing_the_chains_covers_a_user_types_own_and_inherited_local_only_fields() {
        let (ns, _dir) = test_ns().await;
        for schema in [
            serde_json::json!({
                "name": "vault-base-refresh",
                "fields": [{ "name": "base_secret", "type": "text", "protection": "user", "indexed": false, "localOnly": true }]
            }),
            serde_json::json!({
                "name": "vault-leaf-refresh",
                "extends": "vault-base-refresh",
                "fields": [{ "name": "leaf_secret", "type": "text", "protection": "user", "indexed": false, "localOnly": true }]
            }),
        ] {
            nodespace_core::schema::handle_create_schema(&ns, schema)
                .await
                .unwrap();
        }

        assert!(refresh_local_only_chains(&ns).await);

        let mut props = serde_json::json!({
            "vault-base-refresh": { "base_secret": "a" },
            "vault-leaf-refresh": { "leaf_secret": "b", "kept": 1 },
        });
        nodespace_sync::local_only::strip_for_push("vault-leaf-refresh", &mut props);
        assert_eq!(
            props,
            serde_json::json!({ "vault-base-refresh": {}, "vault-leaf-refresh": { "kept": 1 } })
        );
    }

    /// A subtype that inherits `person`'s unique email through `extends` is scanned:
    /// the field is flagged on the ancestor and its value lives in the ancestor's
    /// bucket.
    #[tokio::test]
    async fn batched_pull_journals_a_collision_on_an_inherited_unique_field() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        nodespace_core::schema::handle_create_schema(
            &ns,
            serde_json::json!({
                "name": "contact-person",
                "extends": "person",
                "fields": [{ "name": "nickname", "type": "text", "protection": "user", "indexed": false }]
            }),
        )
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            EXISTING_ALICE.into(),
            "contact-person".into(),
            String::new(),
            serde_json::json!({ "person": { "first_name": "Alice", "email": "a@x.com" } }),
        ))
        .await
        .unwrap();
        let mut row: RemoteApply = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": PULLED_ALICE,
                    "node_type": "contact-person",
                    "content": "",
                    "properties": { "person": { "first_name": "Alice (dup)", "email": "a@x.com" } },
                    "version": 1,
                    "sync_seq": 10,
                }))
                .unwrap(),
            ),
        };
        if let RemoteApply::NodeUpsert { node } = &mut row {
            node.sync_seq = 10;
        }
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &[row]).await;
        assert!(!out.halted);
        let records = collision_records(&ns).await;
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].detail["node_type"], "contact-person");
        assert_eq!(records[0].detail["field"], "email");
    }

    /// A journal that cannot be written never fails or stalls the apply: the page
    /// still applies, nothing halts, and both nodes are present.
    #[tokio::test]
    async fn batched_pull_still_applies_when_the_journal_write_fails() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        create_local_alice(&ns).await;
        {
            let conn = rusqlite::Connection::open(dir.path().join("db")).unwrap();
            conn.execute_batch("DROP TABLE conflict_participant")
                .unwrap();
        }
        let mut dup = person_upsert(PULLED_ALICE, "Alice (dup)", "a@x.com", 1);
        if let RemoteApply::NodeUpsert { node } = &mut dup {
            node.sync_seq = 10;
        }
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &[dup]).await;
        assert!(!out.halted, "a failed journal write never halts the page");
        assert!(ns.get_node(PULLED_ALICE).await.unwrap().is_some());
    }

    /// The same for a row applied on its own.
    #[tokio::test]
    async fn per_row_pull_still_applies_when_the_journal_write_fails() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        create_local_alice(&ns).await;
        {
            let conn = rusqlite::Connection::open(dir.path().join("db")).unwrap();
            conn.execute_batch("DROP TABLE conflict_participant")
                .unwrap();
        }
        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            person_upsert(PULLED_ALICE, "Alice (dup)", "a@x.com", 1),
        )
        .await;
        assert_eq!(applied.map(|a| a.durable), Ok(true));
        assert!(ns.get_node(PULLED_ALICE).await.unwrap().is_some());
    }

    /// A pulled node whose unique value matches nothing, or is empty, journals
    /// nothing.
    #[tokio::test]
    async fn non_colliding_or_empty_pull_journals_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let ns = sync_ns(dir.path()).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        create_local_alice(&ns).await;
        apply_change(
            &ns,
            &pe,
            &oc,
            person_upsert("00000000-0000-4000-8000-000000c00002", "Bob", "b@x.com", 1),
        )
        .await
        .unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            person_upsert("00000000-0000-4000-8000-000000c00011", "Carol", "", 1),
        )
        .await
        .unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            person_upsert("00000000-0000-4000-8000-000000c00012", "Dan", "", 1),
        )
        .await
        .unwrap();
        assert!(collision_records(&ns).await.is_empty());
    }

    // ---- the settings node stays on the device (ADR-083 section 2) ----------

    /// A node service whose settings node Sync has retyped and bound, with the
    /// Sync behaviours registered, as the daemon opens a database.
    async fn bound_settings_ns() -> (Arc<NodeService>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new_with_extensions(
                &mut store,
                crate::sync_settings::daemon_extensions().data(),
            )
            .await
            .unwrap(),
        ));
        crate::sync_settings::set_bound_tenant(&ns, "tenant_a", "collection-a")
            .await
            .unwrap();
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        (ns, dir)
    }

    fn rel_change(in_node: &str, out_node: &str, relationship_type: &str) -> RemoteApply {
        RemoteApply::RelUpsert {
            rel: Box::new(rel_row(in_node, out_node, relationship_type)),
        }
    }

    fn rel_row(
        in_node: &str,
        out_node: &str,
        relationship_type: &str,
    ) -> nodespace_sync::pull::supabase::SupabaseRelationship {
        serde_json::from_value(serde_json::json!({
            "id": "00000000-0000-4000-8000-0000000d0001",
            "in_node": in_node,
            "out_node": out_node,
            "relationship_type": relationship_type,
            "properties": { "order": 1.0 },
            "sync_seq": 7,
        }))
        .unwrap()
    }

    /// What the cloud could send for the settings node, each of which would change
    /// or remove it if applied: a newer upsert that retypes it and flips its
    /// state, a tombstone, and a hard delete.
    fn changes_to_the_settings_node(newer_than: i64) -> Vec<RemoteApply> {
        let id = nodespace_sync::device_local::SETTINGS_NODE_ID;
        let row = |extra: serde_json::Value| {
            let mut row = serde_json::json!({
                "id": id,
                "node_type": "database-settings",
                "content": "",
                "properties": { "database-settings": { "required_extensions": [] } },
                "version": newer_than + 10,
                "modified_at": "2999-01-01T00:00:00+00:00",
                "sync_seq": 7,
            });
            row.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            RemoteApply::NodeUpsert {
                node: Box::new(serde_json::from_value(row).unwrap()),
            }
        };
        vec![
            row(serde_json::json!({})),
            row(serde_json::json!({ "is_deleted": true })),
            RemoteApply::NodeDelete { id: id.to_string() },
        ]
    }

    /// A pull never writes or deletes the settings node, however the change
    /// arrives: its type, version and every Sync field stay as the device has them.
    #[tokio::test]
    async fn a_pull_never_writes_or_deletes_the_settings_node() {
        use nodespace_sync::device_local::SETTINGS_NODE_ID;
        let (ns, _dir) = bound_settings_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let before = ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap();

        for change in changes_to_the_settings_node(before.version) {
            let applied = apply_change(&ns, &pe, &oc, change.clone()).await.unwrap();
            assert!(
                applied.durable,
                "a skipped change settles, so a cursor may pass it"
            );
            assert_eq!(applied.local_version, None);
            assert!(!applied.converged);

            let after = ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap();
            assert_eq!(after.node_type, before.node_type, "{change:?}");
            assert_eq!(after.version, before.version, "{change:?}");
            assert_eq!(after.properties, before.properties, "{change:?}");
        }
        assert!(crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
    }

    #[test]
    fn a_repeated_refusal_is_reported_once_per_process() {
        assert!(first_report_of("test-key-once"));
        assert!(!first_report_of("test-key-once"));
        assert!(first_report_of("test-key-other"));
    }

    /// A newer cloud copy of the extension's own schema, or of the text filed under
    /// it, never replaces the local one, however the change arrives, and a page
    /// carrying them still applies the ordinary rows around them.
    #[tokio::test]
    async fn a_pull_never_replaces_the_extensions_own_schema_or_its_text() {
        let (ns, _dir) = bound_settings_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let schema_id = nodespace_sync::device_local::EXTENSION_SCHEMA_IDS[0];
        let schema = ns.get_node(schema_id).await.unwrap().unwrap();
        let text = ns.get_children(schema_id).await.unwrap().remove(0);

        let newer = |node: &nodespace_core::Node| {
            upsert(
                &node.id,
                node.version + 10,
                &node.content,
                "2999-01-01T00:00:00+00:00",
                9,
            )
        };
        for node in [&schema, &text] {
            let applied = apply_change(&ns, &pe, &oc, newer(node)).await.unwrap();
            assert!(applied.durable && applied.local_version.is_none() && !applied.converged);
            let after = ns.get_node(&node.id).await.unwrap().unwrap();
            assert_eq!(after.content, node.content, "{}", node.id);
            assert_eq!(after.version, node.version, "{}", node.id);
        }

        // The first device's copy of the text, under an id this device never had (the
        // text gets a random id per install), is not created here; nor is a delete of
        // the schema, or an edge onto it, applied.
        let foreign = "00000000-0000-4000-8000-0000000d0008";
        let foreign_text = upsert(
            foreign,
            2,
            "Schema for sync-database-settings",
            "2999-01-01T00:00:00+00:00",
            11,
        );
        apply_change(&ns, &pe, &oc, foreign_text.clone())
            .await
            .unwrap();
        assert!(ns.get_node(foreign).await.unwrap().is_none());
        for change in [
            RemoteApply::NodeDelete {
                id: schema_id.to_string(),
            },
            rel_change(schema_id, foreign, "has_child"),
            rel_change(
                "c0000000-0000-0000-0000-000000000001",
                schema_id,
                "member_of",
            ),
        ] {
            let applied = apply_change(&ns, &pe, &oc, change).await.unwrap();
            assert!(applied.durable && applied.local_version.is_none());
        }
        assert!(ns.get_node(schema_id).await.unwrap().is_some());
        assert!(ns
            .get_children(schema_id)
            .await
            .unwrap()
            .iter()
            .all(|c| c.id != foreign));

        let ordinary = "00000000-0000-4000-8000-0000000d0009";
        let page = vec![
            newer(&schema),
            newer(&text),
            foreign_text,
            upsert(
                ordinary,
                1,
                "an ordinary row",
                "2026-07-20T10:00:00+00:00",
                10,
            ),
        ];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!out.halted);
        assert_eq!(
            ns.get_node(&text.id).await.unwrap().unwrap().content,
            text.content
        );
        assert_eq!(
            ns.get_node(ordinary).await.unwrap().unwrap().content,
            "an ordinary row"
        );
    }

    /// The batched replay paths skip the settings node too, and still apply the
    /// ordinary rows around it.
    #[tokio::test]
    async fn a_batched_replay_skips_the_settings_node_and_applies_the_rest() {
        use nodespace_sync::device_local::SETTINGS_NODE_ID;
        let (ns, _dir) = bound_settings_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let before = ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap();
        let ordinary = "00000000-0000-4000-8000-0000000d0002";

        let mut page = changes_to_the_settings_node(before.version);
        page.truncate(1);
        page.push(upsert(
            ordinary,
            1,
            "an ordinary row",
            "2026-07-20T10:00:00+00:00",
            8,
        ));
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;

        assert!(!out.halted);
        assert_eq!(
            ns.get_node(ordinary).await.unwrap().unwrap().content,
            "an ordinary row"
        );
        let after = ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap();
        assert_eq!(after.node_type, before.node_type);
        assert_eq!(after.version, before.version);
        assert_eq!(after.properties, before.properties);
    }

    /// A pull neither adds an edge on the settings node nor removes the owner's
    /// `has_role` edge, and a cold relationship sweep carrying one is handed to the
    /// per-row path that holds the rule.
    #[tokio::test]
    async fn a_pull_never_adds_or_removes_an_edge_on_the_settings_node() {
        use nodespace_sync::device_local::SETTINGS_NODE_ID;
        let (ns, _dir) = bound_settings_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let owner = ns.get_local_person().await.unwrap().expect("an owner").id;
        let parent = "00000000-0000-4000-8000-0000000d0003";
        ns.create_node(Node::new_with_id(
            parent.into(),
            "text".into(),
            "a parent".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        // The owner edge is deleted by the cloud, and a parent edge onto the
        // settings node is added: both are ignored.
        let delete_owner = RemoteApply::RelDelete {
            rel: Box::new(rel_row(&owner, SETTINGS_NODE_ID, "has_role")),
        };
        apply_change(&ns, &pe, &oc, delete_owner.clone())
            .await
            .unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            rel_change(parent, SETTINGS_NODE_ID, "has_child"),
        )
        .await
        .unwrap();

        assert_eq!(
            ns.get_local_person().await.unwrap().map(|p| p.id),
            Some(owner),
            "the owner edge survives"
        );
        assert!(
            ns.store()
                .get_relationship_record(parent, SETTINGS_NODE_ID, "has_child")
                .await
                .unwrap()
                .is_none(),
            "no edge is added on the settings node"
        );

        let sweep = apply_cold_rel_sweep_batched(
            &ns,
            &pe,
            &oc,
            &[rel_change(parent, SETTINGS_NODE_ID, "has_child")],
        )
        .await;
        assert!(matches!(sweep, ColdRelSweep::FellBack));
        assert!(ns
            .store()
            .get_relationship_record(parent, SETTINGS_NODE_ID, "has_child")
            .await
            .unwrap()
            .is_none());
    }

    // ---- conflict journal recording (ADR-068 §6) -----------------------------

    fn test_journal(dir: &std::path::Path) -> Arc<ConflictJournal> {
        Arc::new(ConflictJournal::at(
            dir.join("journal.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ))
    }

    const JID: &str = "00000000-0000-4000-8000-0000000000e1";

    async fn local_text(ns: &Arc<NodeService>, id: &str, content: &str) {
        ns.create_node(Node::new_with_id(
            id.into(),
            "text".into(),
            content.into(),
            serde_json::json!({"mine": true}),
        ))
        .await
        .unwrap();
    }

    /// Delete wins (ADR-042): applying a tombstone over a node holding a local edit
    /// (here a node created locally and never synced) removes the node and journals
    /// the text with cause `delete_wins`. The synced-unedited and synced-then-edited
    /// cases are covered by the `tombstone_over_a_synced_*` tests below.
    #[tokio::test]
    async fn tombstone_apply_journals_delete_wins() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "my unsent edit").await;

        with_task_journal(journal.clone(), async {
            apply_change(&ns, &pe, &oc, tombstone(JID, 4, 10))
                .await
                .unwrap();
        })
        .await;

        assert!(ns.get_node(JID).await.unwrap().is_none(), "the delete wins");
        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::DeleteWins);
        assert_eq!(rows[0].node_id, JID);
        assert_eq!(rows[0].losing_content.as_deref(), Some("my unsent edit"));
        assert_eq!(
            rows[0].losing_properties,
            Some(serde_json::json!({"text": {"mine": true}})),
            "the properties as the local store holds them"
        );
        assert_eq!(rows[0].winning_version, Some(4));
    }

    /// A device with durable sync state, a synced root with a child and a grandchild
    /// (each with text), and the sync base recorded for the ids in `synced` at the
    /// text they hold now. Returns the apply, the three ids, and the journal.
    async fn synced_tree(
        synced: &[usize],
    ) -> (
        DaemonApply,
        tempfile::TempDir,
        [String; 3],
        Arc<ConflictJournal>,
    ) {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let (root, child, grandchild) = tree(&apply.ns).await;
        // The grandchild of `tree` carries properties only; give it text too.
        let gc = apply.ns.get_node(&grandchild).await.unwrap().unwrap();
        apply
            .ns
            .update_node(
                &grandchild,
                gc.version,
                NodeUpdate {
                    content: Some("grandchild text".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let ids = [root, child, grandchild];
        let mut st = apply.sync_state.lock().await;
        for &i in synced {
            let n = apply.ns.get_node(&ids[i]).await.unwrap().unwrap();
            st.record_synced_content(&ids[i], nodespace_sync::merge::fingerprint_of_node(&n), 1);
        }
        drop(st);
        let journal = test_journal(dir.path());
        (apply, dir, ids, journal)
    }

    async fn tombstone_both_ways(
        apply: &DaemonApply,
        journal: &Arc<ConflictJournal>,
        root: &str,
        batched: bool,
    ) {
        tombstone_both_ways_at(apply, journal, root, 4, batched).await;
    }

    /// [`tombstone_both_ways`] with the tombstone row at `version`.
    async fn tombstone_both_ways_at(
        apply: &DaemonApply,
        journal: &Arc<ConflictJournal>,
        root: &str,
        version: i64,
        batched: bool,
    ) {
        with_task_journal(journal.clone(), async {
            if batched {
                let out = apply_node_upserts_batched(
                    &apply.ns,
                    &apply.pending_edges,
                    &apply.order_cache,
                    &[tombstone(root, version, 10)],
                )
                .await;
                assert!(!out.halted);
            } else {
                apply_change(
                    &apply.ns,
                    &apply.pending_edges,
                    &apply.order_cache,
                    tombstone(root, version, 10),
                )
                .await
                .unwrap();
            }
        })
        .await;
    }

    /// #766: another device deleting a note this device holds exactly as last synced
    /// takes no edit of the person's away, so nothing is journaled (a tombstone over
    /// the whole subtree, per-row and batched).
    #[tokio::test]
    async fn tombstone_over_a_synced_unedited_subtree_journals_nothing() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            for id in &ids {
                assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id}");
            }
            assert!(journal.read_all().is_empty(), "batched={batched}");
        }
    }

    /// #766 / guide 3c: the person edited the note after its last sync (offline) and
    /// the other device deleted it: the edit is the loser and is kept as a copy.
    #[tokio::test]
    async fn tombstone_over_a_synced_then_edited_node_journals_the_edit() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            let root = apply.ns.get_node(&ids[0]).await.unwrap().unwrap();
            apply
                .ns
                .update_node(
                    &ids[0],
                    root.version,
                    NodeUpdate {
                        content: Some("typed offline".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            assert!(apply.ns.get_node(&ids[0]).await.unwrap().is_none());
            let rows = journal.read_all();
            assert_eq!(rows.len(), 1, "batched={batched}: {rows:?}");
            assert_eq!(rows[0].node_id, ids[0]);
            assert_eq!(rows[0].losing_content.as_deref(), Some("typed offline"));
        }
    }

    /// #766: in a subtree only the descendant edited since its sync is journaled; a
    /// never-synced descendant is too (nothing proves the cloud holds it).
    #[tokio::test]
    async fn tombstone_journals_only_the_descendants_edited_or_never_synced() {
        for batched in [false, true] {
            // root and grandchild synced and untouched; child synced, then edited.
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            let child = apply.ns.get_node(&ids[1]).await.unwrap().unwrap();
            apply
                .ns
                .update_node(
                    &ids[1],
                    child.version,
                    NodeUpdate {
                        content: Some("child typed offline".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            let got: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
            assert_eq!(
                got,
                vec![ids[1].clone()],
                "edited child only, batched={batched}"
            );

            // The grandchild never synced: it is journaled, the synced ones are not.
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1]).await;
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            let got: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
            assert_eq!(
                got,
                vec![ids[2].clone()],
                "never-synced only, batched={batched}"
            );
        }
    }

    /// A tombstone carries the row's version unchanged (the delete is a PATCH that
    /// never bumps it), so one at exactly the version this device last synced says
    /// nothing about what the deleter saw. It must not be read as "the deleter had not
    /// seen our edit": that would journal every plain delete again.
    #[tokio::test]
    async fn tombstone_at_the_synced_cloud_version_over_an_unedited_subtree_journals_nothing() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            with_task_journal(journal.clone(), async {
                if batched {
                    let out = apply_node_upserts_batched(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        &[tombstone(&ids[0], 1, 10)],
                    )
                    .await;
                    assert!(!out.halted);
                } else {
                    apply_change(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        tombstone(&ids[0], 1, 10),
                    )
                    .await
                    .unwrap();
                }
            })
            .await;
            assert!(apply.ns.get_node(&ids[0]).await.unwrap().is_none());
            assert!(journal.read_all().is_empty(), "batched={batched}");
        }
    }

    /// A hard DELETE carries no version and removes the cloud's only copy, so
    /// "held exactly as last synced" proves nothing about what the deleter saw (an edit
    /// this device pushed may be gone from the cloud too): every node with text is
    /// journaled, synced or not.
    #[tokio::test]
    async fn hard_delete_over_a_synced_unedited_subtree_journals_every_node() {
        let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
        with_task_journal(journal.clone(), async {
            apply_change(
                &apply.ns,
                &apply.pending_edges,
                &apply.order_cache,
                RemoteApply::NodeDelete { id: ids[0].clone() },
            )
            .await
            .unwrap();
        })
        .await;
        for id in &ids {
            assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id}");
        }
        let rows = journal.read_all();
        assert_eq!(rows.len(), ids.len(), "one record per node: {rows:?}");
        let got: HashSet<_> = rows.into_iter().map(|e| e.node_id).collect();
        assert_eq!(got, ids.iter().cloned().collect::<HashSet<_>>());
    }

    /// The notes a cloud delete takes away here (a tombstone, per row or batched, or a hard
    /// DELETE) are not a delete this device owes: they leave the record the lost-delete
    /// recovery reads, whole subtree included.
    #[tokio::test]
    async fn a_cloud_delete_of_a_subtree_leaves_the_record_of_held_notes() {
        for mode in ["tombstone", "batched tombstone", "hard delete"] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            let state = apply.order_cache.lock().await.durable_handle().unwrap();
            {
                let mut st = state.lock().await;
                for id in &ids {
                    st.record_synced_id(id);
                }
            }
            match mode {
                "hard delete" => {
                    with_task_journal(journal.clone(), async {
                        apply_change(
                            &apply.ns,
                            &apply.pending_edges,
                            &apply.order_cache,
                            RemoteApply::NodeDelete { id: ids[0].clone() },
                        )
                        .await
                        .unwrap();
                    })
                    .await;
                }
                other => {
                    tombstone_both_ways(&apply, &journal, &ids[0], other == "batched tombstone")
                        .await
                }
            }
            for id in &ids {
                assert!(
                    apply.ns.get_node(id).await.unwrap().is_none(),
                    "{mode}: {id}"
                );
                assert!(
                    !state.lock().await.has_synced_id(id),
                    "{mode}: {id} left the record"
                );
            }
        }
    }

    /// A node that was never synced (no recorded base) keeps its copy even with a
    /// durable state in place.
    #[tokio::test]
    async fn tombstone_over_a_never_synced_node_still_journals_it() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[]).await;
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            assert_eq!(journal.read_all().len(), 3, "batched={batched}");
        }
    }

    // ---- the pushing device's copy of an edit a remote delete takes (#793) ----

    /// Record, for each of `ids`, that this device pushed the text it holds now as an
    /// edit at cloud version `version`.
    async fn pushed(apply: &DaemonApply, ids: &[&String], version: u64) {
        for id in ids {
            let n = apply.ns.get_node(id).await.unwrap().unwrap();
            apply.sync_state.lock().await.record_pushed_edit(
                id,
                &n.content,
                &nodespace_sync::merge::fingerprint_of_node(&n),
                version,
            );
        }
    }

    fn rows_of(journal: &ConflictJournal, id: &str) -> Vec<SupersededEdit> {
        journal
            .read_all()
            .into_iter()
            .filter(|e| e.node_id == id)
            .collect()
    }

    /// A base stored by the previous build (the hash alone) still reads as "held exactly as
    /// synced" for an untouched note, so nothing is journaled; an edited note still is.
    #[tokio::test]
    async fn tombstone_over_old_format_bases_judges_by_the_content() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            {
                let mut st = apply.sync_state.lock().await;
                for id in &ids {
                    let n = apply.ns.get_node(id).await.unwrap().unwrap();
                    let new = nodespace_sync::merge::fingerprint_of_node(&n);
                    st.record_synced_content(id, new.split_once('.').unwrap().0.to_string(), 1);
                }
            }
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            assert!(journal.read_all().is_empty(), "batched={batched}");

            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            {
                let mut st = apply.sync_state.lock().await;
                for id in &ids {
                    let n = apply.ns.get_node(id).await.unwrap().unwrap();
                    let new = nodespace_sync::merge::fingerprint_of_node(&n);
                    st.record_synced_content(id, new.split_once('.').unwrap().0.to_string(), 1);
                }
            }
            let root = apply.ns.get_node(&ids[0]).await.unwrap().unwrap();
            apply
                .ns
                .update_node(
                    &ids[0],
                    root.version,
                    NodeUpdate {
                        content: Some("typed offline".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            let rows = journal.read_all();
            assert_eq!(rows.len(), 1, "batched={batched}: {rows:?}");
            assert_eq!(rows[0].losing_content.as_deref(), Some("typed offline"));
        }
    }

    /// A tombstone over notes this device holds as synced, after this device pushed an
    /// edit to each, saves the pushed text of every one (the root and its descendants)
    /// as a `pushed_edit_lost` copy, and the records are done with once the notes are
    /// gone. Per-row and batched.
    #[tokio::test]
    async fn tombstone_over_pushed_edits_saves_the_pushed_text() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[0], &ids[1], &ids[2]], 1).await;
            tombstone_both_ways_at(&apply, &journal, &ids[0], 1, batched).await;
            for id in &ids {
                assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id}");
            }
            let rows = journal.read_all();
            assert_eq!(rows.len(), 3, "batched={batched}: {rows:?}");
            assert!(rows
                .iter()
                .all(|e| e.cause == ConflictCause::PushedEditLost));
            let texts: HashMap<_, _> = rows
                .iter()
                .map(|e| (e.node_id.clone(), e.losing_content.clone().unwrap()))
                .collect();
            assert_eq!(texts[&ids[0]], "root text");
            assert_eq!(texts[&ids[1]], "child text");
            assert_eq!(texts[&ids[2]], "grandchild text");
            let st = apply.sync_state.lock().await;
            assert!(
                ids.iter().all(|id| !st.has_pushed_edit(id)),
                "the records go with the notes, batched={batched}"
            );
        }
    }

    /// Point `apply`'s cache at a fake PostgREST that answers `get_deleted_text`.
    async fn read_cloud_text_from(
        apply: &DaemonApply,
        fake: &super::super::fake_postgrest::FakePostgrest,
    ) {
        let rx = tokio::sync::watch::channel("jwt".to_string()).1;
        apply.order_cache.lock().await.retained_text = Some(RetainedTextReader::new(
            fake.url.clone(),
            "anon".into(),
            "tenant_t".into(),
            rx,
        ));
    }

    fn retained_rows(ids: &[String]) -> String {
        let rows: Vec<_> = ids
            .iter()
            .map(|id| {
                serde_json::json!({
                    "id": id, "node_type": "text", "content": format!("cloud text of {id}"),
                    "version": 1, "deleted_at": "2026-11-01T00:00:00Z",
                    "retained_until": "2026-11-08T00:00:00Z",
                })
            })
            .collect();
        serde_json::Value::Array(rows).to_string()
    }

    /// When the cloud holds the retained text, the Saved copy carries it (one copy per
    /// note, none twice), asked for in one call; per-row and batched.
    #[tokio::test]
    async fn tombstone_over_pushed_edits_saves_the_cloud_retained_text() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[0], &ids[1], &ids[2]], 1).await;
            let fake = super::super::fake_postgrest::FakePostgrest::start().await;
            fake.rpc("get_deleted_text", "200 OK", &retained_rows(&ids));
            read_cloud_text_from(&apply, &fake).await;
            tombstone_both_ways_at(&apply, &journal, &ids[0], 1, batched).await;
            let rows = journal.read_all();
            assert_eq!(rows.len(), 3, "batched={batched}: {rows:?}");
            for id in &ids {
                let r = rows_of(&journal, id);
                assert_eq!(r.len(), 1, "{id}");
                assert_eq!(r[0].cause, ConflictCause::PushedEditLost);
                assert_eq!(r[0].losing_content, Some(format!("cloud text of {id}")));
            }
            let asked: HashSet<String> = fake
                .rpc_calls("get_deleted_text")
                .iter()
                .flat_map(|c| {
                    c.json()["p_ids"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_str().unwrap().to_string())
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(asked, ids.iter().cloned().collect::<HashSet<_>>());
        }
    }

    /// An RPC that is absent (a tenant without the retention migration), failing, or
    /// answering nothing leaves the Saved copy of the text this device pushed, and the
    /// delete still goes through.
    #[tokio::test]
    async fn absent_failing_or_empty_cloud_text_keeps_the_local_saved_copy() {
        for (status, body) in [
            (None, ""),
            (Some("404 Not Found"), r#"{"code":"PGRST202"}"#),
            (Some("500 Internal Server Error"), "{}"),
            (Some("200 OK"), "[]"),
        ] {
            for batched in [false, true] {
                let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
                pushed(&apply, &[&ids[0], &ids[1], &ids[2]], 1).await;
                let fake = super::super::fake_postgrest::FakePostgrest::start().await;
                if let Some(status) = status {
                    fake.rpc("get_deleted_text", status, body);
                }
                read_cloud_text_from(&apply, &fake).await;
                tombstone_both_ways_at(&apply, &journal, &ids[0], 1, batched).await;
                for id in &ids {
                    assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id}");
                }
                let rows = journal.read_all();
                assert_eq!(rows.len(), 3, "{status:?} batched={batched}: {rows:?}");
                let texts: HashMap<_, _> = rows
                    .iter()
                    .map(|e| (e.node_id.clone(), e.losing_content.clone().unwrap()))
                    .collect();
                assert_eq!(texts[&ids[0]], "root text");
                assert_eq!(texts[&ids[1]], "child text");
                assert_eq!(texts[&ids[2]], "grandchild text");
                assert!(!fake.rpc_calls("get_deleted_text").is_empty());
            }
        }
    }

    /// The per-row apply bounds the retained-text read of the one note it waits on by the
    /// reader's single-call timeout: a cloud that never answers cannot hold the delete up
    /// (the client's own timeout is 15 s), and the Saved copy keeps the pushed text.
    #[tokio::test]
    async fn a_cloud_that_never_answers_does_not_hold_the_per_row_delete_up() {
        let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
        pushed(&apply, &[&ids[0], &ids[1], &ids[2]], 1).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let rx = tokio::sync::watch::channel("jwt".to_string()).1;
        apply.order_cache.lock().await.retained_text = Some(
            RetainedTextReader::new(url, "anon".into(), "tenant_t".into(), rx)
                .with_single_call_timeout(std::time::Duration::from_millis(200)),
        );

        let started = std::time::Instant::now();
        tombstone_both_ways_at(&apply, &journal, &ids[0], 1, false).await;

        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "the delete waited {:?} for the cloud",
            started.elapsed()
        );
        for id in &ids {
            assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id}");
        }
        let rows = rows_of(&journal, &ids[0]);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].losing_content.as_deref(), Some("root text"));
    }

    /// The cloud is not asked about a note this device did not edit and push, nor about
    /// one it has edited again since (that gets the ordinary delete-wins copy).
    #[tokio::test]
    async fn cloud_text_is_not_read_for_notes_without_a_due_pushed_edit() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            let fake = super::super::fake_postgrest::FakePostgrest::start().await;
            fake.rpc("get_deleted_text", "200 OK", &retained_rows(&ids));
            read_cloud_text_from(&apply, &fake).await;
            // root: pushed an edit, then edited again here; child, grandchild: only synced
            pushed(&apply, &[&ids[0]], 1).await;
            let root = apply.ns.get_node(&ids[0]).await.unwrap().unwrap();
            apply
                .ns
                .update_node(
                    &ids[0],
                    root.version,
                    NodeUpdate {
                        content: Some("typed since".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tombstone_both_ways_at(&apply, &journal, &ids[0], 1, batched).await;
            assert!(
                fake.rpc_calls("get_deleted_text").is_empty(),
                "batched={batched}: {:?}",
                fake.requests()
            );
            let rows = journal.read_all();
            assert_eq!(rows.len(), 1, "batched={batched}: {rows:?}");
            assert_eq!(rows[0].losing_content.as_deref(), Some("typed since"));
        }
    }

    /// The same tombstone without a pushed edit (a note this device only synced) saves
    /// nothing: the #766 quiet stays.
    #[tokio::test]
    async fn tombstone_over_notes_this_device_never_pushed_an_edit_to_saves_nothing() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            assert!(journal.read_all().is_empty(), "batched={batched}");
        }
    }

    /// A tombstone row at a later version with other text means someone edited after
    /// this device pushed: that edit was made knowing the pushed text, so it is not
    /// saved; the record is done with. A later version with the SAME text (a peer's
    /// move) leaves the copy due.
    #[tokio::test]
    async fn tombstone_row_past_the_pushed_version_saves_only_for_the_same_text() {
        for batched in [false, true] {
            // Later version, other text (the helper's row has no text).
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[0]], 1).await;
            with_task_journal(journal.clone(), async {
                if batched {
                    apply_node_upserts_batched(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        &[tombstone(&ids[0], 2, 10)],
                    )
                    .await;
                } else {
                    apply_change(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        tombstone(&ids[0], 2, 10),
                    )
                    .await
                    .unwrap();
                }
            })
            .await;
            assert!(rows_of(&journal, &ids[0]).is_empty(), "batched={batched}");
            assert!(!apply.sync_state.lock().await.has_pushed_edit(&ids[0]));

            // Later version, the pushed text: the row's fingerprint is the record's.
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            let row = tombstone(&ids[0], 2, 10);
            let RemoteApply::NodeUpsert { node } = &row else {
                unreachable!()
            };
            apply.sync_state.lock().await.record_pushed_edit(
                &ids[0],
                "root text",
                &Tombstone::of(node).fingerprint,
                1,
            );
            with_task_journal(journal.clone(), async {
                if batched {
                    apply_node_upserts_batched(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        std::slice::from_ref(&row),
                    )
                    .await;
                } else {
                    apply_change(&apply.ns, &apply.pending_edges, &apply.order_cache, row)
                        .await
                        .unwrap();
                }
            })
            .await;
            let rows = rows_of(&journal, &ids[0]);
            assert_eq!(rows.len(), 1, "batched={batched}: {rows:?}");
            assert_eq!(rows[0].cause, ConflictCause::PushedEditLost);
        }
    }

    /// A later version that changed only properties or lifecycle (a checkbox, an
    /// archive) is not "other text": the copy is still due.
    #[tokio::test]
    async fn tombstone_row_past_the_pushed_version_with_the_same_text_saves() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            let pushed_fp = nodespace_sync::merge::content_fingerprint(
                "text",
                "root text",
                &serde_json::json!({}),
                "active",
            );
            apply
                .sync_state
                .lock()
                .await
                .record_pushed_edit(&ids[0], "root text", &pushed_fp, 1);
            let row = RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": ids[0], "node_type": "text", "content": "root text",
                        "properties": {"done": true}, "lifecycle_status": "active",
                        "version": 3, "sync_seq": 10, "is_deleted": true,
                    }))
                    .unwrap(),
                ),
            };
            with_task_journal(journal.clone(), async {
                if batched {
                    apply_node_upserts_batched(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        std::slice::from_ref(&row),
                    )
                    .await;
                } else {
                    apply_change(&apply.ns, &apply.pending_edges, &apply.order_cache, row)
                        .await
                        .unwrap();
                }
            })
            .await;
            let rows = rows_of(&journal, &ids[0]);
            assert_eq!(rows.len(), 1, "batched={batched}: {rows:?}");
            assert_eq!(rows[0].cause, ConflictCause::PushedEditLost);
        }
    }

    /// A note edited again here after the push gets the ordinary copy of its newer text
    /// only: no second copy of the older pushed text.
    #[tokio::test]
    async fn tombstone_over_a_note_edited_since_the_push_saves_only_the_newer_text() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[0]], 1).await;
            let root = apply.ns.get_node(&ids[0]).await.unwrap().unwrap();
            apply
                .ns
                .update_node(
                    &ids[0],
                    root.version,
                    NodeUpdate {
                        content: Some("typed after the push".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            let rows = rows_of(&journal, &ids[0]);
            assert_eq!(rows.len(), 1, "batched={batched}: {rows:?}");
            assert_eq!(rows[0].cause, ConflictCause::DeleteWins);
            assert_eq!(
                rows[0].losing_content.as_deref(),
                Some("typed after the push")
            );
            assert!(!apply.sync_state.lock().await.has_pushed_edit(&ids[0]));
        }
    }

    /// A copy already saved by an earlier attempt of the same delete is not saved
    /// again, and its record is still done with once the notes are gone.
    #[tokio::test]
    async fn a_pushed_edit_already_saved_is_not_saved_again() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[0], &ids[1]], 1).await;
            apply
                .sync_state
                .lock()
                .await
                .mark_pushed_edits_saved(&[ids[0].clone(), ids[1].clone()]);
            tombstone_both_ways(&apply, &journal, &ids[0], batched).await;
            assert!(journal.read_all().is_empty(), "batched={batched}");
            assert!(!apply.sync_state.lock().await.has_pushed_edit(&ids[0]));
            assert!(!apply.sync_state.lock().await.has_pushed_edit(&ids[1]));
        }
    }

    /// When the copy cannot be written the delete is held back: the notes and their
    /// records survive for the retry, and the retry then saves them.
    #[tokio::test]
    async fn tombstone_is_held_back_when_a_pushed_copy_cannot_be_written() {
        for batched in [false, true] {
            let (apply, dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[0]], 1).await;
            let blocked = dir.path().join("blocked.jsonl");
            std::fs::create_dir(&blocked).unwrap();
            let broken = Arc::new(ConflictJournal::at(
                blocked,
                ConflictJournal::DEFAULT_MAX_BYTES,
                nodespace_sync::conflict_journal::notice_channel(),
            ));
            let applied = with_task_journal(broken, async {
                if batched {
                    !apply_node_upserts_batched(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        &[tombstone(&ids[0], 1, 10)],
                    )
                    .await
                    .halted
                } else {
                    apply_change(
                        &apply.ns,
                        &apply.pending_edges,
                        &apply.order_cache,
                        tombstone(&ids[0], 1, 10),
                    )
                    .await
                    .is_ok()
                }
            })
            .await;
            assert!(!applied, "reported as failed so the replay retries");
            assert!(apply.ns.get_node(&ids[0]).await.unwrap().is_some());
            {
                let st = apply.sync_state.lock().await;
                let edits = st.pushed_edits_of(&[ids[0].clone()]);
                assert!(!edits[&ids[0]].saved, "nothing was saved yet");
            }
            tombstone_both_ways_at(&apply, &journal, &ids[0], 1, batched).await;
            assert!(apply.ns.get_node(&ids[0]).await.unwrap().is_none());
            assert_eq!(rows_of(&journal, &ids[0]).len(), 1, "batched={batched}");
        }
    }

    /// A hard DELETE keeps its ordinary copies (it carries no row to judge by); the
    /// pushed-edit records of the notes it removed are done with.
    #[tokio::test]
    async fn hard_delete_drops_the_pushed_edit_records_and_adds_no_second_copy() {
        let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
        pushed(&apply, &[&ids[0], &ids[1], &ids[2]], 1).await;
        with_task_journal(journal.clone(), async {
            apply_change(
                &apply.ns,
                &apply.pending_edges,
                &apply.order_cache,
                RemoteApply::NodeDelete { id: ids[0].clone() },
            )
            .await
            .unwrap();
        })
        .await;
        let rows = journal.read_all();
        assert_eq!(rows.len(), 3, "{rows:?}");
        assert!(rows.iter().all(|e| e.cause == ConflictCause::DeleteWins));
        let st = apply.sync_state.lock().await;
        assert!(ids.iter().all(|id| !st.has_pushed_edit(id)));
    }

    /// The batched cold-pull path journals a tombstone over a local edit the same
    /// way the per-row path does.
    #[tokio::test]
    async fn batched_tombstone_journals_delete_wins() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "my unsent edit").await;

        let page = vec![tombstone(JID, 4, 10)];
        let out = with_task_journal(journal.clone(), async {
            apply_node_upserts_batched(&ns, &pe, &oc, &page).await
        })
        .await;

        assert!(!out.halted);
        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::DeleteWins);
        assert_eq!(rows[0].losing_content.as_deref(), Some("my unsent edit"));
    }

    /// A tombstone over a node with NO content has nothing to preserve.
    #[tokio::test]
    async fn tombstone_over_an_empty_node_journals_nothing() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        ns.create_node(Node::new_with_id(
            JID.into(),
            "text".into(),
            String::new(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        with_task_journal(journal.clone(), async {
            apply_change(&ns, &pe, &oc, tombstone(JID, 4, 10))
                .await
                .unwrap();
        })
        .await;

        assert!(journal.read_all().is_empty());
    }

    /// Version OCC + last-write-wins: a cloud write at the SAME version as the local
    /// row but with a LATER timestamp wins, replaces the local node, and the local
    /// edit is journaled with cause `occ`.
    #[tokio::test]
    async fn version_tie_with_a_later_cloud_write_journals_occ() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "mine").await;
        let local_v = ns.get_node(JID).await.unwrap().unwrap().version;

        with_task_journal(journal.clone(), async {
            apply_change(
                &ns,
                &pe,
                &oc,
                upsert(JID, local_v, "theirs", "2099-01-01T00:00:00+00:00", 11),
            )
            .await
            .unwrap();
        })
        .await;

        assert_eq!(ns.get_node(JID).await.unwrap().unwrap().content, "theirs");
        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Occ);
        assert_eq!(rows[0].losing_content.as_deref(), Some("mine"));
        assert_eq!(rows[0].winning_version, Some(local_v));
    }

    /// The other side of the rule: a version tie where the LOCAL write is later keeps
    /// the local node, and nothing is journaled (nothing lost).
    #[tokio::test]
    async fn version_tie_with_a_later_local_write_journals_nothing() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "mine").await;
        let local_v = ns.get_node(JID).await.unwrap().unwrap().version;

        with_task_journal(journal.clone(), async {
            apply_change(
                &ns,
                &pe,
                &oc,
                upsert(JID, local_v, "theirs", "2001-01-01T00:00:00+00:00", 11),
            )
            .await
            .unwrap();
        })
        .await;

        assert_eq!(ns.get_node(JID).await.unwrap().unwrap().content, "mine");
        assert!(journal.read_all().is_empty());
    }

    /// The batched path journals a version-tie overwrite too.
    #[tokio::test]
    async fn batched_version_tie_journals_occ() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "mine").await;
        let local_v = ns.get_node(JID).await.unwrap().unwrap().version;

        let page = vec![upsert(
            JID,
            local_v,
            "theirs",
            "2099-01-01T00:00:00+00:00",
            11,
        )];
        with_task_journal(journal.clone(), async {
            apply_node_upserts_batched(&ns, &pe, &oc, &page).await
        })
        .await;

        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::Occ);
        assert_eq!(rows[0].losing_content.as_deref(), Some("mine"));
    }

    /// The forced upsert replaces a local row the normal gate retains (local version
    /// ahead of the cloud's) and takes no snapshot of its own — the caller journals.
    #[tokio::test]
    async fn forced_upsert_replaces_what_the_gate_would_retain() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        local_text(&ns, JID, "mine").await;
        let n = ns.get_node(JID).await.unwrap().unwrap();
        let ahead = ns
            .update_node(
                JID,
                n.version,
                NodeUpdate {
                    content: Some("mine, edited again".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let cloud = upsert(JID, 1, "cloud wins", "2099-01-01T00:00:00+00:00", 12);
        let RemoteApply::NodeUpsert { node } = cloud else {
            unreachable!()
        };
        let core = node.to_core_node();

        // The ordinary path declines: local is ahead.
        assert_eq!(
            apply_node_upsert(&ns, JID, &core, core.version, None)
                .await
                .unwrap(),
            UpsertApplied::LocalRetained
        );
        assert_eq!(ahead.content, "mine, edited again");

        let outcome = with_task_journal(journal.clone(), async {
            apply_node_upsert_forced(&ns, JID, &core, core.version, None)
                .await
                .unwrap()
        })
        .await;

        assert!(matches!(outcome, UpsertApplied::Written(_)));
        assert_eq!(
            ns.get_node(JID).await.unwrap().unwrap().content,
            "cloud wins"
        );
        assert!(
            journal.read_all().is_empty(),
            "the forced write takes no snapshot"
        );
    }

    /// A forced upsert at the SAME version as the local row (the shape that makes the
    /// ordinary path snapshot a version-tie overwrite) still takes no snapshot: the
    /// caller has already journaled the loser, so a second record would double-count.
    #[tokio::test]
    async fn forced_upsert_at_a_tied_version_takes_no_snapshot() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        local_text(&ns, JID, "mine").await;
        let local_v = ns.get_node(JID).await.unwrap().unwrap().version;
        let RemoteApply::NodeUpsert { node } =
            upsert(JID, local_v, "theirs", "2099-01-01T00:00:00+00:00", 12)
        else {
            unreachable!()
        };
        let core = node.to_core_node();

        with_task_journal(journal.clone(), async {
            apply_node_upsert_forced(&ns, JID, &core, core.version, None)
                .await
                .unwrap();
        })
        .await;

        assert_eq!(ns.get_node(JID).await.unwrap().unwrap().content, "theirs");
        assert!(journal.read_all().is_empty());
    }

    /// A tombstone is not applied while the superseded edit cannot be journaled: the
    /// node (and the edit) survive and the apply reports failure so it is replayed.
    #[tokio::test]
    async fn tombstone_is_held_back_when_the_journal_cannot_be_written() {
        let (ns, dir) = test_ns().await;
        let blocked = dir.path().join("blocked.jsonl");
        std::fs::create_dir(&blocked).unwrap(); // appends to a directory fail
        let journal = Arc::new(ConflictJournal::at(
            blocked,
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "my unsent edit").await;

        let applied = with_task_journal(journal, async {
            apply_change(&ns, &pe, &oc, tombstone(JID, 4, 10)).await
        })
        .await;

        assert!(applied.is_err(), "reported as failed so the replay retries");
        assert_eq!(
            ns.get_node(JID).await.unwrap().unwrap().content,
            "my unsent edit"
        );
    }

    async fn tree(ns: &Arc<NodeService>) -> (String, String, String) {
        let ids = (
            JID.to_string(),
            "00000000-0000-4000-8000-0000000000e2".to_string(),
            "00000000-0000-4000-8000-0000000000e3".to_string(),
        );
        local_text(ns, &ids.0, "root text").await;
        // Child: content; grandchild: properties ONLY (empty content).
        ns.create_node(Node::new_with_id(
            ids.1.clone(),
            "text".into(),
            "child text".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            ids.2.clone(),
            "text".into(),
            String::new(),
            serde_json::json!({"flag": "done"}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(&ids.1, &ids.0, InsertPosition::End)
            .await
            .unwrap();
        ns.create_parent_edge(&ids.2, &ids.1, InsertPosition::End)
            .await
            .unwrap();
        ids
    }

    /// A tombstone cascades over the local subtree, including children the cloud never
    /// tombstoned: every node with content OR properties is journaled, a
    /// properties-only node included.
    #[tokio::test]
    async fn tombstone_journals_the_whole_cascaded_subtree() {
        for batched in [false, true] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let (root, child, grandchild) = tree(&ns).await;

            with_task_journal(journal.clone(), async {
                if batched {
                    let page = vec![tombstone(&root, 4, 10)];
                    apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
                } else {
                    apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                        .await
                        .unwrap();
                }
            })
            .await;

            let ids: std::collections::HashSet<_> =
                journal.read_all().into_iter().map(|e| e.node_id).collect();
            assert_eq!(
                ids,
                [root, child, grandchild].into_iter().collect(),
                "batched={batched}"
            );
        }
    }

    /// A hard `nodes` DELETE wins like a tombstone and cascades the same way: the node
    /// and every descendant that carries data are journaled before they go.
    #[tokio::test]
    async fn hard_delete_journals_the_whole_cascaded_subtree() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let (root, child, grandchild) = tree(&ns).await;

        with_task_journal(journal.clone(), async {
            apply_change(&ns, &pe, &oc, RemoteApply::NodeDelete { id: root.clone() })
                .await
                .unwrap();
        })
        .await;

        for id in [&root, &child, &grandchild] {
            assert!(ns.get_node(id).await.unwrap().is_none(), "{id} deleted");
        }
        let rows = journal.read_all();
        let ids: std::collections::HashSet<_> = rows.iter().map(|e| e.node_id.clone()).collect();
        assert_eq!(ids, [root, child, grandchild].into_iter().collect());
        assert!(rows.iter().all(|e| e.cause == ConflictCause::DeleteWins));
    }

    /// A hard DELETE is held back while the text cannot be journaled.
    #[tokio::test]
    async fn hard_delete_is_held_back_when_the_journal_cannot_be_written() {
        let (ns, dir) = test_ns().await;
        let blocked = dir.path().join("blocked.jsonl");
        std::fs::create_dir(&blocked).unwrap();
        let journal = Arc::new(ConflictJournal::at(
            blocked,
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "my unsent edit").await;

        let applied = with_task_journal(journal, async {
            apply_change(&ns, &pe, &oc, RemoteApply::NodeDelete { id: JID.into() }).await
        })
        .await;

        assert!(applied.is_err(), "reported as failed so the replay retries");
        assert_eq!(
            ns.get_node(JID).await.unwrap().unwrap().content,
            "my unsent edit"
        );
    }

    fn blocked_journal(dir: &std::path::Path) -> Arc<ConflictJournal> {
        let blocked = dir.join("blocked.jsonl");
        std::fs::create_dir_all(&blocked).unwrap();
        Arc::new(ConflictJournal::at(
            blocked,
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ))
    }

    fn live_edges_of(apply: &DaemonApply) -> super::LiveEdges {
        super::LiveEdges::new(apply.pending_edges.clone(), apply.order_cache.clone())
    }

    /// A hard DELETE that is held back (here: its text cannot be journaled) has no
    /// `sync_seq` and no catch-up row, so the live path parks it by id, durably, and
    /// asks for a catch-up.
    #[tokio::test]
    async fn a_held_hard_delete_is_parked_for_the_catch_up() {
        let (apply, dir) = daemon_apply(0).await;
        local_text(&apply.ns, JID, "my unsent edit").await;
        let journal = blocked_journal(dir.path());

        with_task_journal(journal, async {
            apply
                .apply(RemoteApply::NodeDelete { id: JID.into() })
                .await
                .unwrap();
        })
        .await;

        assert!(apply.ns.get_node(JID).await.unwrap().is_some(), "kept");
        assert_eq!(apply.sync_state.lock().await.held_hard_deletes(), [JID]);
        // Durable: a fresh load of the state file still holds it.
        let reloaded = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert_eq!(reloaded.held_hard_deletes(), [JID]);
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            apply.gap_catch_up.notified(),
        )
        .await
        .expect("a catch-up was requested");
    }

    /// A cut live row whose `sync_seq` the cursor has already passed (a concurrent write
    /// with a higher seq was applied first) cannot be covered by a cursor hold, so its
    /// id is parked, durably, for a by-id fetch; the catch-up then fetches it whole,
    /// applies it, and releases it.
    #[tokio::test]
    async fn a_cut_row_below_the_cursor_is_parked_and_fetched_by_id() {
        let (apply, dir) = daemon_apply(500).await;
        apply.refetch_node(400, Some(JID.to_string())).await;
        assert_eq!(apply.sync_state.lock().await.held_node_refetches(), [JID]);
        let reloaded = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert_eq!(reloaded.held_node_refetches(), [JID], "survives a restart");
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            apply.gap_catch_up.notified(),
        )
        .await
        .expect("a catch-up was requested");

        let live = live_edges_of(&apply);
        // A failed fetch leaves it held.
        assert!(
            !super::super::reconnect::fetch_held_node_refetches(
                &apply.ns,
                &apply.sync_state,
                &live,
                |_| async { Err(anyhow::anyhow!("offline")) },
            )
            .await
        );
        assert_eq!(apply.sync_state.lock().await.held_node_refetches(), [JID]);

        let done = super::super::reconnect::fetch_held_node_refetches(
            &apply.ns,
            &apply.sync_state,
            &live,
            |ids| async move {
                assert_eq!(ids, [JID]);
                Ok(vec![node_upsert_with_content(JID, "the whole row")])
            },
        )
        .await;
        assert!(done);
        let node = apply.ns.get_node(JID).await.unwrap().expect("applied");
        assert_eq!(node.content, "the whole row");
        assert!(apply
            .sync_state
            .lock()
            .await
            .held_node_refetches()
            .is_empty());
    }

    /// A cut row ABOVE the cursor is covered by the cursor hold and is not parked.
    #[tokio::test]
    async fn a_cut_row_above_the_cursor_is_covered_by_the_hold() {
        let (apply, _dir) = daemon_apply(100).await;
        apply.refetch_node(400, Some(JID.to_string())).await;
        assert!(apply
            .sync_state
            .lock()
            .await
            .held_node_refetches()
            .is_empty());
        assert_eq!(
            apply.sync_state.lock().await.failed_live_apply_floor(),
            Some(400)
        );
    }

    /// A tombstone row is not a live one: a held delete whose cloud row is only a
    /// tombstone still applies.
    #[test]
    fn a_tombstone_is_not_a_live_cloud_row() {
        let row = |id: &str, deleted: bool| -> RemoteApply {
            RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": id, "node_type": "text", "content": "c", "properties": {},
                        "version": 1, "sync_seq": 1,
                        "is_deleted": deleted,
                    }))
                    .unwrap(),
                ),
            }
        };
        let held =
            super::super::reconnect::ids_with_a_live_row(&[row("live", false), row("gone", true)]);
        assert_eq!(held, HashSet::from(["live".to_string()]));
    }

    /// A hard DELETE that applies is not parked.
    #[tokio::test]
    async fn an_applied_hard_delete_is_not_parked() {
        let (apply, dir) = daemon_apply(0).await;
        local_text(&apply.ns, JID, "x").await;
        let journal = test_journal(dir.path());
        with_task_journal(journal, async {
            apply
                .apply(RemoteApply::NodeDelete { id: JID.into() })
                .await
                .unwrap();
        })
        .await;
        assert!(apply.ns.get_node(JID).await.unwrap().is_none());
        assert!(apply.sync_state.lock().await.held_hard_deletes().is_empty());
    }

    /// The catch-up applies a held hard delete once the cloud still has no row for the
    /// node, and releases it.
    #[tokio::test]
    async fn the_catch_up_applies_a_held_hard_delete() {
        let (apply, dir) = daemon_apply(0).await;
        local_text(&apply.ns, JID, "my unsent edit").await;
        apply.sync_state.lock().await.hold_hard_delete(JID);
        let journal = test_journal(dir.path());
        let live = live_edges_of(&apply);

        let done = with_task_journal(journal.clone(), async {
            super::super::reconnect::retry_held_hard_deletes(
                &apply.ns,
                &apply.sync_state,
                &live,
                |ids| async move {
                    assert_eq!(ids, [JID]);
                    Ok(HashSet::new())
                },
            )
            .await
        })
        .await;

        assert!(done);
        assert!(apply.ns.get_node(JID).await.unwrap().is_none(), "deleted");
        assert!(apply.sync_state.lock().await.held_hard_deletes().is_empty());
        assert_eq!(journal.read_all().len(), 1, "the text was journaled first");
    }

    /// While the delete still cannot be applied it stays held (and reports not done); a failed cloud lookup leaves it held too; a row that is back in the
    /// cloud settles it without deleting anything.
    #[tokio::test]
    async fn a_held_hard_delete_stays_held_until_it_can_be_settled() {
        let (apply, dir) = daemon_apply(0).await;
        local_text(&apply.ns, JID, "my unsent edit").await;
        apply.sync_state.lock().await.hold_hard_delete(JID);
        let live = live_edges_of(&apply);
        let retry = |holds: anyhow::Result<HashSet<String>>| {
            let (ns, st, live) = (apply.ns.clone(), apply.sync_state.clone(), live.clone());
            async move {
                super::super::reconnect::retry_held_hard_deletes(&ns, &st, &live, |_| async {
                    holds
                })
                .await
            }
        };

        // Still unjournalable: nothing is deleted, still held, retry asked for.
        let blocked = blocked_journal(dir.path());
        assert!(!with_task_journal(blocked, retry(Ok(HashSet::new()))).await);
        assert!(apply.ns.get_node(JID).await.unwrap().is_some());
        assert_eq!(apply.sync_state.lock().await.held_hard_deletes(), [JID]);

        // The cloud cannot be asked: held, node kept.
        let journal = test_journal(dir.path());
        assert!(!with_task_journal(journal.clone(), retry(Err(anyhow::anyhow!("offline")))).await);
        assert!(apply.ns.get_node(JID).await.unwrap().is_some());
        assert_eq!(apply.sync_state.lock().await.held_hard_deletes(), [JID]);

        // The cloud holds the row again: the delete no longer stands.
        let back = HashSet::from([JID.to_string()]);
        assert!(with_task_journal(journal, retry(Ok(back))).await);
        assert!(apply.ns.get_node(JID).await.unwrap().is_some(), "kept");
        assert!(apply.sync_state.lock().await.held_hard_deletes().is_empty());
    }

    /// A failure while journaling a DESCENDANT holds the whole cascade back.
    #[tokio::test]
    async fn tombstone_is_held_back_when_a_descendant_cannot_be_journaled() {
        let (ns, dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let (root, child, grandchild) = tree(&ns).await;
        // The second append (the first descendant) cannot rotate onto a non-empty `.1`.
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            1,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        std::fs::create_dir_all(journal.rotated_path().join("keep")).unwrap();

        let applied = with_task_journal(journal, async {
            apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10)).await
        })
        .await;

        assert!(applied.is_err());
        for id in [&root, &child, &grandchild] {
            assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
    }

    /// The batched tombstone holds the cascade back when a descendant cannot be
    /// journaled, exactly like the per-row one.
    #[tokio::test]
    async fn batched_tombstone_is_held_back_when_a_descendant_cannot_be_journaled() {
        let (ns, dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let (root, child, grandchild) = tree(&ns).await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            1,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        std::fs::create_dir_all(journal.rotated_path().join("keep")).unwrap();

        let outcome = with_task_journal(journal, async {
            apply_node_upserts_batched(&ns, &pe, &oc, &[tombstone(&root, 4, 10)]).await
        })
        .await;

        assert!(outcome.halted, "the cursor must not advance past it");
        assert_eq!(outcome.applied_up_to, None);
        for id in [&root, &child, &grandchild] {
            assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
    }

    /// Make the stored row of `id` unreadable (`get_node` then errors) and return
    /// what [`make_readable`] needs to put it back.
    fn make_unreadable(dir: &std::path::Path, id: &str) -> String {
        let conn = rusqlite::Connection::open(dir.join("db")).unwrap();
        let created: String = conn
            .query_row("SELECT created_at FROM node WHERE id = ?1", [id], |r| {
                r.get(0)
            })
            .unwrap();
        conn.execute(
            "UPDATE node SET created_at = 'not a time' WHERE id = ?1",
            [id],
        )
        .unwrap();
        created
    }

    fn make_readable(dir: &std::path::Path, id: &str, created: &str) {
        let conn = rusqlite::Connection::open(dir.join("db")).unwrap();
        conn.execute(
            "UPDATE node SET created_at = ?2 WHERE id = ?1",
            [id, created],
        )
        .unwrap();
    }

    /// A tombstone whose local node cannot be read is not settled as "absent": the
    /// live apply fails, so the cursor stays below it and a catch-up is asked for,
    /// and the replayed tombstone removes the node once it reads again.
    #[tokio::test]
    async fn a_live_tombstone_over_an_unreadable_node_holds_the_cursor() {
        const LATER: &str = "00000000-0000-4000-8000-000000b00016";
        let (apply, dir) = daemon_apply(199).await;
        local_text(&apply.ns, JID, "my unsent edit").await;
        let created = make_unreadable(dir.path(), JID);
        assert!(
            apply.ns.get_node(JID).await.is_err(),
            "the fixture node is unreadable"
        );
        let journal = test_journal(dir.path());

        with_task_journal(journal.clone(), async {
            apply.apply(tombstone(JID, 4, 200)).await.unwrap();
            apply.apply(live_upsert(LATER, 1, 202)).await.unwrap();
        })
        .await;

        {
            let st = apply.sync_state.lock().await;
            assert_eq!(st.failed_live_apply_floor(), Some(200), "held at its seq");
            assert_eq!(
                st.last_sync_cursor(),
                Some(199),
                "the later row must not move the cursor past the tombstone"
            );
        }
        tokio::time::timeout(Duration::from_secs(1), apply.gap_catch_up.notified())
            .await
            .expect("a catch-up was requested");

        // The read error clears; the catch-up replays the tombstone.
        make_readable(dir.path(), JID, &created);
        assert!(apply.ns.get_node(JID).await.unwrap().is_some(), "kept");
        with_task_journal(journal.clone(), async {
            apply_change(
                &apply.ns,
                &apply.pending_edges,
                &apply.order_cache,
                tombstone(JID, 4, 200),
            )
            .await
            .unwrap();
        })
        .await;
        assert!(apply.ns.get_node(JID).await.unwrap().is_none(), "removed");
        assert_eq!(journal.read_all().len(), 1, "the text was journaled first");
    }

    /// A replay page whose batched read fails takes the per-row path; a tombstone in
    /// it whose node cannot be read halts the page instead of counting as caught up.
    #[tokio::test]
    async fn a_replayed_tombstone_over_an_unreadable_node_halts_the_page() {
        const LATER: &str = "00000000-0000-4000-8000-000000b00017";
        let (ns, dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        local_text(&ns, JID, "my unsent edit").await;
        let created = make_unreadable(dir.path(), JID);
        let journal = test_journal(dir.path());
        let page = [
            tombstone(JID, 4, 10),
            upsert(LATER, 1, "later", "2026-07-20T10:00:00+00:00", 11),
        ];

        let outcome = with_task_journal(journal.clone(), async {
            apply_node_upserts_batched(&ns, &pe, &oc, &page).await
        })
        .await;
        assert!(outcome.halted, "the cursor must not advance past it");
        assert_eq!(outcome.applied_up_to, None);

        make_readable(dir.path(), JID, &created);
        let outcome = with_task_journal(journal.clone(), async {
            apply_node_upserts_batched(&ns, &pe, &oc, &page).await
        })
        .await;
        assert!(!outcome.halted);
        assert_eq!(outcome.applied_up_to, Some(11));
        assert!(ns.get_node(JID).await.unwrap().is_none(), "removed");
        assert_eq!(journal.read_all().len(), 1, "the text was journaled first");
    }

    const LATE_CHILD: &str = "00000000-0000-4000-8000-0000000000e4";

    /// Run `apply` with a write landing right after the first journaling pass, i.e.
    /// inside the journaling window of a tombstone cascade.
    async fn tombstone_with_write_in_window(batched: bool, write: Write) -> Vec<SupersededEdit> {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let (root, child, _grandchild) = tree(&ns).await;
        let ns2 = ns.clone();
        let (root2, child2) = (root.clone(), child.clone());
        let hook: PassHook = Arc::new(move |pass| {
            let ns = ns2.clone();
            let (root, child) = (root2.clone(), child2.clone());
            Box::pin(async move {
                if pass != 1 {
                    return;
                }
                match write {
                    Write::NewChild => {
                        ns.create_node(Node::new_with_id(
                            LATE_CHILD.into(),
                            "text".into(),
                            "typed while the cascade was being journaled".into(),
                            serde_json::json!({}),
                        ))
                        .await
                        .unwrap();
                        ns.create_parent_edge(LATE_CHILD, &root, InsertPosition::End)
                            .await
                            .unwrap();
                    }
                    Write::EditChild => {
                        let v = ns.get_node(&child).await.unwrap().unwrap().version;
                        ns.update_node(
                            &child,
                            v,
                            NodeUpdate {
                                content: Some("child text, edited in the window".into()),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    }
                }
            })
        });
        AFTER_JOURNAL_PASS
            .scope(hook, async {
                with_task_journal(journal.clone(), async {
                    if batched {
                        apply_node_upserts_batched(&ns, &pe, &oc, &[tombstone(&root, 4, 10)]).await;
                    } else {
                        apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                            .await
                            .unwrap();
                    }
                })
                .await
            })
            .await;
        // Whatever was deleted must be on disk; nothing may be deleted unrecorded.
        let recorded = journal.read_all();
        let late_written = matches!(write, Write::NewChild);
        for id in [root.as_str(), child.as_str(), LATE_CHILD] {
            if id == LATE_CHILD && !late_written {
                continue;
            }
            if ns.get_node(id).await.unwrap().is_none() {
                let has_data_record = recorded.iter().any(|e| e.node_id == id);
                assert!(has_data_record, "{id} was deleted but never journaled");
            }
        }
        recorded
    }

    #[derive(Clone, Copy)]
    enum Write {
        NewChild,
        EditChild,
    }

    /// A child created under the tombstoned node while its cascade was being
    /// journaled is journaled before the delete (per-row and batched).
    #[tokio::test]
    async fn tombstone_journals_a_child_created_during_the_journaling_window() {
        for batched in [false, true] {
            let recorded = tombstone_with_write_in_window(batched, Write::NewChild).await;
            let late = recorded
                .iter()
                .find(|e| e.node_id == LATE_CHILD)
                .unwrap_or_else(|| panic!("batched={batched}: the late child was not journaled"));
            assert_eq!(
                late.losing_content.as_deref(),
                Some("typed while the cascade was being journaled")
            );
        }
    }

    /// A descendant edited during the window is journaled again with the new text.
    #[tokio::test]
    async fn tombstone_rejournals_a_descendant_edited_during_the_journaling_window() {
        for batched in [false, true] {
            let recorded = tombstone_with_write_in_window(batched, Write::EditChild).await;
            let texts: Vec<_> = recorded
                .iter()
                .filter(|e| e.node_id == "00000000-0000-4000-8000-0000000000e2")
                .filter_map(|e| e.losing_content.clone())
                .collect();
            assert_eq!(
                texts,
                vec!["child text", "child text, edited in the window"],
                "batched={batched}"
            );
        }
    }

    /// A descendant deleted and created again under the same id in the instant before
    /// its own delete restarts at the same version (1), so only its creation time says it
    /// is not the node that was journaled: it is kept, and the cloud's delete is held.
    #[tokio::test]
    async fn a_descendant_created_again_with_the_same_id_and_version_is_not_deleted() {
        for mode in ["row", "hard", "batched"] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let (root, child, _g) = tree(&ns).await;
            let original = ns.get_node(&child).await.unwrap().unwrap();
            let (ns2, child2, root2) = (ns.clone(), child.clone(), root.clone());
            type NodeHook =
                Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
            let hook: NodeHook = Arc::new(move |id| {
                let (ns, child, root) = (ns2.clone(), child2.clone(), root2.clone());
                let version = original.version;
                Box::pin(async move {
                    if id == child {
                        ns.delete_node(&child, version).await.unwrap();
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        ns.create_node(Node::new_with_id(
                            child.clone(),
                            "text".into(),
                            "typed again".into(),
                            serde_json::json!({}),
                        ))
                        .await
                        .unwrap();
                        ns.create_parent_edge(&child, &root, InsertPosition::End)
                            .await
                            .unwrap();
                    }
                })
            });
            let held = super::super::reconnect::BEFORE_NODE_DELETE
                .scope(hook, async {
                    with_task_journal(journal.clone(), async {
                        match mode {
                            "hard" => apply_change(
                                &ns,
                                &pe,
                                &oc,
                                RemoteApply::NodeDelete { id: root.clone() },
                            )
                            .await
                            .is_err(),
                            "row" => apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                                .await
                                .is_err(),
                            _ => {
                                apply_node_upserts_batched(
                                    &ns,
                                    &pe,
                                    &oc,
                                    &[tombstone(&root, 4, 10)],
                                )
                                .await
                                .halted
                            }
                        }
                    })
                    .await
                })
                .await;
            assert!(held, "held ({mode})");
            let kept = ns.get_node(&child).await.unwrap().expect("kept");
            assert_eq!(kept.content, "typed again", "{mode}");
            assert!(ns.get_node(&root).await.unwrap().is_some(), "{mode}");
        }
    }

    /// The cascade root deleted and created again under the same id while the
    /// descendants are being deleted restarts at the same version; its new text is in no
    /// journal entry, so the tombstone is held and the new root stays.
    #[tokio::test]
    async fn a_root_created_again_mid_cascade_is_not_deleted_by_a_tombstone() {
        for mode in ["row", "hard", "batched"] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let (root, _child, grandchild) = tree(&ns).await;
            let (ns2, root2) = (ns.clone(), root.clone());
            type NodeHook =
                Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
            let hook: NodeHook = Arc::new(move |id| {
                let (ns, root) = (ns2.clone(), root2.clone());
                let first = grandchild.clone();
                Box::pin(async move {
                    if id == first {
                        let r = ns.get_node(&root).await.unwrap().unwrap();
                        ns.delete_node(&root, r.version).await.unwrap();
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        local_text(&ns, &root, "typed again, never journaled").await;
                    }
                })
            });
            let held = super::super::reconnect::BEFORE_NODE_DELETE
                .scope(hook, async {
                    with_task_journal(journal.clone(), async {
                        match mode {
                            "hard" => apply_change(
                                &ns,
                                &pe,
                                &oc,
                                RemoteApply::NodeDelete { id: root.clone() },
                            )
                            .await
                            .is_err(),
                            "row" => apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                                .await
                                .is_err(),
                            _ => {
                                apply_node_upserts_batched(
                                    &ns,
                                    &pe,
                                    &oc,
                                    &[tombstone(&root, 4, 10)],
                                )
                                .await
                                .halted
                            }
                        }
                    })
                    .await
                })
                .await;
            assert!(held, "held ({mode})");
            assert_eq!(
                ns.get_node(&root).await.unwrap().expect("kept").content,
                "typed again, never journaled",
                "{mode}"
            );
        }
    }

    /// The tenant's refusal of the access check. The mock tenant is one-shot: it refuses
    /// the FIRST check only, and a later check finds nobody there and fails open, so a test
    /// that needs a second refusal sets up a second fixture.
    async fn refusing_gate(ns: &Arc<NodeService>) {
        use crate::cloud_sync::subtree_gate::test_support::{
            http_response, mock_postgrest, signed_in_gate,
        };
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, _req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        ns.set_subtree_access_gate(Arc::new(signed_in_gate(format!("http://{addr}")).await));
    }

    /// A tenant that refuses the access check until the returned flag is set and lets it
    /// through after that (the scalar count 0). Unlike [`refusing_gate`] it answers every
    /// check, so a test can refuse a removal over and over and then grant access.
    async fn switchable_gate(ns: &Arc<NodeService>) -> Arc<std::sync::atomic::AtomicBool> {
        use crate::cloud_sync::subtree_gate::test_support::{http_response, signed_in_gate};
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let allow = Arc::new(AtomicBool::new(false));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let flag = allow.clone();
        tokio::spawn(async move {
            let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
            let refused = http_response("403 Forbidden", body);
            let allowed = http_response("200 OK", "0");
            while let Ok((mut sock, _)) = listener.accept().await {
                let resp = if flag.load(Ordering::SeqCst) {
                    allowed.clone()
                } else {
                    refused.clone()
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        ns.set_subtree_access_gate(Arc::new(signed_in_gate(format!("http://{addr}")).await));
        allow
    }

    /// A tombstone whose delete the access gate refuses (the gated path, no bypass) is
    /// held, not applied: the subtree stays, the row is settled for the cursor (it does
    /// not halt the page) and the id is reported for a retry. Per-row and batched.
    #[tokio::test]
    async fn a_tombstone_the_access_gate_refuses_is_held_and_not_applied() {
        for batched in [false, true] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let (root, child, grandchild) = tree(&ns).await;
            refusing_gate(&ns).await;
            let held = with_task_journal(journal.clone(), async {
                if batched {
                    let out =
                        apply_node_upserts_batched(&ns, &pe, &oc, &[tombstone(&root, 4, 10)]).await;
                    assert!(!out.halted, "batched: the page is not halted");
                    assert_eq!(
                        out.applied_up_to,
                        Some(10),
                        "batched: the cursor may pass it"
                    );
                    out.held_tombstones == [root.clone()]
                } else {
                    let applied = apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                        .await
                        .expect("per-row: the row is settled, not failed");
                    applied.held_tombstone
                }
            })
            .await;
            assert!(held, "batched={batched}: reported as held");
            for id in [&root, &child, &grandchild] {
                assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
            }
            // The cascade's journal protection is held with the removal (exempt from the
            // age limit and from eviction), in both paths.
            let group = format!("tombstone:{root}");
            assert!(
                !journal.protected_in(&group).is_empty(),
                "batched={batched}"
            );
            assert!(journal.is_held(&group), "batched={batched}: marked held");
        }
    }

    /// The catch-up goes on past a tombstone the tenant's access check refuses: the rows
    /// after it in the page are applied, the page's watermark covers them, and the
    /// removal is reported held. Before, one permanently refused tombstone halted the
    /// page (and every page after it) at every cycle. Per-row and batched.
    #[tokio::test]
    async fn the_page_goes_on_past_a_tombstone_the_access_gate_refuses() {
        const LATER: &str = "00000000-0000-4000-8000-0000000000f1";
        for batched in [false, true] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let (root, child, grandchild) = tree(&ns).await;
            refusing_gate(&ns).await;
            let page = vec![
                tombstone(&root, 4, 10),
                upsert(
                    LATER,
                    1,
                    "after the refused tombstone",
                    "2026-01-01T00:00:00+00:00",
                    11,
                ),
            ];
            let out = with_task_journal(journal.clone(), async {
                if batched {
                    apply_node_upserts_batched(&ns, &pe, &oc, &page).await
                } else {
                    apply_page_per_row(&ns, &pe, &oc, &page).await
                }
            })
            .await;
            assert!(!out.halted, "batched={batched}: not halted");
            assert_eq!(out.applied_up_to, Some(11), "batched={batched}: watermark");
            assert_eq!(
                out.held_tombstones,
                std::slice::from_ref(&root),
                "batched={batched}"
            );
            assert_eq!(
                ns.get_node(LATER).await.unwrap().expect("applied").content,
                "after the refused tombstone",
                "batched={batched}: the row after the tombstone landed"
            );
            for id in [&root, &child, &grandchild] {
                assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
            }
        }
    }

    /// A tombstone refused by the tenant, delivered live: nothing is deleted, the cursor
    /// passes the row (no cursor hold: the retry does not depend on a replay window), and
    /// the node is remembered, durably, for the catch-up. A hard DELETE that the gate
    /// refuses is NOT remembered as a held tombstone (it has its own retry).
    #[tokio::test]
    async fn a_live_tombstone_the_access_gate_refuses_is_remembered_and_the_cursor_passes_it() {
        let (apply, dir) = daemon_apply(0).await;
        let (root, child, grandchild) = tree(&apply.ns).await;
        refusing_gate(&apply.ns).await;
        let journal = test_journal(dir.path());
        with_task_journal(journal.clone(), async {
            apply
                .apply(tombstone(&root, 4, 10))
                .await
                .expect("the row is settled");
        })
        .await;
        {
            let st = apply.sync_state.lock().await;
            assert_eq!(st.held_tombstones(), std::slice::from_ref(&root));
            assert_eq!(st.failed_live_apply_floor(), None, "no cursor hold");
            assert_eq!(st.last_sync_cursor(), Some(10), "the cursor passed the row");
        }
        for id in [&root, &child, &grandchild] {
            assert!(apply.ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
        // Durable: a restart still knows it.
        let reloaded = SyncStateManager::load(dir.path().join("sync_state.json")).unwrap();
        assert_eq!(reloaded.held_tombstones(), std::slice::from_ref(&root));
    }

    /// A hard DELETE that the access gate refuses is not a tombstone: it keeps its own
    /// retry (`held_hard_deletes`, which the catch-up applies by id) and is not parked as a
    /// held tombstone, whose retry would look for a cloud row that is gone.
    #[tokio::test]
    async fn a_live_hard_delete_the_access_gate_refuses_keeps_its_own_retry() {
        let (apply, dir) = daemon_apply(0).await;
        let (root, child, grandchild) = tree(&apply.ns).await;
        refusing_gate(&apply.ns).await;
        let journal = test_journal(dir.path());
        with_task_journal(journal, async {
            apply
                .apply(RemoteApply::NodeDelete { id: root.clone() })
                .await
                .expect("a refused hard delete is parked, not failed");
        })
        .await;
        let st = apply.sync_state.lock().await;
        assert!(st.held_tombstones().is_empty(), "not a held tombstone");
        assert_eq!(
            st.held_hard_deletes(),
            std::slice::from_ref(&root),
            "its own retry"
        );
        drop(st);
        for id in [&root, &child, &grandchild] {
            assert!(apply.ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
    }

    /// The catch-up tries a held tombstone again at each cycle: while the tenant still
    /// refuses it stays held (and the cycle reports it, without deleting anything), a
    /// failed fetch leaves it held, and a row that is live again, or that the cloud no
    /// longer returns, settles it with nothing deleted.
    #[tokio::test]
    async fn the_catch_up_keeps_a_held_tombstone_while_the_tenant_refuses_it() {
        let (apply, dir) = daemon_apply(0).await;
        let (root, child, grandchild) = tree(&apply.ns).await;
        refusing_gate(&apply.ns).await;
        apply.sync_state.lock().await.hold_tombstone(&root);
        let journal = test_journal(dir.path());
        let live = live_edges_of(&apply);
        let retry = |rows: anyhow::Result<Vec<RemoteApply>>| {
            let (ns, st, live, root) = (
                apply.ns.clone(),
                apply.sync_state.clone(),
                live.clone(),
                root.clone(),
            );
            async move {
                super::super::reconnect::retry_held_tombstones(&ns, &st, &live, |ids| async move {
                    assert_eq!(ids, [root]);
                    rows
                })
                .await
            }
        };
        let kept = || async {
            for id in [&root, &child, &grandchild] {
                assert!(apply.ns.get_node(id).await.unwrap().is_some(), "{id} kept");
            }
        };

        // The tenant refuses again: held, nothing deleted, not done. The journal
        // protection of the cascade is held with it (the text of what was deleted would
        // otherwise age out), and lasts as long as the removal is held.
        let group = format!("tombstone:{root}");
        let refused = Ok(vec![tombstone(&root, 4, 10)]);
        assert!(!with_task_journal(journal.clone(), retry(refused)).await);
        kept().await;
        assert_eq!(
            apply.sync_state.lock().await.held_tombstones(),
            std::slice::from_ref(&root)
        );
        assert!(!journal.protected_in(&group).is_empty(), "protected");
        assert!(journal.is_held(&group), "and marked held");

        // The cloud cannot be asked: held.
        let offline = Err(anyhow::anyhow!("offline"));
        assert!(!with_task_journal(journal.clone(), retry(offline)).await);
        kept().await;
        assert_eq!(
            apply.sync_state.lock().await.held_tombstones(),
            std::slice::from_ref(&root)
        );

        // The row is live again: the delete no longer stands.
        let live_again = Ok(vec![upsert(
            &root,
            5,
            "root text again",
            "2099-01-01T00:00:00+00:00",
            12,
        )]);
        assert!(with_task_journal(journal.clone(), retry(live_again)).await);
        kept().await;
        assert!(apply.sync_state.lock().await.held_tombstones().is_empty());
        assert_eq!(
            apply.ns.get_node(&root).await.unwrap().unwrap().content,
            "root text",
            "the live row is the replay's to apply, not the retry's"
        );
        assert!(
            journal.protected_in(&group).is_empty() && !journal.is_held(&group),
            "a held entry released without completing releases its protection too"
        );

        // The cloud no longer returns the row (swept, or hidden from this person): nothing
        // left to apply, and nothing deleted; the protection goes with the held entry.
        apply.sync_state.lock().await.hold_tombstone(&root);
        journal.protect(&group, [root.clone()]).unwrap();
        journal.hold(&group).unwrap();
        assert!(with_task_journal(journal.clone(), retry(Ok(Vec::new()))).await);
        kept().await;
        assert!(apply.sync_state.lock().await.held_tombstones().is_empty());
        assert!(
            journal.protected_in(&group).is_empty() && !journal.is_held(&group),
            "released with the held entry"
        );
    }

    /// A removal refused again and again does not journal the same text again: the
    /// journal skips a record identical to the node's last one, so each retry costs no
    /// new records.
    #[tokio::test]
    async fn a_repeat_retry_does_not_journal_the_same_text_again() {
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let (root, ..) = tree(&ns).await;
        let _tenant = switchable_gate(&ns).await;
        let attempt = || async {
            with_task_journal(journal.clone(), async {
                let applied = apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                    .await
                    .unwrap();
                assert!(applied.held_tombstone);
            })
            .await;
            journal.read_all().len()
        };
        let first = attempt().await;
        assert!(first > 0, "the first attempt journaled the text");
        assert_eq!(attempt().await, first, "a retry journals nothing new");
        assert_eq!(attempt().await, first, "nor the next one");
    }

    /// A held node edited while the removal was held gets a record of its newer text
    /// before it is deleted, when access is later granted; the first record stays.
    #[tokio::test]
    async fn a_held_node_edited_meanwhile_is_journaled_again_when_access_is_granted() {
        let (apply, dir) = daemon_apply(0).await;
        let (root, child, grandchild) = tree(&apply.ns).await;
        let tenant = switchable_gate(&apply.ns).await;
        let journal = test_journal(dir.path());
        let live = live_edges_of(&apply);
        apply.sync_state.lock().await.hold_tombstone(&root);
        with_task_journal(journal.clone(), async {
            let applied = apply_change(
                &apply.ns,
                &apply.pending_edges,
                &apply.order_cache,
                tombstone(&root, 4, 10),
            )
            .await
            .unwrap();
            assert!(applied.held_tombstone, "refused, so held");
        })
        .await;

        let v = apply.ns.get_node(&child).await.unwrap().unwrap().version;
        apply
            .ns
            .update_node(
                &child,
                v,
                NodeUpdate {
                    content: Some("child, edited while held".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        tenant.store(true, std::sync::atomic::Ordering::SeqCst);

        let done = with_task_journal(journal.clone(), async {
            super::super::reconnect::retry_held_tombstones(
                &apply.ns,
                &apply.sync_state,
                &live,
                |_| async { Ok(vec![tombstone(&root, 4, 10)]) },
            )
            .await
        })
        .await;

        assert!(done, "the tenant lets it through now");
        for id in [&root, &child, &grandchild] {
            assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id} gone");
        }
        let records = journal.read_all();
        let of_child = |text: &str| {
            records
                .iter()
                .any(|r| r.node_id == child && r.losing_content.as_deref() == Some(text))
        };
        assert!(of_child("child, edited while held"), "the newer text");
        assert!(of_child("child text"), "the first text is still there");
        assert!(apply.sync_state.lock().await.held_tombstones().is_empty());
        let group = format!("tombstone:{root}");
        assert!(
            journal.protected_in(&group).is_empty() && !journal.is_held(&group),
            "the completed removal released its protection"
        );
    }

    /// A held hard delete that cannot be applied is retried at a bounded number of
    /// catch-ups, then left (still held, not asked about again) until a new cloud delete of
    /// the node holds it again.
    #[tokio::test]
    async fn a_held_hard_delete_is_retried_a_bounded_number_of_times() {
        use nodespace_sync::state::MAX_CATCH_UP_RETRIES;
        let (apply, dir) = daemon_apply(0).await;
        local_text(&apply.ns, JID, "my unsent edit").await;
        apply.sync_state.lock().await.hold_hard_delete(JID);
        let live = live_edges_of(&apply);
        let asked = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let blocked = blocked_journal(dir.path());
        let retry = || {
            let (ns, st, live, asked) = (
                apply.ns.clone(),
                apply.sync_state.clone(),
                live.clone(),
                asked.clone(),
            );
            with_task_journal(blocked.clone(), async move {
                super::super::reconnect::retry_held_hard_deletes(&ns, &st, &live, |_| async move {
                    asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(HashSet::new())
                })
                .await
            })
        };

        for _ in 0..MAX_CATCH_UP_RETRIES + 3 {
            retry().await;
        }
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            MAX_CATCH_UP_RETRIES,
            "asked about at the bounded number of catch-ups only"
        );
        assert_eq!(apply.sync_state.lock().await.held_hard_deletes(), [JID]);
        assert!(apply.ns.get_node(JID).await.unwrap().is_some());

        // Past the bound it is still tried, once per interval: a cause that lasted through
        // the quick retries is not left until a restart.
        apply
            .sync_state
            .lock()
            .await
            .age_held_retries(nodespace_sync::state::HELD_RETRY_AFTER);
        retry().await;
        retry().await;
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            MAX_CATCH_UP_RETRIES + 1,
            "one more try after the interval, then none until the next"
        );

        // A new cloud delete of the node: held again, and retried again.
        with_task_journal(blocked.clone(), async {
            apply
                .apply(RemoteApply::NodeDelete { id: JID.into() })
                .await
                .unwrap();
        })
        .await;
        retry().await;
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            MAX_CATCH_UP_RETRIES + 2
        );
    }

    /// A cut row whose by-id fetch keeps failing to apply is retried at a bounded number of
    /// catch-ups, then left until a new cut row holds it again.
    #[tokio::test]
    async fn a_held_node_refetch_is_retried_a_bounded_number_of_times() {
        use nodespace_sync::state::MAX_CATCH_UP_RETRIES;
        let (apply, _dir) = daemon_apply(500).await;
        apply.refetch_node(400, Some(JID.to_string())).await;
        let live = live_edges_of(&apply);
        let asked = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let fetch = || {
            let asked = asked.clone();
            move |_ids: Vec<String>| async move {
                asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(vec![node_upsert_with_content(JID, "the whole row")])
            }
        };
        for _ in 0..MAX_CATCH_UP_RETRIES + 3 {
            failing_create(
                JID,
                || NodeServiceError::QueryFailed("database is locked".into()),
                super::super::reconnect::fetch_held_node_refetches(
                    &apply.ns,
                    &apply.sync_state,
                    &live,
                    fetch(),
                ),
            )
            .await;
        }
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            MAX_CATCH_UP_RETRIES
        );
        assert_eq!(apply.sync_state.lock().await.held_node_refetches(), [JID]);

        // A new cut row for the node holds it again: the next catch-up fetches and lands it.
        apply.refetch_node(450, Some(JID.to_string())).await;
        assert!(
            super::super::reconnect::fetch_held_node_refetches(
                &apply.ns,
                &apply.sync_state,
                &live,
                fetch(),
            )
            .await
        );
        assert_eq!(
            apply.ns.get_node(JID).await.unwrap().unwrap().content,
            "the whole row"
        );
        assert!(apply
            .sync_state
            .lock()
            .await
            .held_node_refetches()
            .is_empty());
    }

    /// A held tombstone the tenant keeps refusing is retried at a bounded number of
    /// catch-ups; the last retry is logged once, naming the node; then it is left until the
    /// tombstone arrives again, after which it is retried and, once allowed, applied.
    #[tokio::test]
    async fn a_held_tombstone_is_retried_a_bounded_number_of_times_and_logged_once() {
        use nodespace_sync::state::MAX_CATCH_UP_RETRIES;
        #[derive(Clone, Default)]
        struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
            type Writer = LogBuf;
            fn make_writer(&'a self) -> LogBuf {
                self.clone()
            }
        }
        crate::test_log::keep_every_callsite_enabled();
        let (apply, dir) = daemon_apply(0).await;
        let (root, ..) = tree(&apply.ns).await;
        let tenant = switchable_gate(&apply.ns).await;
        apply.sync_state.lock().await.hold_tombstone(&root);
        let journal = test_journal(dir.path());
        let live = live_edges_of(&apply);
        let logs = LogBuf::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::WARN)
                .finish(),
        );
        let asked = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let retry = || {
            let (ns, st, live, asked, root) = (
                apply.ns.clone(),
                apply.sync_state.clone(),
                live.clone(),
                asked.clone(),
                root.clone(),
            );
            with_task_journal(journal.clone(), async move {
                super::super::reconnect::retry_held_tombstones(&ns, &st, &live, |_| async move {
                    asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(vec![tombstone(&root, 4, 10)])
                })
                .await
            })
        };

        for _ in 0..MAX_CATCH_UP_RETRIES + 3 {
            retry().await;
        }
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            MAX_CATCH_UP_RETRIES
        );
        assert_eq!(
            apply.sync_state.lock().await.held_tombstones(),
            std::slice::from_ref(&root)
        );
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let left: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("up to the bound without settling"))
            .collect();
        assert_eq!(left.len(), 1, "logged once: {text}");
        assert!(left[0].contains(&root), "names the node: {}", left[0]);

        // The tombstone arrives again (still refused): retried again, and applied once the
        // tenant allows it.
        with_task_journal(journal.clone(), async {
            apply.apply(tombstone(&root, 5, 20)).await.unwrap();
        })
        .await;
        tenant.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(retry().await);
        assert!(apply.ns.get_node(&root).await.unwrap().is_none());
        assert!(apply.sync_state.lock().await.held_tombstones().is_empty());
    }

    /// The catch-up logs ONCE per cycle, at warn, how many removals stay held, however
    /// many there are.
    #[tokio::test]
    async fn the_catch_up_logs_once_how_many_held_removals_stay_held() {
        #[derive(Clone, Default)]
        struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
            type Writer = LogBuf;
            fn make_writer(&'a self) -> LogBuf {
                self.clone()
            }
        }
        const SECOND: &str = "00000000-0000-4000-8000-0000000000e9";

        crate::test_log::keep_every_callsite_enabled();
        let (apply, dir) = daemon_apply(0).await;
        let (root, ..) = tree(&apply.ns).await;
        local_text(&apply.ns, SECOND, "a second root").await;
        let _tenant = switchable_gate(&apply.ns).await;
        {
            let mut st = apply.sync_state.lock().await;
            st.hold_tombstone(&root);
            st.hold_tombstone(SECOND);
        }
        let journal = test_journal(dir.path());
        let live = live_edges_of(&apply);
        let logs = LogBuf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let done = with_task_journal(journal, async {
            super::super::reconnect::retry_held_tombstones(
                &apply.ns,
                &apply.sync_state,
                &live,
                |_| async { Ok(vec![tombstone(&root, 4, 10), tombstone(SECOND, 4, 11)]) },
            )
            .await
        })
        .await;

        assert!(!done, "both are refused again");
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let summary: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("refused stay held"))
            .collect();
        assert_eq!(summary.len(), 1, "one summary line per cycle: {text}");
        assert!(summary[0].contains("held=2"), "{}", summary[0]);
    }

    /// Once the tenant lets the removal through, the retry applies the tombstone as the
    /// replay would (the text is journaled first) and releases it.
    #[tokio::test]
    async fn the_catch_up_applies_a_held_tombstone_once_the_tenant_allows_it() {
        let (apply, dir) = daemon_apply(0).await;
        let (root, child, grandchild) = tree(&apply.ns).await;
        apply.sync_state.lock().await.hold_tombstone(&root);
        let journal = test_journal(dir.path());
        let live = live_edges_of(&apply);

        let done = with_task_journal(journal.clone(), async {
            super::super::reconnect::retry_held_tombstones(
                &apply.ns,
                &apply.sync_state,
                &live,
                |_| async { Ok(vec![tombstone(&root, 4, 10)]) },
            )
            .await
        })
        .await;

        assert!(done);
        for id in [&root, &child, &grandchild] {
            assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id} gone");
        }
        assert!(apply.sync_state.lock().await.held_tombstones().is_empty());
        assert!(
            !journal.read_all().is_empty(),
            "the text was journaled before the delete"
        );
    }

    /// A descendant EDITED after the final journaling pass and before its own delete
    /// (the access-gate round trip of a cascade, say) is kept: the tombstone is not
    /// applied (the cursor holds) and the new text survives. Per-row and batched.
    #[tokio::test]
    async fn a_descendant_edit_after_the_final_pass_is_not_deleted() {
        for batched in [false, true] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let (root, child, _g) = tree(&ns).await;
            let v = ns.get_node(&child).await.unwrap().unwrap().version;
            let (ns2, child2) = (ns.clone(), child.clone());
            type NodeHook =
                Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
            let hook: NodeHook = Arc::new(move |id| {
                let (ns, child) = (ns2.clone(), child2.clone());
                Box::pin(async move {
                    if id == child {
                        ns.update_node(
                            &child,
                            v,
                            NodeUpdate {
                                content: Some("typed after the final pass".into()),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    }
                })
            });
            let failed = super::super::reconnect::BEFORE_NODE_DELETE
                .scope(hook, async {
                    with_task_journal(journal.clone(), async {
                        if batched {
                            apply_node_upserts_batched(&ns, &pe, &oc, &[tombstone(&root, 4, 10)])
                                .await
                                .halted
                        } else {
                            apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                                .await
                                .is_err()
                        }
                    })
                    .await
                })
                .await;
            assert!(failed, "batched={batched}: the tombstone is held back");
            assert_eq!(
                ns.get_node(&child).await.unwrap().unwrap().content,
                "typed after the final pass",
                "batched={batched}"
            );
            assert!(ns.get_node(&root).await.unwrap().is_some());
        }
    }

    /// A tombstone held back after the pushed copies were written (a descendant is
    /// edited after the last journaling pass) is retried without writing them again, and
    /// the edited descendant gets the ordinary copy of its newer text.
    #[tokio::test]
    async fn a_held_tombstone_does_not_save_the_pushed_copies_again_on_retry() {
        type NodeHook =
            Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[0], &ids[1], &ids[2]], 1).await;
            let child = apply.ns.get_node(&ids[1]).await.unwrap().unwrap();
            let (ns2, child_id) = (apply.ns.clone(), ids[1].clone());
            let hook: NodeHook = Arc::new(move |id| {
                let (ns, child_id) = (ns2.clone(), child_id.clone());
                let v = child.version;
                Box::pin(async move {
                    if id == child_id {
                        ns.update_node(
                            &child_id,
                            v,
                            NodeUpdate {
                                content: Some("typed after the final pass".into()),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    }
                })
            });
            let held = with_task_journal(journal.clone(), async {
                super::super::reconnect::BEFORE_NODE_DELETE
                    .scope(hook, async {
                        if batched {
                            apply_node_upserts_batched(
                                &apply.ns,
                                &apply.pending_edges,
                                &apply.order_cache,
                                &[tombstone(&ids[0], 1, 10)],
                            )
                            .await
                            .halted
                        } else {
                            apply_change(
                                &apply.ns,
                                &apply.pending_edges,
                                &apply.order_cache,
                                tombstone(&ids[0], 1, 10),
                            )
                            .await
                            .is_err()
                        }
                    })
                    .await
            })
            .await;
            assert!(held, "batched={batched}: held back");
            assert_eq!(journal.read_all().len(), 3, "one pushed copy per note");
            {
                let st = apply.sync_state.lock().await;
                let kept = st.pushed_edits_of(&ids);
                assert_eq!(
                    kept.len(),
                    2,
                    "batched={batched}: the grandchild the first attempt deleted lost its record at once; the notes still there keep theirs"
                );
                assert!(!kept.contains_key(&ids[2]), "batched={batched}");
                assert!(
                    kept.values().all(|e| e.saved),
                    "batched={batched}: each record knows its copy is written"
                );
            }

            tombstone_both_ways_at(&apply, &journal, &ids[0], 1, batched).await;
            for id in &ids {
                assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id}");
            }
            {
                let st = apply.sync_state.lock().await;
                assert!(
                    ids.iter().all(|id| !st.has_pushed_edit(id)),
                    "batched={batched}: the notes the first attempt deleted lose their records too"
                );
            }
            let rows = journal.read_all();
            let count = |id: &str, cause: ConflictCause| {
                rows.iter()
                    .filter(|e| e.node_id == id && e.cause == cause)
                    .count()
            };
            for id in &ids {
                assert_eq!(
                    count(id, ConflictCause::PushedEditLost),
                    1,
                    "batched={batched}: {id} saved once: {rows:?}"
                );
            }
            let newer: Vec<_> = rows
                .iter()
                .filter(|e| e.cause == ConflictCause::DeleteWins)
                .collect();
            assert_eq!(newer.len(), 1, "{rows:?}");
            assert_eq!(
                newer[0].losing_content.as_deref(),
                Some("typed after the final pass")
            );
        }
    }

    /// A descendant held as synced with an unsaved pushed edit is recorded with the pushed
    /// text on the first pass. When the journaling runs on (another descendant changed)
    /// and the person then edits that descendant, a later pass records the edit itself,
    /// not the pushed text again: the delete removes no text that is not on disk.
    #[tokio::test]
    async fn an_edit_made_after_the_pushed_copy_was_journaled_is_journaled_itself() {
        for batched in [false, true] {
            let (apply, _dir, ids, journal) = synced_tree(&[0, 1, 2]).await;
            pushed(&apply, &[&ids[1]], 1).await;
            let (ns, child, grandchild) = (apply.ns.clone(), ids[1].clone(), ids[2].clone());
            // After pass 1 the grandchild is edited, so pass 2 runs and finds it; after
            // pass 2 the child, whose pushed copy pass 1 wrote, is edited.
            let hook: PassHook = Arc::new(move |pass| {
                let target = match pass {
                    1 => Some(grandchild.clone()),
                    2 => Some(child.clone()),
                    _ => None,
                };
                let ns = ns.clone();
                Box::pin(async move {
                    let Some(target) = target else {
                        return;
                    };
                    let n = ns.get_node(&target).await.unwrap().unwrap();
                    ns.update_node(
                        &target,
                        n.version,
                        NodeUpdate {
                            content: Some(format!("typed after pass {pass}")),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                })
            });
            AFTER_JOURNAL_PASS
                .scope(
                    hook,
                    tombstone_both_ways_at(&apply, &journal, &ids[0], 1, batched),
                )
                .await;

            for id in &ids {
                assert!(apply.ns.get_node(id).await.unwrap().is_none(), "{id}");
            }
            let rows = rows_of(&journal, &ids[1]);
            assert!(
                rows.iter()
                    .any(|e| e.losing_content.as_deref() == Some("typed after pass 2")),
                "batched={batched}: the child's newer text was deleted unsaved: {rows:?}"
            );
            assert_eq!(
                rows.iter()
                    .filter(|e| e.cause == ConflictCause::PushedEditLost)
                    .count(),
                1,
                "batched={batched}: the pushed text is saved once: {rows:?}"
            );
            assert!(
                rows_of(&journal, &ids[2])
                    .iter()
                    .any(|e| e.losing_content.as_deref() == Some("typed after pass 1")),
                "batched={batched}: the grandchild's edit is saved"
            );
        }
    }

    /// A held tombstone (the subtree changed after it was journaled) keeps its
    /// journaled nodes' records through journal rotation; the completed retry
    /// releases them.
    #[tokio::test]
    async fn a_held_tombstone_protects_its_records_through_rotation() {
        let (ns, dir) = test_ns().await;
        // Cap 1 byte: every append rotates.
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            1,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let (root, child, _g) = tree(&ns).await;
        let v = ns.get_node(&child).await.unwrap().unwrap().version;
        let (ns2, child2) = (ns.clone(), child.clone());
        type NodeHook =
            Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
        let hook: NodeHook = Arc::new(move |id| {
            let (ns, child) = (ns2.clone(), child2.clone());
            Box::pin(async move {
                if id == child {
                    ns.update_node(
                        &child,
                        v,
                        NodeUpdate {
                            content: Some("typed after the final pass".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                }
            })
        });
        with_task_journal(journal.clone(), async {
            let r = super::super::reconnect::BEFORE_NODE_DELETE
                .scope(hook, async {
                    apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10)).await
                })
                .await;
            assert!(r.is_err(), "held");
            // The held operation's grandchild was deleted already; its record is the
            // only copy. Unrelated losses rotate the journal repeatedly.
            for i in 0..5 {
                journal
                    .record(&SupersededEdit::new(
                        format!("other{i}"),
                        ConflictCause::Occ,
                    ))
                    .unwrap();
            }
            let ids: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
            assert!(
                ids.contains(&"00000000-0000-4000-8000-0000000000e3".to_string()),
                "the deleted grandchild's record survived rotation: {ids:?}"
            );
        })
        .await;
    }

    fn data_node(id: &str, version: i64) -> nodespace_core::Node {
        let mut n = Node::new_with_id(
            id.into(),
            "text".into(),
            format!("text of {id}"),
            serde_json::json!({}),
        );
        n.version = version;
        n
    }

    /// A subtree that cannot be enumerated is NOT reported journaled (the delete
    /// must not happen), and nothing is recorded.
    #[tokio::test]
    async fn an_unreadable_subtree_is_not_reported_journaled() {
        let mut recorded = 0;
        let ok = journal_subtree_until_stable_with(
            "root",
            ConflictCause::DeleteWins,
            || async {
                Err::<Vec<nodespace_core::Node>, _>(NodeServiceError::query_failed(
                    "level unreadable".to_string(),
                ))
            },
            |_| async { HashSet::new() },
            |_| {
                recorded += 1;
                true
            },
        )
        .await;
        assert!(ok.is_none(), "fail closed: keep the subtree");
        assert_eq!(recorded, 0);
    }

    /// A failing append makes the whole subtree "not journaled".
    #[tokio::test]
    async fn a_failing_append_is_not_reported_journaled() {
        let ok = journal_subtree_until_stable_with(
            "root",
            ConflictCause::DeleteWins,
            || async { Ok(vec![data_node("a", 1)]) },
            |_| async { HashSet::new() },
            |_| false,
        )
        .await;
        assert!(ok.is_none());
    }

    /// An unchanged subtree is journaled once and verified by an empty second pass.
    #[tokio::test]
    async fn a_settled_subtree_is_journaled_exactly_once() {
        let mut recorded = Vec::new();
        let mut passes = 0;
        let nodes = vec![data_node("a", 1), data_node("b", 3)];
        let ok = journal_subtree_until_stable_with(
            "root",
            ConflictCause::DeleteWins,
            || {
                passes += 1;
                let nodes = nodes.clone();
                async move { Ok(nodes) }
            },
            |_| async { HashSet::new() },
            |e| {
                recorded.push(e.node_id);
                true
            },
        )
        .await;
        assert!(ok.is_some());
        assert_eq!(recorded, vec!["a", "b"]);
        assert_eq!(passes, 2, "one journaling pass, one verifying pass");
    }

    /// A node deleted and created again between two passes, with the same id and
    /// version, is another node: it is journaled again.
    #[tokio::test]
    async fn a_node_created_again_between_passes_is_journaled_again() {
        let first = data_node("a", 1);
        let mut second = data_node("a", 1);
        second.created_at = first.created_at + chrono::Duration::seconds(1);
        let mut recorded = 0;
        let mut pass = 0;
        let ok = journal_subtree_until_stable_with(
            "root",
            ConflictCause::DeleteWins,
            || {
                pass += 1;
                let n = if pass == 1 {
                    first.clone()
                } else {
                    second.clone()
                };
                async move { Ok(vec![n]) }
            },
            |_| async { HashSet::new() },
            |_| {
                recorded += 1;
                true
            },
        )
        .await;
        assert!(ok.is_some());
        assert_eq!(recorded, 2);
    }

    /// A subtree that changes on every pass is given up on after the cap.
    #[tokio::test]
    async fn a_subtree_that_never_settles_is_not_reported_journaled() {
        let mut version = 0;
        let mut passes = 0;
        let ok = journal_subtree_until_stable_with(
            "root",
            ConflictCause::DeleteWins,
            || {
                version += 1;
                passes += 1;
                let v = version;
                async move { Ok(vec![data_node("a", v)]) }
            },
            |_| async { HashSet::new() },
            |_| true,
        )
        .await;
        assert!(ok.is_none());
        assert_eq!(passes, MAX_JOURNAL_PASSES);
    }

    /// The forced apply refuses when the row moved past the snapshot version.
    #[tokio::test]
    async fn forced_upsert_refuses_a_row_past_the_snapshot_version() {
        let (ns, _dir) = test_ns().await;
        local_text(&ns, JID, "mine").await;
        let v = ns.get_node(JID).await.unwrap().unwrap().version;
        ns.update_node(
            JID,
            v,
            NodeUpdate {
                content: Some("typed after the snapshot".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let RemoteApply::NodeUpsert { node } =
            upsert(JID, 9, "cloud", "2099-01-01T00:00:00+00:00", 12)
        else {
            unreachable!()
        };
        let core = node.to_core_node();

        let out = apply_node_upsert_forced(&ns, JID, &core, core.version, Some(v))
            .await
            .unwrap();

        assert_eq!(out, UpsertApplied::LocalRetained);
        assert_eq!(
            ns.get_node(JID).await.unwrap().unwrap().content,
            "typed after the snapshot"
        );
    }

    // ── The pull never lets a cloud change touch an AI chat (ADR-085 §3) ──────────

    const CLOUD_CHAT: &str = "cccccccc-0000-0000-0000-000000000001";
    const CLOUD_MSG: &str = "cccccccc-0000-0000-0000-000000000002";
    const LOCAL_PAGE: &str = "bbbbbbbb-0000-0000-0000-000000000001";
    const CLOUD_MSG2: &str = "cccccccc-0000-0000-0000-0000000000d2";

    fn chat_row(
        id: &str,
        node_type: &str,
        content: &str,
        version: i64,
        sync_seq: i64,
    ) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "node_type": node_type,
                    // A valid chat row: a chat that failed validation would be refused
                    // by the batch for the wrong reason and mask a missing guard.
                    "properties": if node_type == "ai-chat-message" { serde_json::json!({}) } else { serde_json::json!({ "ai-chat": { "agent": "nodespace" } }) },
                    "content": content,
                    "version": version,
                    "sync_seq": sync_seq,
                }))
                .unwrap(),
            ),
        }
    }

    fn edge(kind: &str, from: &str, to: &str) -> RemoteApply {
        RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": format!("{from}-{to}-{kind}"),
                    "in_node": from,
                    "out_node": to,
                    "relationship_type": kind,
                }))
                .unwrap(),
            ),
        }
    }

    /// An order cache whose gate reads `setting`.
    fn cache_with_setting(
        ns: &Arc<NodeService>,
        setting: nodespace_sync::chat_policy::ChatSyncSetting,
    ) -> OrderCache {
        Arc::new(Mutex::new(
            EdgeCache::default().with_chat_gate(ChatGate::new(setting, ns.clone())),
        ))
    }

    /// With chat sync off, no cloud change creates, updates or deletes a chat: not a
    /// new chat row, not an edit of a local chat, not its tombstone, hard delete, or
    /// any edge touching it. A frozen cloud copy never overwrites what the person
    /// continued locally. Each change is settled (durable), so a cursor may pass it.
    #[tokio::test]
    async fn the_pull_ignores_every_cloud_change_to_a_chat() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let setting = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        let oc = cache_with_setting(&ns, setting.clone());

        // A local chat the person kept working in, and an ordinary page.
        ns.create_node(Node::new_with_id(
            CLOUD_CHAT.into(),
            "ai-chat-native".into(),
            "Local title".into(),
            serde_json::json!({ "agent": "nodespace" }),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            LOCAL_PAGE.into(),
            "text".into(),
            "A page".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let before = ns.get_node(CLOUD_CHAT).await.unwrap().unwrap();

        let changes = vec![
            // An edit of the local chat from a frozen cloud copy.
            chat_row(
                CLOUD_CHAT,
                "ai-chat-native",
                "Frozen cloud title",
                before.version + 5,
                10,
            ),
            // A chat created on another device, and its message.
            chat_row(
                "cccccccc-0000-0000-0000-0000000000b1",
                "ai-chat-pty",
                "Other device",
                1,
                11,
            ),
            chat_row(CLOUD_MSG, "ai-chat-message", "a message", 1, 12),
            // Edges: page -> chat, chat -> message, chat's membership.
            edge("has_child", LOCAL_PAGE, CLOUD_CHAT),
            edge("has_child", CLOUD_CHAT, CLOUD_MSG),
            edge(
                "member_of",
                "c0000000-0000-0000-0000-000000000001",
                CLOUD_CHAT,
            ),
            // Its deletion, as a tombstone and as a hard delete.
            RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": CLOUD_CHAT, "node_type": "ai-chat-native", "content": "", "properties": {},
                        "version": before.version + 9, "sync_seq": 13, "is_deleted": true,
                    }))
                    .unwrap(),
                ),
            },
            RemoteApply::NodeDelete {
                id: CLOUD_CHAT.into(),
            },
        ];
        for change in changes {
            let applied = apply_change(&ns, &pe, &oc, change.clone()).await.unwrap();
            assert!(applied.durable, "settled so a cursor may pass: {change:?}");
            assert!(
                applied.local_version.is_none(),
                "nothing written: {change:?}"
            );
        }

        let after = ns
            .get_node(CLOUD_CHAT)
            .await
            .unwrap()
            .expect("the chat survives");
        assert_eq!(
            after.content, "Local title",
            "the frozen cloud copy did not overwrite it"
        );
        assert_eq!(after.version, before.version);
        for absent in ["cccccccc-0000-0000-0000-0000000000b1", CLOUD_MSG] {
            assert!(
                ns.get_node(absent).await.unwrap().is_none(),
                "{absent} was not created"
            );
        }
        assert!(
            ns.get_parent(CLOUD_CHAT).await.unwrap().is_none(),
            "no edge was applied to the chat"
        );
        assert!(pe.lock().await.is_empty(), "no edge was buffered for retry");

        // The same change with chat sync on is applied: the setting is the only gate.
        setting.set_read(Some(true));
        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            chat_row(
                CLOUD_CHAT,
                "ai-chat-native",
                "Cloud title",
                before.version + 5,
                20,
            ),
        )
        .await
        .unwrap();
        assert!(applied.local_version.is_some());
        assert_eq!(
            ns.get_node(CLOUD_CHAT).await.unwrap().unwrap().content,
            "Cloud title"
        );
    }

    /// An edge pulled for a chat the pull already ignored is ignored too, even when the
    /// chat is not in the local store at all (a chat made on another device).
    #[tokio::test]
    async fn an_edge_of_an_ignored_remote_chat_is_ignored() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());
        ns.create_node(Node::new_with_id(
            LOCAL_PAGE.into(),
            "text".into(),
            "A page".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // The row comes first (as in a catch-up, where nodes replay before edges).
        apply_change(
            &ns,
            &pe,
            &oc,
            chat_row(CLOUD_CHAT, "ai-chat-pty", "Remote", 1, 5),
        )
        .await
        .unwrap();
        let applied = apply_change(&ns, &pe, &oc, edge("has_child", LOCAL_PAGE, CLOUD_CHAT))
            .await
            .unwrap();
        assert!(
            applied.durable,
            "settled, not buffered to wait for a node that never lands"
        );
        assert!(pe.lock().await.is_empty());
        // A PK-only edge delete resolves through the cache of applied edges: an edge this
        // device never applied has nothing local to remove.
        let applied = apply_change(
            &ns,
            &pe,
            &oc,
            RemoteApply::RelDeleteById {
                id: "unknown".into(),
            },
        )
        .await
        .unwrap();
        assert!(applied.durable);
    }

    /// The batched replay paths hold the same line: a page carrying a chat row applies
    /// the ordinary rows and settles the chat without creating it; a cold edge sweep
    /// drops the chat's edges and still applies the ordinary ones.
    #[tokio::test]
    async fn the_batched_replay_paths_skip_chats() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());

        let page = vec![
            upsert(
                "00000000-0000-4000-8000-0000000000a1",
                1,
                "ordinary one",
                "2026-01-01T00:00:00Z",
                1,
            ),
            chat_row(CLOUD_CHAT, "ai-chat-native", "Private", 1, 2),
            chat_row(CLOUD_MSG2, "ai-chat-native", "Other chat", 1, 3),
            upsert(
                "00000000-0000-4000-8000-0000000000a2",
                1,
                "ordinary two",
                "2026-01-01T00:00:00Z",
                4,
            ),
        ];
        let outcome = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!outcome.halted);
        assert_eq!(
            outcome.applied_up_to,
            Some(4),
            "the watermark covers the settled chat rows"
        );
        for ordinary in [
            "00000000-0000-4000-8000-0000000000a1",
            "00000000-0000-4000-8000-0000000000a2",
        ] {
            assert!(
                ns.get_node(ordinary).await.unwrap().is_some(),
                "{ordinary} applied"
            );
        }
        for chat in [CLOUD_CHAT, CLOUD_MSG] {
            assert!(
                ns.get_node(chat).await.unwrap().is_none(),
                "{chat} was not created"
            );
        }

        // Cold edge sweep: the chat's edges (both directions, and its membership) are
        // dropped; the ordinary edge lands.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-0000000000a3".into(),
            "text".into(),
            "parent".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let rels = vec![
            edge_with_order(
                "00000000-0000-4000-8000-0000000000a3",
                "00000000-0000-4000-8000-0000000000a1",
            ),
            edge_with_order("00000000-0000-4000-8000-0000000000a3", CLOUD_CHAT),
            edge_with_order(CLOUD_CHAT, CLOUD_MSG),
            edge(
                "member_of",
                "c0000000-0000-0000-0000-000000000001",
                CLOUD_CHAT,
            ),
        ];
        let swept = {
            let _guard = ns.begin_batch_emit();
            apply_cold_rel_sweep_batched(&ns, &pe, &oc, &rels).await
        };
        assert!(
            matches!(swept, ColdRelSweep::Applied),
            "the sweep settled without falling back or deferring"
        );
        let kids = ns
            .get_children("00000000-0000-4000-8000-0000000000a3")
            .await
            .unwrap();
        assert_eq!(
            kids.iter().map(|k| k.id.as_str()).collect::<Vec<_>>(),
            vec!["00000000-0000-4000-8000-0000000000a1"]
        );
        assert!(pe.lock().await.is_empty());
    }

    /// A node filed under a LOCAL chat follows the chat: a cloud row for it is not
    /// applied, on the per-row and the batched path alike, and a PK-only delete of an
    /// edge the pull once applied (chat sync was on then) is not applied either.
    #[tokio::test]
    async fn the_pull_leaves_a_local_chats_descendants_and_edges_alone() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let setting = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        let oc = cache_with_setting(&ns, setting.clone());
        let under = "cccccccc-0000-0000-0000-0000000000c1";
        for (id, ty, parent, props) in [
            (
                CLOUD_CHAT,
                "ai-chat-native",
                None,
                serde_json::json!({ "agent": "nodespace" }),
            ),
            (under, "text", Some(CLOUD_CHAT), serde_json::json!({})),
        ] {
            ns.create_node_with_parent(nodespace_core::CreateNodeParams {
                id: Some(id.into()),
                node_type: ty.into(),
                content: "local text".into(),
                parent_id: parent.map(str::to_string),
                position: nodespace_core::InsertPositionOwned::End,
                properties: props,
                lifecycle_status: None,
            })
            .await
            .unwrap();
        }
        let v = ns.get_node(under).await.unwrap().unwrap().version;

        // Per row, then batched: a cloud edit of the note under the chat is not applied.
        let cloud_edit = || upsert(under, v + 4, "cloud text", "2099-01-01T00:00:00Z", 7);
        apply_change(&ns, &pe, &oc, cloud_edit()).await.unwrap();
        assert_eq!(
            ns.get_node(under).await.unwrap().unwrap().content,
            "local text"
        );
        let _guard = ns.begin_batch_emit();
        let outcome = apply_node_upserts_batched(&ns, &pe, &oc, &[cloud_edit()]).await;
        assert!(!outcome.halted);
        assert_eq!(outcome.applied_up_to, Some(7), "settled for the cursor");
        assert_eq!(
            ns.get_node(under).await.unwrap().unwrap().content,
            "local text"
        );

        // An edge applied while chat sync was on is remembered by id; once chat sync is
        // off again its PK-only delete does not detach the local edge.
        setting.set_read(Some(true));
        apply_change(&ns, &pe, &oc, edge("has_child", CLOUD_CHAT, under))
            .await
            .unwrap();
        setting.set_read(Some(false));
        let id = format!("{CLOUD_CHAT}-{under}-has_child");
        let applied = apply_change(&ns, &pe, &oc, RemoteApply::RelDeleteById { id })
            .await
            .unwrap();
        assert!(applied.durable);
        assert_eq!(
            ns.get_parent(under).await.unwrap().map(|p| p.id),
            Some(CLOUD_CHAT.to_string()),
            "the local edge under the chat is untouched"
        );
    }

    /// A row the cloud files under a chat is withheld with it (ADR-085 §3: a chat's
    /// descendants follow it) once the pull has seen the chat's edge, although that edge
    /// itself never lands and the row is nowhere in the local store (the orphan case).
    /// Per row and through the cold edge sweep alike; a note under a clear parent is
    /// applied as usual.
    #[tokio::test]
    async fn a_row_the_cloud_files_under_a_chat_follows_the_chat() {
        for cold in [false, true] {
            let (ns, _dir) = test_ns().await;
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc =
                cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());
            ns.create_node(Node::new_with_id(
                CLOUD_CHAT.into(),
                "ai-chat-native".into(),
                "Local chat".into(),
                serde_json::json!({ "agent": "nodespace" }),
            ))
            .await
            .unwrap();
            let orphan = "dddddddd-0000-0000-0000-000000000001";
            let edge_to_orphan = edge("has_child", CLOUD_CHAT, orphan);

            if cold {
                let _guard = ns.begin_batch_emit();
                let swept = apply_cold_rel_sweep_batched(&ns, &pe, &oc, &[edge_to_orphan]).await;
                assert!(matches!(swept, ColdRelSweep::Applied));
            } else {
                let applied = apply_change(&ns, &pe, &oc, edge_to_orphan).await.unwrap();
                assert!(applied.durable);
            }

            // The row for the cloud child arrives after the edge: settled, not created.
            let applied = apply_change(
                &ns,
                &pe,
                &oc,
                upsert(orphan, 1, "orphan", "2026-01-01T00:00:00Z", 5),
            )
            .await
            .unwrap();
            assert!(applied.durable, "settled for the cursor (cold={cold})");
            assert!(
                ns.get_node(orphan).await.unwrap().is_none(),
                "a row under a chat is not created (cold={cold})"
            );
            assert!(ns.get_parent(orphan).await.unwrap().is_none());

            // A note under a page is unaffected.
            let clear = "dddddddd-0000-0000-0000-000000000002";
            apply_change(
                &ns,
                &pe,
                &oc,
                upsert(clear, 1, "clear", "2026-01-01T00:00:00Z", 6),
            )
            .await
            .unwrap();
            assert!(ns.get_node(clear).await.unwrap().is_some());
        }
    }

    /// A non-chat child of a chat pulled before its parent edge (or before the chat row)
    /// lands as an ordinary note, because nothing yet says it sits under a chat. Once the
    /// chat and its edge have both been seen, in any order, the note is a chat descendant
    /// from then on: a later cloud change to it is withheld and the gate holds back its
    /// local delete, so no change to the chat's contents travels either way.
    #[tokio::test]
    async fn a_child_pulled_before_its_chat_edge_is_pinned_once_both_are_seen() {
        fn chat_row() -> RemoteApply {
            let RemoteApply::NodeUpsert { mut node } =
                upsert(CLOUD_CHAT, 1, "chat", "2026-01-01T00:00:00Z", 7)
            else {
                unreachable!()
            };
            node.node_type = "ai-chat-native".into();
            RemoteApply::NodeUpsert { node }
        }
        let child = "dddddddd-0000-0000-0000-000000000001";
        let edge_row = move || edge("has_child", CLOUD_CHAT, child);
        type Step = Box<dyn Fn() -> RemoteApply>;
        let orders: Vec<(&str, Vec<Step>)> = vec![
            (
                "chat, child, edge",
                vec![
                    Box::new(chat_row),
                    Box::new(move || upsert(child, 1, "m", "2026-01-01T00:00:00Z", 5)),
                    Box::new(edge_row),
                ],
            ),
            (
                "child, edge, chat",
                vec![
                    Box::new(move || upsert(child, 1, "m", "2026-01-01T00:00:00Z", 5)),
                    Box::new(edge_row),
                    Box::new(chat_row),
                ],
            ),
            (
                "child, chat, edge",
                vec![
                    Box::new(move || upsert(child, 1, "m", "2026-01-01T00:00:00Z", 5)),
                    Box::new(chat_row),
                    Box::new(edge_row),
                ],
            ),
            (
                "edge, chat, child",
                vec![
                    Box::new(edge_row),
                    Box::new(chat_row),
                    Box::new(move || upsert(child, 1, "m", "2026-01-01T00:00:00Z", 5)),
                ],
            ),
        ];
        for (name, steps) in orders {
            let (ns, _dir) = test_ns().await;
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc =
                cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());
            for step in &steps {
                apply_change(&ns, &pe, &oc, step()).await.unwrap();
            }
            let gate = oc.lock().await.chat_gate.clone();
            assert!(
                !gate.permits(Subject::Id(child)).await,
                "{name}: the gate holds back the child once both were seen"
            );
            assert!(
                !buffered_links(&pe).await.contains(&(
                    "has_child".to_string(),
                    CLOUD_CHAT.to_string(),
                    child.to_string()
                )),
                "{name}: the chat's edge does not wait in the buffer for a parent that never lands"
            );
            // A later cloud edit is withheld.
            apply_change(
                &ns,
                &pe,
                &oc,
                upsert(child, 2, "edited", "2026-01-02T00:00:00Z", 9),
            )
            .await
            .unwrap();
            let content = ns.get_node(child).await.unwrap().map(|n| n.content);
            assert_ne!(
                content.as_deref(),
                Some("edited"),
                "{name}: a later cloud change to the child is withheld"
            );
        }
    }

    /// A row the cloud filed under a chat is applied again once the cloud files it under
    /// a clear parent; a re-delivered edge from the chat itself does not release it.
    #[tokio::test]
    async fn a_row_the_cloud_moves_out_of_a_chat_is_applied_again() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());
        ns.create_node(Node::new_with_id(
            CLOUD_CHAT.into(),
            "ai-chat-native".into(),
            "Local chat".into(),
            serde_json::json!({ "agent": "nodespace" }),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            LOCAL_PAGE.into(),
            "text".into(),
            "A page".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let orphan = "dddddddd-0000-0000-0000-000000000001";
        let under_chat = || edge("has_child", CLOUD_CHAT, orphan);
        apply_change(&ns, &pe, &oc, under_chat()).await.unwrap();
        apply_change(&ns, &pe, &oc, under_chat()).await.unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            upsert(orphan, 1, "a", "2026-01-01T00:00:00Z", 5),
        )
        .await
        .unwrap();
        assert!(ns.get_node(orphan).await.unwrap().is_none(), "still held");

        // The cloud re-files it under the page.
        apply_change(&ns, &pe, &oc, edge("has_child", LOCAL_PAGE, orphan))
            .await
            .unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            upsert(orphan, 2, "b", "2026-01-02T00:00:00Z", 6),
        )
        .await
        .unwrap();
        assert!(
            ns.get_node(orphan).await.unwrap().is_some(),
            "released: applied again"
        );
    }

    /// The cloud delivers a move out of a chat as the new edge and then the delete of
    /// the old one; the delete must not pin the row again. Per row and in one cold sweep.
    #[tokio::test]
    async fn the_delete_of_a_moves_old_chat_edge_does_not_repin_the_row() {
        for cold in [false, true] {
            let (ns, _dir) = test_ns().await;
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc =
                cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());
            for (id, ty, props) in [
                (
                    CLOUD_CHAT,
                    "ai-chat-native",
                    serde_json::json!({ "agent": "nodespace" }),
                ),
                (LOCAL_PAGE, "text", serde_json::json!({})),
            ] {
                ns.create_node(Node::new_with_id(id.into(), ty.into(), "x".into(), props))
                    .await
                    .unwrap();
            }
            let x = "dddddddd-0000-0000-0000-000000000001";
            let del_old = || RemoteApply::RelDelete {
                rel: match edge("has_child", CLOUD_CHAT, x) {
                    RemoteApply::RelUpsert { rel } => rel,
                    _ => unreachable!(),
                },
            };
            apply_change(&ns, &pe, &oc, edge("has_child", CLOUD_CHAT, x))
                .await
                .unwrap();
            let new_edge = edge("has_child", LOCAL_PAGE, x);
            if cold {
                let _guard = ns.begin_batch_emit();
                let swept =
                    apply_cold_rel_sweep_batched(&ns, &pe, &oc, &[new_edge, del_old()]).await;
                assert!(matches!(
                    swept,
                    ColdRelSweep::Applied | ColdRelSweep::FellBack
                ));
            } else {
                apply_change(&ns, &pe, &oc, new_edge).await.unwrap();
                apply_change(&ns, &pe, &oc, del_old()).await.unwrap();
            }
            apply_change(&ns, &pe, &oc, upsert(x, 1, "x", "2026-01-01T00:00:00Z", 5))
                .await
                .unwrap();
            assert!(
                ns.get_node(x).await.unwrap().is_some(),
                "the row is not pinned again (cold={cold})"
            );
        }
    }

    /// A cloud row that claims the type `text` for the id of a LOCAL chat does not
    /// overwrite the chat: the local node under the id is judged too.
    #[tokio::test]
    async fn a_cloud_row_retyping_a_local_chat_is_ignored() {
        let (ns, _dir) = test_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc = cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());
        ns.create_node(Node::new_with_id(
            CLOUD_CHAT.into(),
            "ai-chat-native".into(),
            "Local title".into(),
            serde_json::json!({ "agent": "nodespace" }),
        ))
        .await
        .unwrap();
        apply_change(
            &ns,
            &pe,
            &oc,
            upsert(CLOUD_CHAT, 50, "overwritten", "2099-01-01T00:00:00Z", 9),
        )
        .await
        .unwrap();
        let after = ns.get_node(CLOUD_CHAT).await.unwrap().unwrap();
        assert_eq!(after.node_type, "ai-chat-native");
        assert_eq!(after.content, "Local title");
    }

    fn edge_with_order(from: &str, to: &str) -> RemoteApply {
        RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": format!("{from}-{to}"),
                    "in_node": from,
                    "out_node": to,
                    "relationship_type": "has_child",
                    "properties": { "order": 1.0 },
                }))
                .unwrap(),
            ),
        }
    }

    /// A cloud delete of a page must not take a local-only chat filed under it: the
    /// chat is moved to the root first, in the tombstone and the hard-delete paths and
    /// in the batched replay.
    #[tokio::test]
    async fn a_cloud_delete_of_a_page_moves_a_local_chat_to_the_root() {
        for how in ["tombstone", "hard delete", "batched tombstone"] {
            let (ns, _dir) = test_ns().await;
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc =
                cache_with_setting(&ns, nodespace_sync::chat_policy::ChatSyncSetting::unknown());
            ns.create_node(Node::new_with_id(
                LOCAL_PAGE.into(),
                "text".into(),
                "A page".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            ns.create_node_with_parent(nodespace_core::CreateNodeParams {
                id: Some(CLOUD_CHAT.into()),
                node_type: "ai-chat-native".into(),
                content: "Local chat".into(),
                parent_id: Some(LOCAL_PAGE.into()),
                position: nodespace_core::InsertPositionOwned::End,
                properties: serde_json::json!({ "agent": "nodespace" }),
                lifecycle_status: None,
            })
            .await
            .unwrap();
            ns.create_node_with_parent(nodespace_core::CreateNodeParams {
                id: Some(CLOUD_MSG.into()),
                node_type: "ai-chat-message".into(),
                content: "a message".into(),
                parent_id: Some(CLOUD_CHAT.into()),
                position: nodespace_core::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();

            match how {
                "tombstone" => {
                    apply_change(&ns, &pe, &oc, tombstone(LOCAL_PAGE, 5, 10))
                        .await
                        .unwrap();
                }
                "hard delete" => {
                    apply_change(
                        &ns,
                        &pe,
                        &oc,
                        RemoteApply::NodeDelete {
                            id: LOCAL_PAGE.into(),
                        },
                    )
                    .await
                    .unwrap();
                }
                _ => {
                    let _guard = ns.begin_batch_emit();
                    let outcome =
                        apply_node_upserts_batched(&ns, &pe, &oc, &[tombstone(LOCAL_PAGE, 5, 10)])
                            .await;
                    assert!(!outcome.halted);
                }
            }

            assert!(
                ns.get_node(LOCAL_PAGE).await.unwrap().is_none(),
                "{how}: the page is gone"
            );
            let chat = ns.get_node(CLOUD_CHAT).await.unwrap();
            assert!(
                chat.is_some(),
                "{how}: the chat survives the page's deletion"
            );
            assert!(
                ns.get_parent(CLOUD_CHAT).await.unwrap().is_none(),
                "{how}: it is a root now"
            );
            assert!(
                ns.get_node(CLOUD_MSG).await.unwrap().is_some(),
                "{how}: its message stays with it"
            );
        }
    }

    /// The ROOT edited inside the journaling window is not on disk, so the tombstone
    /// is held BEFORE any descendant goes: the whole subtree is kept, not a hollowed
    /// root. Per-row and batched.
    #[tokio::test]
    async fn a_root_edit_in_the_journaling_window_keeps_the_whole_subtree() {
        for batched in [false, true] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let (root, child, grandchild) = tree(&ns).await;
            let (ns2, root2) = (ns.clone(), root.clone());
            let hook: PassHook = Arc::new(move |pass| {
                let (ns, root) = (ns2.clone(), root2.clone());
                Box::pin(async move {
                    if pass != 1 {
                        return;
                    }
                    let v = ns.get_node(&root).await.unwrap().unwrap().version;
                    ns.update_node(
                        &root,
                        v,
                        NodeUpdate {
                            content: Some("root, edited in the window".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                })
            });
            let held = AFTER_JOURNAL_PASS
                .scope(hook, async {
                    with_task_journal(journal.clone(), async {
                        if batched {
                            apply_node_upserts_batched(&ns, &pe, &oc, &[tombstone(&root, 4, 10)])
                                .await
                                .halted
                        } else {
                            apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                                .await
                                .is_err()
                        }
                    })
                    .await
                })
                .await;
            assert!(held, "batched={batched}: the tombstone is held back");
            for id in [&root, &child, &grandchild] {
                assert!(
                    ns.get_node(id).await.unwrap().is_some(),
                    "batched={batched}: {id} must be kept"
                );
            }
            assert_eq!(
                ns.get_node(&root).await.unwrap().unwrap().content,
                "root, edited in the window",
                "batched={batched}"
            );
        }
    }

    /// The tombstone's node-by-node delete still goes through the access gate (only
    /// the lost-collection wipe and the conflict drop bypass it): a tenant that
    /// refuses keeps the node, and the tombstone is held and retried at each catch-up
    /// (the row is settled, so it does not halt the page).
    #[tokio::test]
    async fn a_tombstone_delete_is_still_gated() {
        use crate::cloud_sync::subtree_gate::test_support::{
            http_response, mock_postgrest, signed_in_gate,
        };
        for batched in [false, true] {
            let (ns, dir) = test_ns().await;
            let journal = test_journal(dir.path());
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
            let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
            ns.set_subtree_access_gate(Arc::new(signed_in_gate(format!("http://{addr}")).await));
            local_text(&ns, JID, "kept by the gate").await;

            let held = with_task_journal(journal.clone(), async {
                if batched {
                    let out =
                        apply_node_upserts_batched(&ns, &pe, &oc, &[tombstone(JID, 4, 10)]).await;
                    !out.halted && out.held_tombstones == [JID.to_string()]
                } else {
                    apply_change(&ns, &pe, &oc, tombstone(JID, 4, 10))
                        .await
                        .is_ok_and(|applied| applied.held_tombstone)
                }
            })
            .await;
            assert!(
                held,
                "batched={batched}: a refused delete holds the tombstone"
            );
            assert!(
                ns.get_node(JID).await.unwrap().is_some(),
                "batched={batched}: the gate kept the node"
            );
        }
    }

    /// A tenant that drops the first check and then refuses must still refuse: an
    /// unreachable answer earlier in the cascade does not switch the gate off for the
    /// rest of it (unreachable allows only the node it happened on).
    #[tokio::test]
    async fn a_refusal_after_an_unreachable_answer_still_denies() {
        use crate::cloud_sync::subtree_gate::test_support::signed_in_gate;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (ns, dir) = test_ns().await;
        let journal = test_journal(dir.path());
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            // First connection: hang up. Every later one: the RPC's own refusal.
            if let Ok((sock, _)) = listener.accept().await {
                drop(sock);
            }
            let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
            let resp = format!(
                "HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            while let Ok((mut sock, _)) = listener.accept().await {
                let resp = resp.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        ns.set_subtree_access_gate(Arc::new(signed_in_gate(format!("http://{addr}")).await));
        let (root, child, _grandchild) = tree(&ns).await;

        let held = with_task_journal(journal.clone(), async {
            apply_change(&ns, &pe, &oc, tombstone(&root, 4, 10))
                .await
                .is_ok_and(|applied| applied.held_tombstone)
        })
        .await;

        assert!(held, "the later refusal holds the tombstone");
        assert!(ns.get_node(&child).await.unwrap().is_some(), "child kept");
        assert!(ns.get_node(&root).await.unwrap().is_some(), "root kept");
    }

    /// The virtual-date exemption of the forced write's snapshot guard is for a date
    /// node only: a text node whose content merely equals its id, at version 1, has
    /// moved past snapshot 0 and is left alone.
    #[tokio::test]
    async fn the_virtual_date_exemption_does_not_cover_other_node_types() {
        let (ns, _dir) = test_ns().await;
        let id = "00000000-0000-4000-8000-0000000000f1";
        ns.create_node(Node::new_with_id(
            id.into(),
            "text".into(),
            id.into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let cloud = Node::new_with_id(
            id.into(),
            "text".into(),
            "cloud text".into(),
            serde_json::json!({}),
        );
        let r = apply_node_upsert_forced(&ns, id, &cloud, 5, Some(0))
            .await
            .unwrap();
        assert!(matches!(r, UpsertApplied::LocalRetained), "{r:?}");
        assert_eq!(ns.get_node(id).await.unwrap().unwrap().content, id);
    }

    /// The forced write's snapshot-0 guard: a date row that is stored has moved past
    /// "absent" even when its content is still the bare date, and is left alone; one
    /// that is not stored is written.
    #[tokio::test]
    async fn the_forced_write_at_snapshot_zero_tells_a_stored_date_row_from_a_virtual_one() {
        let (ns, _dir) = test_ns().await;
        let id = "2026-10-08";
        let cloud = Node::new_with_id(
            id.into(),
            "date".into(),
            id.into(),
            serde_json::json!({"note": "cloud"}),
        );
        // Not stored: written.
        let r = apply_node_upsert_forced(&ns, id, &cloud, 5, Some(0))
            .await
            .unwrap();
        assert!(matches!(r, UpsertApplied::Written(_)), "{r:?}");

        let (ns, _dir) = test_ns().await;
        ns.create_node(Node::new_with_id(
            id.into(),
            "date".into(),
            id.into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        // Stored, content untouched: retained.
        let r = apply_node_upsert_forced(&ns, id, &cloud, 5, Some(0))
            .await
            .unwrap();
        assert!(matches!(r, UpsertApplied::LocalRetained), "{r:?}");
        assert!(ns
            .get_node(id)
            .await
            .unwrap()
            .unwrap()
            .properties
            .get("note")
            .is_none());
    }

    /// A stored date row whose content is still the bare date, carrying a property
    /// the person set locally (version 2).
    async fn stored_date_with_local_note(ns: &Arc<NodeService>, id: &str) {
        ns.create_node(Node::new_with_id(
            id.into(),
            "date".into(),
            id.into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let v = ns.get_node(id).await.unwrap().unwrap().version;
        ns.update_node(
            id,
            v,
            nodespace_core::NodeUpdate::new()
                .with_properties(serde_json::json!({"date": {"note": "local"}})),
        )
        .await
        .unwrap();
    }

    fn cloud_date(id: &str, version: i64) -> Node {
        let mut n = Node::new_with_id(
            id.into(),
            "date".into(),
            id.into(),
            serde_json::json!({"date": {"note": "cloud"}}),
        );
        n.version = version;
        n.modified_at = "2020-01-01T00:00:00Z".parse().unwrap();
        n
    }

    async fn note_of(ns: &Arc<NodeService>, id: &str) -> Option<serde_json::Value> {
        ns.get_node(id)
            .await
            .unwrap()
            .unwrap()
            .properties
            .get("date")
            .and_then(|p| p.get("note"))
            .cloned()
    }

    /// The non-forced gate treats a date row as absent only when it is not stored: a
    /// stored one whose content is still the bare date is gated like any node, so an
    /// older cloud copy cannot overwrite the person's property edit.
    #[tokio::test]
    async fn a_stored_date_row_with_bare_content_is_gated_by_the_non_forced_apply() {
        let (ns, _dir) = test_ns().await;
        let id = "2026-10-09";
        stored_date_with_local_note(&ns, id).await;
        let r = apply_node_upsert(&ns, id, &cloud_date(id, 1), 1, None)
            .await
            .unwrap();
        assert!(matches!(r, UpsertApplied::LocalRetained), "{r:?}");
        assert_eq!(note_of(&ns, id).await, Some(serde_json::json!("local")));
    }

    /// The same for the batched page path.
    #[tokio::test]
    async fn a_stored_date_row_with_bare_content_is_gated_by_the_batched_apply() {
        let (ns, _dir) = test_ns().await;
        let id = "2026-10-10";
        stored_date_with_local_note(&ns, id).await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let page = vec![RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "node_type": "date",
                    "properties": {"date": {"note": "cloud"}},
                    "content": id,
                    "version": 1,
                    "modified_at": "2020-01-01T00:00:00+00:00",
                    "sync_seq": 5,
                }))
                .unwrap(),
            ),
        }];
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(!out.halted);
        assert!(out.gate_declined.contains(id), "the gate declined the row");
        assert_eq!(note_of(&ns, id).await, Some(serde_json::json!("local")));
    }

    /// A date id with no stored row is still "absent": the cloud copy is written
    /// (both paths), so the date page and any child under it can be created.
    #[tokio::test]
    async fn a_virtual_date_row_is_still_written_by_the_non_forced_apply() {
        let (ns, _dir) = test_ns().await;
        let id = "2026-10-11";
        let r = apply_node_upsert(&ns, id, &cloud_date(id, 1), 1, None)
            .await
            .unwrap();
        assert!(matches!(r, UpsertApplied::Written(_)), "{r:?}");
        assert_eq!(note_of(&ns, id).await, Some(serde_json::json!("cloud")));
    }

    /// The seeder's provenance flag is not something a person typed.
    #[test]
    fn a_seed_flag_alone_is_not_user_data() {
        let seed = serde_json::json!({"_seed": {"key": "k", "config_version": "v"}});
        assert!(!has_user_data("", &seed));
        assert!(has_user_data("typed", &seed));
        let with_field = serde_json::json!({"_seed": {"key": "k"}, "flag": "done"});
        assert!(has_user_data("", &with_field));
        assert!(has_user_data(
            "",
            &serde_json::json!({"task": {"status": "open"}})
        ));
    }

    /// An edge the live stream buffered ahead of its note attaches when a batched page
    /// (the catch-up's path) lands that note: the per-row path drains on landing, and a
    /// page that skipped the drain left the note detached for good.
    #[tokio::test]
    async fn a_batched_page_attaches_the_edge_buffered_ahead_of_its_node() {
        let (apply, _dir) = apply_with_edge_cache_and_parents().await;
        apply
            .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        assert_eq!(apply.pending_edges.lock().await.len(), 1);

        let page = vec![upsert(
            EDGE_CHILD,
            1,
            "child",
            "2026-07-20T10:00:00+00:00",
            11,
        )];
        let out =
            apply_node_upserts_batched(&apply.ns, &apply.pending_edges, &apply.order_cache, &page)
                .await;

        assert!(!out.halted);
        assert_eq!(
            parent_of(&apply.ns, EDGE_CHILD).await.as_deref(),
            Some(EDGE_A)
        );
        assert!(apply.pending_edges.lock().await.is_empty());
    }

    /// The same link pulled again (a held cursor re-pulls it every catch-up) is held
    /// once, so repeated catch-ups cannot grow the buffer.
    #[tokio::test]
    async fn the_same_edge_buffered_twice_is_held_once() {
        let (apply, _dir) = apply_with_edge_cache_and_parents().await;
        for _ in 0..3 {
            apply
                .apply(parent_edge_at(EDGE_A, EDGE_CHILD, "2020-01-01T00:00:00Z"))
                .await
                .unwrap();
        }
        apply
            .apply(parent_edge_at(EDGE_B, EDGE_CHILD, "2020-01-01T00:00:00Z"))
            .await
            .unwrap();
        assert_eq!(
            apply.pending_edges.lock().await.len(),
            2,
            "one entry per (parent, child) link"
        );
    }

    fn has_child_edge(child: &str, parent: &str, edge_at: Option<&str>) -> PendingEdge {
        PendingEdge::HasChild {
            child: child.into(),
            parent: parent.into(),
            edge_at: edge_at.map(|t| t.parse().unwrap()),
            order: None,
            exact: false,
        }
    }

    /// A retry that failed again goes back without undoing a newer edge for the same
    /// link that was buffered while it ran.
    #[test]
    fn a_failed_retry_does_not_replace_a_newer_buffered_edge() {
        let mut buf = PendingEdges::default();
        buf.push(has_child_edge(
            EDGE_CHILD,
            EDGE_A,
            Some("2099-01-01T00:00:00Z"),
        ));
        buffer_edges(
            &mut buf,
            vec![
                has_child_edge(EDGE_CHILD, EDGE_A, Some("2020-01-01T00:00:00Z")),
                has_child_edge(EDGE_CHILD, EDGE_B, None),
            ],
            false,
        );
        assert_eq!(buf.len(), 2);
        assert!(matches!(
            &buf[0],
            PendingEdge::HasChild { edge_at: Some(t), .. } if t.to_rfc3339().starts_with("2099")
        ));
    }

    /// A flood of drops gives one summary (count plus a bounded sample), not a line per
    /// edge, and nothing counted is lost: what a throttled call holds back is in the next
    /// summary.
    #[test]
    fn a_flood_of_dropped_edges_is_summarised_with_a_bounded_sample() {
        use std::time::Instant;
        let edge = |n: usize| has_child_edge(&format!("c{n}"), EDGE_A, None);
        let mut report = DropReport::default();
        let t0 = Instant::now();
        // The first drop is reported at once.
        let (count, sample) = report.note(&[edge(0)], t0, false).expect("first drop");
        assert_eq!((count, sample.len()), (1, 1));
        // Drops inside the interval are held, not reported.
        for n in 1..=20 {
            assert!(report.note(&[edge(n)], t0, false).is_none());
        }
        // The next summary has every one of them counted and a bounded sample.
        let later = t0 + DROP_REPORT_EVERY;
        let (count, sample) = report.note(&[edge(21)], later, false).expect("due");
        assert_eq!(count, 21);
        assert_eq!(sample.len(), DROP_SAMPLE);
        // A forced call (one batch) always gives exactly one summary for the whole batch.
        let batch: Vec<_> = (0..100).map(edge).collect();
        let (count, sample) = report.note(&batch, later, true).expect("forced");
        assert_eq!((count, sample.len()), (100, DROP_SAMPLE));
        // Nothing left over.
        assert!(report.note(&[], later + DROP_REPORT_EVERY, false).is_none());
    }

    /// At the cap the oldest entries go, in one step, and the newest are kept.
    #[test]
    fn a_full_buffer_drops_the_oldest_entries() {
        let mut buf = PendingEdges::default();
        buf.extend(
            (0..MAX_PENDING_EDGES).map(|i| has_child_edge(&format!("child-{i}"), EDGE_A, None)),
        );
        assert_eq!(buf.dropped(), 0);
        buffer_edges(
            &mut buf,
            vec![
                has_child_edge("new-1", EDGE_A, None),
                has_child_edge("new-2", EDGE_A, None),
            ],
            true,
        );
        assert_eq!(buf.len(), MAX_PENDING_EDGES);
        assert_eq!(buf.dropped(), 2, "the buffer counts what it dropped");
        assert!(matches!(&buf[0], PendingEdge::HasChild { child, .. } if child == "child-2"));
        assert!(
            matches!(buf.last(), Some(PendingEdge::HasChild { child, .. }) if child == "new-2")
        );
    }

    /// Edges pushed out of a full buffer are logged with both of their ends, on either way
    /// in (one edge, or a batch), one warning per call.
    #[test]
    fn an_edge_dropped_from_a_full_buffer_is_logged_with_both_ends() {
        #[derive(Clone, Default)]
        struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
            type Writer = LogBuf;
            fn make_writer(&'a self) -> LogBuf {
                self.clone()
            }
        }
        crate::test_log::keep_every_callsite_enabled();
        let logs = LogBuf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let mut buf = PendingEdges::default();
        buf.extend(
            (0..MAX_PENDING_EDGES).map(|i| has_child_edge(&format!("child-{i}"), "parent-x", None)),
        );
        // One edge in: the oldest, child-0, goes.
        buffer_edge(&mut buf, has_child_edge("late-1", EDGE_A, None));
        // A batch in: child-1 and child-2 go.
        buffer_edges(
            &mut buf,
            vec![
                has_child_edge("late-2", EDGE_A, None),
                has_child_edge("late-3", EDGE_A, None),
            ],
            true,
        );

        // One warning for the single edge, one summary for the batch (not a line per edge),
        // and the dropped links are still named, both ends.
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let warns: Vec<&str> = text.lines().filter(|l| l.contains("WARN")).collect();
        assert_eq!(warns.len(), 2, "one warning per call: {text}");
        assert!(warns[1].contains("count=2"), "the batch is counted: {text}");
        for child in ["child-0", "child-1", "child-2"] {
            let line = warns
                .iter()
                .find(|l| l.contains(&format!("->{child}")))
                .unwrap_or_else(|| panic!("no warning names the dropped edge {child}: {text}"));
            assert!(
                line.contains("parent-x"),
                "the line names the parent too: {line}"
            );
        }
    }

    /// A batch larger than the cap keeps its newest entries and the buffer stays within it.
    #[test]
    fn a_batch_larger_than_the_cap_keeps_the_newest() {
        let mut buf = PendingEdges::default();
        buf.push(has_child_edge("old", EDGE_A, None));
        let edges: Vec<PendingEdge> = (0..MAX_PENDING_EDGES + 5)
            .map(|i| has_child_edge(&format!("child-{i}"), EDGE_A, None))
            .collect();
        buffer_edges(&mut buf, edges, true);
        assert_eq!(buf.len(), MAX_PENDING_EDGES);
        assert!(matches!(&buf[0], PendingEdge::HasChild { child, .. } if child == "child-5"));
    }

    // ── The Sync subtypes on apply ───────────────────────────────────────────

    /// A sync-tagged service over a database with the Sync subtypes registered.
    async fn typed_ns() -> (Arc<NodeService>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let plain = NodeService::new_with_extensions(
            &mut store,
            crate::sync_settings::daemon_extensions().data(),
        )
        .await
        .unwrap();
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(&plain));
        crate::sync_types::declare_state_fixture(&ns).await;
        (ns, dir)
    }

    /// A database no Sync field is declared on: one Sync has not taken over.
    async fn unbound_ns() -> (Arc<NodeService>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let plain = NodeService::new_with_extensions(
            &mut store,
            crate::sync_settings::daemon_extensions().data(),
        )
        .await
        .unwrap();
        (
            Arc::new(nodespace_sync::echo::replicated_apply_service(&plain)),
            dir,
        )
    }

    const NEW_COLL: &str = "00000000-0000-4000-8000-0000000000c1";
    const TYPED_COLL: &str = "00000000-0000-4000-8000-0000000000c2";
    const PLAIN_COLL: &str = "00000000-0000-4000-8000-0000000000c3";

    fn cloud_row(
        id: &str,
        node_type: &str,
        version: i64,
        content: &str,
        props: serde_json::Value,
    ) -> nodespace_core::Node {
        let row: Box<nodespace_sync::pull::supabase::SupabaseNode> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": id,
                "node_type": node_type,
                "properties": props,
                "content": content,
                "version": version,
                "modified_at": "2099-01-01T00:00:00+00:00",
                "sync_seq": 5,
            }))
            .unwrap(),
        );
        row.to_core_node()
    }

    /// A cloud collection row is applied as a `collection`: for a node already there and
    /// for a new one, and no schema of a subtype is created.
    #[tokio::test]
    async fn cloud_collection_rows_apply_as_collections() {
        let (ns, _dir) = typed_ns().await;
        for cloud_type in ["collection"] {
            let existing = ns
                .create_node(Node::new(
                    "collection".into(),
                    "Old".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            let core = cloud_row(
                &existing,
                cloud_type,
                5,
                "Renamed",
                serde_json::json!({ "collection": { "description": "theirs" } }),
            );
            let applied = apply_node_upsert(&ns, &existing, &core, 5, None)
                .await
                .unwrap();
            assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
            let n = ns.get_node(&existing).await.unwrap().unwrap();
            assert_eq!(n.node_type, "collection", "{cloud_type}");
            assert_eq!(n.content, "Renamed");
            assert_eq!(n.properties["collection"]["description"], "theirs");

            let fresh = if cloud_type == "collection" {
                NEW_COLL
            } else {
                PLAIN_COLL
            }
            .to_string();
            let core = cloud_row(&fresh, cloud_type, 1, "Fresh", serde_json::json!({}));
            apply_node_upsert(&ns, &fresh, &core, 1, None)
                .await
                .unwrap();
            let n = ns.get_node(&fresh).await.unwrap().unwrap();
            assert_eq!(n.node_type, "collection", "{cloud_type}");
            assert_eq!(n.content, "Fresh");
        }
        for schema in [
            nodespace_sync::node_kinds::LEGACY_SYNC_COLLECTION,
            nodespace_sync::node_kinds::LEGACY_SYNC_PERSON,
        ] {
            assert!(
                ns.get_node(schema).await.unwrap().is_none(),
                "no {schema} schema"
            );
        }
    }

    /// The bound person is a `person` here and `person` in the cloud: a pulled person row
    /// leaves it a `person`, and any other person is a `person` too.
    #[tokio::test]
    async fn apply_keeps_the_bound_person_a_person_on_a_person_row() {
        let (ns, _dir) = typed_ns().await;
        let bound = ns
            .create_node(Node::new(
                "person".into(),
                String::new(),
                serde_json::json!({ "person": { "first_name": "Ada" } }),
            ))
            .await
            .unwrap();
        let other = ns
            .create_node(Node::new(
                "person".into(),
                String::new(),
                serde_json::json!({ "first_name": "Bob" }),
            ))
            .await
            .unwrap();
        for id in [&bound, &other] {
            let core = cloud_row(
                id,
                "person",
                9,
                "",
                serde_json::json!({ "person": { "first_name": "Renamed" } }),
            );
            let applied = apply_node_upsert(&ns, id, &core, 9, None).await.unwrap();
            assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
        }
        for id in [&bound, &other] {
            let n = ns.get_node(id).await.unwrap().unwrap();
            assert_eq!(n.node_type, "person");
            assert_eq!(n.properties["person"]["first_name"], "Renamed");
        }
    }

    /// A person type with a field of the user's named `auth_status`: a pulled row carries its
    /// value in, and a later pulled row that no longer holds the key removes it, as for any field.
    #[tokio::test]
    async fn a_users_own_auth_status_field_on_a_person_travels_with_pulls() {
        let (ns, _dir) = bound_ns().await;
        nodespace_core::schema::handle_update_schema(
            &ns,
            serde_json::json!({
                "schema_id": "person",
                "add_fields": [{ "name": "auth_status", "type": "text" }]
            }),
        )
        .await
        .expect("a user may add a field of that name");
        let id = ns
            .create_node(Node::new(
                "person".into(),
                String::new(),
                serde_json::json!({ "person": { "first_name": "Ada", "auth_status": "mine" } }),
            ))
            .await
            .unwrap();
        // A peer's row with its own value, as the pull builds the node.
        let theirs: nodespace_sync::pull::supabase::SupabaseNode =
            serde_json::from_value(serde_json::json!({
                "id": id, "node_type": "person", "content": "", "version": 9,
                "properties": { "person": { "first_name": "Ada", "auth_status": "theirs" } }
            }))
            .unwrap();
        apply_node_upsert(&ns, &id, &theirs.to_core_node(), 9, None)
            .await
            .unwrap();
        let n = ns.get_node(&id).await.unwrap().unwrap();
        assert_eq!(n.properties["person"]["auth_status"], "theirs");
        // A later row that no longer holds the key removes it, as for any other field.
        let without: nodespace_sync::pull::supabase::SupabaseNode =
            serde_json::from_value(serde_json::json!({
                "id": id, "node_type": "person", "content": "", "version": 10,
                "properties": { "person": { "first_name": "Renamed" } }
            }))
            .unwrap();
        apply_node_upsert(&ns, &id, &without.to_core_node(), 10, None)
            .await
            .unwrap();
        let n = ns.get_node(&id).await.unwrap().unwrap();
        assert_eq!(n.properties["person"]["first_name"], "Renamed");
        assert!(n.properties["person"].get("auth_status").is_none());
    }

    /// The database as a bound one is: Sync's `system` field is declared.
    async fn bound_ns() -> (Arc<NodeService>, tempfile::TempDir) {
        let (ns, dir) = unbound_ns().await;
        crate::sync_types::declare_state_fields(&ns).await.unwrap();
        (ns, dir)
    }

    const PEER_PERSON: &str = "00000000-0000-4000-8000-0000000000d1";
    const PEER_CHAT: &str = "00000000-0000-4000-8000-0000000000d2";

    /// A page of peers' rows, one carrying a `system` field's value (an AI chat's summary). Core refuses such a
    /// value from any write outside `maintaining_system_fields`, so a pull that did not
    /// write inside it would refuse the row and the cursor would stop in front of it.
    fn peer_page(version: i64, summary: &str) -> Vec<RemoteApply> {
        peer_page_with_person(
            version,
            summary,
            serde_json::json!({ "person": { "first_name": "Peer" } }),
        )
    }

    /// [`peer_page`] with the person row's properties given.
    fn peer_page_with_person(
        version: i64,
        summary: &str,
        person: serde_json::Value,
    ) -> Vec<RemoteApply> {
        let row = |id: &str, node_type: &str, seq: i64, props: serde_json::Value| {
            RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": id, "node_type": node_type,
                    "content": if node_type == "person" { "" } else { "peer" },
                    "properties": props,
                        "version": version, "modified_at": "2099-01-01T00:00:00+00:00",
                        "sync_seq": seq + 100 * version,
                    }))
                    .unwrap(),
                ),
            }
        };
        vec![
            row(PEER_PERSON, "person", 10, person),
            row(
                PEER_CHAT,
                "ai-chat-native",
                12,
                serde_json::json!({ "ai-chat": { "agent": "nodespace", "summary": summary } }),
            ),
        ]
    }

    /// After the core pin carries the `system` field guard, a pulled peer card (a person)
    /// and a chat summary still land: a
    /// first pull (the batched creates), a changed pull (the batched updates) and the
    /// per-row fallback that `apply_change` serves.
    #[tokio::test]
    async fn a_pulled_peer_card_and_chat_summary_apply_after_the_system_field_guard() {
        let (ns, _dir) = bound_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let setting = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        let oc = cache_with_setting(&ns, setting);

        PER_ROW_PAGES.with(|n| n.set(0));
        let first = apply_node_upserts_batched(&ns, &pe, &oc, &peer_page(1, "first")).await;
        assert!(!first.halted, "the first page applies");
        assert_eq!(
            PER_ROW_PAGES.with(|n| n.get()),
            0,
            "the batched create took the page: it did not fall back to per-row"
        );
        assert_eq!(first.applied_count, 2);
        let chat = ns.get_node(PEER_CHAT).await.unwrap().unwrap();
        assert_eq!(chat.properties["ai-chat"]["summary"], "first");
        let person = ns.get_node(PEER_PERSON).await.unwrap().unwrap();
        assert_eq!(person.properties["person"]["first_name"], "Peer");

        // The peer changed the summary: the update path.
        let second = apply_node_upserts_batched(&ns, &pe, &oc, &peer_page(2, "second")).await;
        assert!(!second.halted, "the changed page applies");
        assert_eq!(
            PER_ROW_PAGES.with(|n| n.get()),
            0,
            "the batched update took the page: it did not fall back to per-row"
        );
        assert_eq!(
            ns.get_node(PEER_CHAT).await.unwrap().unwrap().properties["ai-chat"]["summary"],
            "second"
        );

        // The per-row path (`apply_change`, which the page falls back to).
        let third = peer_page(3, "third").remove(1);
        assert!(apply_change(&ns, &pe, &oc, third).await.is_ok());
        assert_eq!(
            ns.get_node(PEER_CHAT).await.unwrap().unwrap().properties["ai-chat"]["summary"],
            "third"
        );

        // The per-row path creating a chat this device has not seen (`create_node`).
        let new_chat = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "00000000-0000-4000-8000-0000000000d4", "node_type": "ai-chat-native",
                    "content": "peer", "version": 1, "sync_seq": 200,
                    "modified_at": "2099-01-01T00:00:00+00:00",
                    "properties": { "ai-chat": { "agent": "nodespace", "summary": "new" } },
                }))
                .unwrap(),
            ),
        };
        assert!(apply_change(&ns, &pe, &oc, new_chat).await.is_ok());
        assert_eq!(
            ns.get_node("00000000-0000-4000-8000-0000000000d4")
                .await
                .unwrap()
                .unwrap()
                .properties["ai-chat"]["summary"],
            "new"
        );
    }

    /// A text row of a peer, carrying `peerfield` (undeclared here) in `bucket`.
    fn peer_text(id: &str, content: &str, with_field: bool, seq: i64, version: i64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": "text", "content": content,
                    "properties": if with_field { serde_json::json!({ "text": { "peerfield": "theirs" } }) } else { serde_json::json!({}) },
                    "version": version, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": seq,
                }))
                .unwrap(),
            ),
        }
    }

    const PK: &str = "00000000-0000-4000-8000-0000000000f5";
    const PK2: &str = "00000000-0000-4000-8000-0000000000f7";

    fn peer_tombstone(id: &str, version: i64, seq: i64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": "text", "content": "", "properties": {},
                    "version": version, "sync_seq": seq, "is_deleted": true,
                    "modified_at": "2099-01-01T00:00:00+00:00",
                }))
                .unwrap(),
            ),
        }
    }

    async fn declare_peerfield(ns: &Arc<NodeService>) {
        nodespace_core::schema::handle_update_schema(
            ns,
            serde_json::json!({
                "schema_id": "text",
                "add_fields": [{ "name": "peerfield", "type": "text" }]
            }),
        )
        .await
        .unwrap();
    }

    async fn parked_apply() -> (DaemonApply, tempfile::TempDir) {
        let (mut apply, dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        (apply, dir)
    }

    /// The workspace deleted a row that is parked and was never on this device: the entry goes
    /// with the delete and the retry after the field is declared does NOT bring it back.
    #[tokio::test]
    async fn a_cloud_tombstone_drops_the_parked_row_that_was_never_local() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "two", true, 5, 1)]).await;
        assert_eq!(apply.sync_state.lock().await.parked_rows().len(), 1);

        let out = apply_node_upserts_batched(ns, pe, oc, &[peer_tombstone(PK, 2, 6)]).await;
        assert!(!out.halted);
        {
            let st = apply.sync_state.lock().await;
            assert!(st.parked_rows().is_empty(), "the delete released the entry");
            assert!(!st.is_unconfirmed_root(PK));
        }
        declare_peerfield(ns).await;
        assert_eq!(retry_parked_rows(ns, pe, oc).await, 0);
        assert!(ns.get_node(PK).await.unwrap().is_none(), "not resurrected");
    }

    /// Same for a row that is on this device (at version 1): the tombstone deletes it, and the
    /// parked newer version is not applied afterwards.
    #[tokio::test]
    async fn a_cloud_tombstone_drops_the_parked_row_of_an_existing_node() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "new", true, 6, 2)]).await;
        assert_eq!(apply.sync_state.lock().await.parked_rows().len(), 1);

        // The per-row path (a live tombstone) as well as the page path.
        assert!(apply_change(ns, pe, oc, peer_tombstone(PK, 3, 7))
            .await
            .is_ok());
        assert!(ns.get_node(PK).await.unwrap().is_none(), "deleted here");
        assert!(apply.sync_state.lock().await.parked_rows().is_empty());
        declare_peerfield(ns).await;
        assert_eq!(retry_parked_rows(ns, pe, oc).await, 0);
        assert!(ns.get_node(PK).await.unwrap().is_none(), "not resurrected");
    }

    /// A node the person deleted here while its newer row was parked is not brought back by the
    /// retry: the entry is dropped (the delete is not pushed: the node is held back, and this
    /// device never saw the field it would be deleting).
    #[tokio::test]
    async fn a_local_delete_of_a_parked_node_is_not_undone_by_the_retry() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "new", true, 6, 2)]).await;
        let local = ns.get_node(PK).await.unwrap().unwrap();
        ns.delete_node(PK, local.version).await.unwrap();

        declare_peerfield(ns).await;
        assert_eq!(retry_parked_rows(ns, pe, oc).await, 0);
        assert!(ns.get_node(PK).await.unwrap().is_none(), "not resurrected");
        let st = apply.sync_state.lock().await;
        assert!(st.parked_rows().is_empty());
        assert!(!st.is_unconfirmed_root(PK));
    }

    /// An older pulled row never replaces a newer parked one, and a normal apply of a later
    /// version releases the entry and the push hold at once (not at the next retry).
    #[tokio::test]
    async fn parked_rows_keep_the_newest_version_and_a_later_normal_apply_releases_them() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v3", true, 8, 3)]).await;
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v1", true, 5, 1)]).await;
        let parked = apply.sync_state.lock().await.parked_rows();
        assert_eq!(parked.len(), 1);
        assert_eq!(parked[0].1.version, 3, "the older row did not replace it");

        // A later version without the field applies normally and releases the entry.
        let out = apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v4", false, 9, 4)]).await;
        assert!(!out.halted);
        assert_eq!(ns.get_node(PK).await.unwrap().unwrap().content, "v4");
        let st = apply.sync_state.lock().await;
        assert!(st.parked_rows().is_empty());
        assert!(!st.is_unconfirmed_root(PK));
    }

    /// A parked row that cannot be saved is not parked: the page halts in front of it instead
    /// of losing the row for good once the cursor has passed it.
    #[tokio::test]
    async fn a_row_that_cannot_be_recorded_halts_the_page() {
        let (apply, _dir) = parked_apply().await;
        // The parked-rows store cannot be written.
        apply.sync_state.lock().await.break_parked_storage();
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let out = apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "two", true, 5, 1)]).await;
        assert!(out.halted, "not durable, so not skipped");
        assert_eq!(out.applied_up_to, None);
        assert!(apply.sync_state.lock().await.parked_rows().is_empty());
    }

    /// 2000 parked rows: parking them and a retry with the field still undeclared stay fast and
    /// write nothing per row (the rows are table rows, the state file is never rewritten), and
    /// the gate is held for no longer than one entry's check.
    #[tokio::test]
    async fn two_thousand_parked_rows_park_and_retry_without_rewriting_the_state() {
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let ids: Vec<String> = (0..2000)
            .map(|i| format!("00000000-0000-4000-8000-{:012x}", 0x10000 + i))
            .collect();
        let started = std::time::Instant::now();
        for (n, chunk) in ids.chunks(100).enumerate() {
            let page: Vec<RemoteApply> = chunk
                .iter()
                .enumerate()
                .map(|(i, id)| peer_text(id, &"x".repeat(1000), true, (n * 100 + i) as i64 + 10, 1))
                .collect();
            assert!(!apply_node_upserts_batched(ns, pe, oc, &page).await.halted);
        }
        let parking = started.elapsed();
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 2000);
        assert!(
            parking < Duration::from_secs(40),
            "parking took {parking:?}"
        );

        // The field is still undeclared: a retry looks at each entry and touches nothing.
        let gate = apply.sync_state.lock().await.apply_gate();
        // Even with the gate held by someone else the retry finishes: an entry whose field is
        // still undeclared is skipped before the gate is asked for.
        let held = gate.lock().await;
        let started = std::time::Instant::now();
        let retried = tokio::time::timeout(Duration::from_secs(10), retry_parked_rows(ns, pe, oc))
            .await
            .expect("the retry waited for the gate it did not need");
        assert_eq!(retried, 0);
        let retry = started.elapsed();
        assert!(retry < Duration::from_secs(10), "the retry took {retry:?}");
        drop(held);
        assert!(gate.try_lock().is_ok(), "the gate is free after the retry");
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 2000);
        assert!(
            !dir.path().join("sync_state.json").exists(),
            "the state file was never written"
        );
    }

    /// A row the retry lands gets the sync marks a pulled row gets: it is a synced id, and the
    /// push sweep does not read it as an unsynced local node (which would send the cloud's own
    /// content back and bump the version for every peer).
    #[tokio::test]
    async fn a_retry_landed_row_gets_its_sync_marks() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v2", true, 5, 2)]).await;
        declare_peerfield(ns).await;
        assert_eq!(retry_parked_rows(ns, pe, oc).await, 1);
        let landed = ns.get_node(PK).await.unwrap().unwrap();
        let st = apply.sync_state.lock().await;
        assert!(st.has_synced_id(PK), "recorded as synced");
        let unsynced = st.find_unsynced_nodes(&HashMap::from([(
            PK.to_string(),
            landed.version.max(0) as u64,
        )]));
        assert!(
            unsynced.is_empty(),
            "the sweep does not push it: {unsynced:?}"
        );
    }

    async fn journal_rows_after_retry(
        apply: &DaemonApply,
        dir: &std::path::Path,
    ) -> (usize, Vec<nodespace_sync::conflict_journal::SupersededEdit>) {
        let journal = test_journal(dir);
        let applied = with_task_journal(journal.clone(), async {
            retry_parked_rows(&apply.ns, &apply.pending_edges, &apply.order_cache).await
        })
        .await;
        (applied, journal.read_all())
    }

    async fn edit(ns: &Arc<NodeService>, id: &str, content: &str) {
        let local = ns.get_node(id).await.unwrap().unwrap();
        ns.update_node(
            id,
            local.version,
            NodeUpdate::new().with_content(content.to_string()),
        )
        .await
        .unwrap();
    }

    /// A journal whose directory cannot be created: every record fails.
    fn broken_journal(dir: &std::path::Path) -> Arc<ConflictJournal> {
        std::fs::write(dir.join("not-a-dir"), b"x").unwrap();
        Arc::new(ConflictJournal::at(
            dir.join("not-a-dir").join("journal.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ))
    }

    /// An entry expected to land (its field is declared) journals the edit BEFORE it applies: with a
    /// journal that cannot take it, nothing is applied and the edit stays; once the journal works
    /// the edit is journaled and the row lands.
    #[tokio::test]
    async fn a_declared_parked_row_is_not_applied_over_an_edit_the_journal_cannot_take() {
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        edit(ns, PK, "my edit").await;
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v6", true, 6, 6)]).await;
        declare_peerfield(ns).await;

        let broken = broken_journal(dir.path());
        let applied =
            with_task_journal(broken, async { retry_parked_rows(ns, pe, oc).await }).await;
        assert_eq!(
            applied, 0,
            "nothing applied while the edit cannot be journaled"
        );
        assert_eq!(ns.get_node(PK).await.unwrap().unwrap().content, "my edit");
        assert_eq!(
            apply.sync_state.lock().await.parked_row_count(),
            1,
            "still parked"
        );

        let (applied, rows) = journal_rows_after_retry(&apply, dir.path()).await;
        assert_eq!(applied, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].losing_content.as_deref(), Some("my edit"));
        assert_eq!(ns.get_node(PK).await.unwrap().unwrap().content, "v6");
    }

    /// A row whose field cannot be named lands (nothing refuses it); the edit it overwrote is
    /// journaled right after, and if the journal cannot take it the content is put back on the
    /// node.
    #[tokio::test]
    async fn an_unnamed_row_that_lands_puts_the_edit_back_when_the_journal_fails() {
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        edit(ns, PK, "my edit").await;
        let row = serde_json::to_value(
            serde_json::from_value::<nodespace_sync::pull::supabase::SupabaseNode>(
                serde_json::json!({
                    "id": PK, "node_type": "text", "content": "cloud v6", "properties": {},
                    "version": 6, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 6,
                }),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(apply
            .sync_state
            .lock()
            .await
            .park_row(PK, row, "r", 6, true, ("", ""))
            .unwrap());

        let broken = broken_journal(dir.path());
        let applied =
            with_task_journal(broken, async { retry_parked_rows(ns, pe, oc).await }).await;
        assert_eq!(applied, 1, "it landed");
        assert_eq!(
            ns.get_node(PK).await.unwrap().unwrap().content,
            "my edit",
            "the journal failed, so the person's content was put back"
        );
        assert!(with_unjournaled(|v| v.is_empty()));
    }

    /// The write-back is against the version the apply landed at: a newer edit by the person is a
    /// conflict and is kept, and the overwritten edit waits in memory and is appended at the next
    /// retry pass (no text in a log).
    #[tokio::test]
    async fn a_newer_edit_is_kept_over_the_write_back_and_the_old_one_is_journaled_later() {
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "cloud", false, 5, 1)]).await;
        let snapshot = ns.get_node(PK).await.unwrap().unwrap();
        let landed = snapshot.version;
        edit(ns, PK, "newer edit").await;
        let lost = superseded_local_edit(
            &snapshot,
            ConflictCause::Occ,
            6,
            "2099-01-01T00:00:00Z".parse().unwrap(),
        );
        let broken = broken_journal(dir.path());
        with_task_journal(broken, async {
            journal_or_restore(ns, PK, &snapshot, lost, landed).await
        })
        .await;
        assert_eq!(
            ns.get_node(PK).await.unwrap().unwrap().content,
            "newer edit",
            "kept"
        );
        assert_eq!(with_unjournaled(|v| v.len()), 1, "held in memory");

        let (_, rows) = journal_rows_after_retry(&apply, dir.path()).await;
        assert_eq!(rows.len(), 1, "appended at the next retry pass: {rows:?}");
        assert_eq!(rows[0].losing_content.as_deref(), Some("cloud"));
        assert!(with_unjournaled(|v| v.is_empty()));
    }

    /// The journal is written only when the cloud row is going to overwrite a local edit: not
    /// while the field is still undeclared (nothing is applied), not when the gate keeps the
    /// local row; and it is written for an edit made before the row was parked too.
    #[tokio::test]
    async fn the_retry_journals_only_when_it_is_going_to_overwrite_an_edit() {
        // (a) The field is still undeclared and the node was edited while parked: no row, however
        // many retries.
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v6", true, 6, 6)]).await;
        edit(ns, PK, "my edit").await;
        for _ in 0..3 {
            let (applied, rows) = journal_rows_after_retry(&apply, dir.path()).await;
            assert_eq!(
                (applied, rows.len()),
                (0, 0),
                "undeclared: nothing journaled: {rows:?}"
            );
        }
        // (b) Declared, but the local row is ahead of the cloud version: the gate keeps it, and
        // nothing was journaled as superseded.
        for _ in 0..8 {
            edit(ns, PK, "my edit").await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        declare_peerfield(ns).await;
        let (applied, rows) = journal_rows_after_retry(&apply, dir.path()).await;
        assert_eq!(applied, 0, "kept local, so not counted as applied");
        assert!(rows.is_empty(), "the gate kept the local edit: {rows:?}");
        assert_eq!(ns.get_node(PK).await.unwrap().unwrap().content, "my edit");

        // (c) An edit made BEFORE the row was parked is journaled when the row overwrites it.
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        edit(ns, PK, "edited before").await;
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v6", true, 6, 6)]).await;
        declare_peerfield(ns).await;
        let (applied, rows) = journal_rows_after_retry(&apply, dir.path()).await;
        assert_eq!(applied, 1);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].losing_content.as_deref(), Some("edited before"));

        // (d) A node that is exactly what was last synced is overwritten without a journal row.
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        let local = ns.get_node(PK).await.unwrap().unwrap();
        apply.sync_state.lock().await.record_synced_content(
            PK,
            nodespace_sync::merge::fingerprint_of_node(&local),
            1,
        );
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v6", true, 6, 6)]).await;
        declare_peerfield(ns).await;
        let (applied, rows) = journal_rows_after_retry(&apply, dir.path()).await;
        assert_eq!(applied, 1);
        assert!(
            rows.is_empty(),
            "the local row held only synced content: {rows:?}"
        );
    }

    /// A row whose refused key cannot be named (a space in it): the retry tries it only in full
    /// (session start, schema event), never on the tick; a refused attempt journals nothing and
    /// writes nothing (the entry is unchanged), however many times it runs, even with the node
    /// edited while parked.
    #[tokio::test]
    async fn an_unnameable_refused_key_is_not_retried_on_the_tick_and_journals_and_writes_nothing()
    {
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        let bad = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": PK, "node_type": "text", "content": "v6",
                    "properties": { "text": { "bad field": 1 } },
                    "version": 6, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 6,
                }))
                .unwrap(),
            ),
        };
        apply_node_upserts_batched(ns, pe, oc, &[bad]).await;
        assert_eq!(
            apply.sync_state.lock().await.parked_row(PK).unwrap().field,
            ""
        );
        edit(ns, PK, "my edit").await;
        let writes = apply.sync_state.lock().await.parked_store_writes();
        RETRY_ATTEMPTS.with(|n| n.set(0));
        let journal = test_journal(dir.path());
        for _ in 0..4 {
            with_task_journal(journal.clone(), async {
                retry_parked_rows_declared_only(ns, pe, oc).await
            })
            .await;
        }
        assert_eq!(
            RETRY_ATTEMPTS.with(|n| n.get()),
            0,
            "the tick never tries it"
        );
        for _ in 0..4 {
            let (applied, rows) = journal_rows_after_retry(&apply, dir.path()).await;
            assert_eq!((applied, rows.len()), (0, 0), "{rows:?}");
        }
        assert_eq!(
            RETRY_ATTEMPTS.with(|n| n.get()),
            4,
            "a full retry tries it, refused each time"
        );
        assert!(journal.read_all().is_empty());
        let st = apply.sync_state.lock().await;
        assert_eq!(
            st.parked_store_writes(),
            writes,
            "an unchanged refusal writes nothing"
        );
        assert_eq!(st.parked_row_count(), 1);
    }

    /// A released row whose table delete failed is deleted by the next retry pass (the tick's
    /// included), so a restart does not bring it back.
    #[tokio::test]
    async fn the_retry_pass_flushes_a_failed_delete_of_a_released_row() {
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v2", true, 5, 2)]).await;
        apply.sync_state.lock().await.block_parked_deletes(true);
        assert!(apply_change(ns, pe, oc, peer_tombstone(PK, 3, 6))
            .await
            .is_ok());
        assert_eq!(
            apply.sync_state.lock().await.parked_row_count(),
            0,
            "released in memory"
        );
        apply.sync_state.lock().await.block_parked_deletes(false);
        retry_parked_rows_declared_only(ns, pe, oc).await;
        let restarted =
            nodespace_sync::state::SyncStateManager::load(dir.path().join("sync_state.json"))
                .unwrap();
        assert_eq!(restarted.parked_row_count(), 0, "the row did not come back");
    }

    /// The (unreadable) placeholder is skipped before the gate on the tick.
    #[tokio::test]
    async fn the_tick_does_not_take_the_gate_for_an_unreadable_entry() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        assert!(apply
            .sync_state
            .lock()
            .await
            .park_row(
                PK,
                serde_json::Value::Null,
                "unreadable",
                1,
                false,
                ("", "")
            )
            .unwrap());
        let gate = apply.sync_state.lock().await.apply_gate();
        let _held = gate.lock().await;
        RETRY_ATTEMPTS.with(|n| n.set(0));
        tokio::time::timeout(
            Duration::from_secs(5),
            retry_parked_rows_declared_only(ns, pe, oc),
        )
        .await
        .expect("the tick waited for the gate for an unreadable entry");
        assert_eq!(RETRY_ATTEMPTS.with(|n| n.get()), 0);
    }

    /// A read error is not "absent": with the node's existence recorded, a failed read leaves the
    /// entry parked and the node held (it is not taken for a delete made here), and a read error
    /// while parking halts the page instead of losing what the entry would have recorded.
    #[tokio::test]
    async fn a_local_read_error_is_not_taken_for_a_delete_or_for_no_node() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        apply.sync_state.lock().await.record_synced_id(PK);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v2", true, 6, 2)]).await;
        declare_peerfield(ns).await;

        FAIL_LOCAL_READS.with(|f| f.set(true));
        let applied = retry_parked_rows(ns, pe, oc).await;
        let parked_during = apply.sync_state.lock().await.parked_rows().len();
        // And a refused row met while reads fail is not parked either: the page halts.
        let other = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": PK2, "node_type": "text", "content": "x",
                    "properties": { "text": { "otherfield": "theirs" } },
                    "version": 1, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 9,
                }))
                .unwrap(),
            ),
        };
        let out = apply_node_upserts_batched(ns, pe, oc, &[other]).await;
        FAIL_LOCAL_READS.with(|f| f.set(false));
        assert_eq!(applied, 0);
        assert_eq!(parked_during, 1, "the entry stays parked");
        assert!(
            out.halted,
            "the page halts, it does not park without knowing"
        );
        let st = apply.sync_state.lock().await;
        assert!(st.has_synced_id(PK), "not forgotten as a delete");
        assert!(st.is_unconfirmed_root(PK), "still held");
        drop(st);
        assert!(ns.get_node(PK).await.unwrap().is_some());
        // Reads work again: it applies.
        assert_eq!(retry_parked_rows(ns, pe, oc).await, 1);
    }

    /// The pill never names a field the peer put in a key: a key that contains the marker text
    /// makes the parse read a different field, which is rejected.
    #[test]
    fn a_peers_key_cannot_make_the_status_name_another_field() {
        let node = |props: serde_json::Value| -> nodespace_sync::pull::supabase::SupabaseNode {
            serde_json::from_value(serde_json::json!({
                "id": "n", "node_type": "text", "content": "", "properties": props,
                "version": 1, "modified_at": "2099-01-01T00:00:00+00:00",
            }))
            .unwrap()
        };
        let refusal = |key: &str| {
            NodeServiceError::InvalidUpdate(format!(
                "'{key}' is not a field of the type 'text': no schema in its chain declares it, and a node takes only the fields its type declares."
            ))
        };
        // An honest key is named.
        let honest = node(serde_json::json!({ "text": { "peerfield": 1 } }));
        assert_eq!(
            undeclared_field(&refusal("peerfield"), &honest),
            "peerfield"
        );
        // A key made to read as "a" of type "b" is not.
        let key = "a' is not a field of the type 'b";
        let hostile = node(serde_json::json!({ "text": { key: 1 } }));
        assert_eq!(undeclared_field(&refusal(key), &hostile), "");
        // A name that is not a key of the row is not named either.
        assert_eq!(undeclared_field(&refusal("elsewhere"), &honest), "");
    }

    /// A row of a type core refuses a key of is parked under that type, named so in the
    /// status, and applied by the retry once the field is declared on the type.
    #[tokio::test]
    async fn refused_rows_park_under_their_type_and_apply_after_the_declaration() {
        for (wire, core, content) in [
            ("collection", "collection", "Team"),
            ("person", "person", ""),
            ("text", "text", "plain"),
        ] {
            let (apply, _dir) = parked_apply().await;
            let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
            let row = RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": PK, "node_type": wire, "content": content,
                        "properties": { core: { "peerfield": "theirs" } },
                        "version": 1, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 5,
                    }))
                    .unwrap(),
                ),
            };
            let out = apply_node_upserts_batched(ns, pe, oc, &[row]).await;
            assert!(!out.halted, "{wire}: the row parks, the page does not halt");
            let summary = {
                let st = apply.sync_state.lock().await;
                assert_eq!(st.parked_row_count(), 1, "{wire}: parked");
                st.parked_fields_summary().unwrap()
            };
            assert!(
                summary.contains(&format!("{core}.peerfield")) && !summary.contains("sync-"),
                "{wire}: {summary}"
            );
            // Still undeclared: skipped, still parked.
            assert_eq!(retry_parked_rows(ns, pe, oc).await, 0, "{wire}");
            nodespace_core::schema::handle_update_schema(
                ns,
                serde_json::json!({
                    "schema_id": core,
                    "add_fields": [{ "name": "peerfield", "type": "text" }]
                }),
            )
            .await
            .unwrap();
            assert_eq!(
                retry_parked_rows(ns, pe, oc).await,
                1,
                "{wire}: applies once declared"
            );
            let landed = ns.get_node(PK).await.unwrap().unwrap();
            assert_eq!(landed.node_type, core, "{wire}");
            assert_eq!(landed.properties[core]["peerfield"], "theirs", "{wire}");
            assert_eq!(
                apply.sync_state.lock().await.parked_row_count(),
                0,
                "{wire}"
            );
        }
    }

    /// A type with no schema is "cannot tell": it is tried, never skipped forever.
    #[tokio::test]
    async fn the_declared_check_never_skips_on_an_unknown_type() {
        let (apply, _dir) = parked_apply().await;
        let ns = &apply.ns;
        nodespace_core::schema::handle_update_schema(
            ns,
            serde_json::json!({
                "schema_id": "collection",
                "add_fields": [{ "name": "peerfield", "type": "text" }]
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            field_declared(ns, "collection", "peerfield").await,
            Some(true)
        );
        assert_eq!(field_declared(ns, "collection", "other").await, Some(false));
        assert_eq!(
            field_declared(ns, "no-such-type", "anything").await,
            None,
            "no schema: cannot tell"
        );
        assert_eq!(
            field_declared(ns, "collection", "").await,
            None,
            "no name: cannot tell"
        );
    }

    fn peer_text_at(
        id: &str,
        content: &str,
        with_field: bool,
        seq: i64,
        version: i64,
        modified_at: &str,
    ) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": "text", "content": content,
                    "properties": if with_field { serde_json::json!({ "text": { "peerfield": "theirs" } }) } else { serde_json::json!({}) },
                    "version": version, "modified_at": modified_at, "sync_seq": seq,
                }))
                .unwrap(),
            ),
        }
    }

    /// The retry runs under the pull's apply gate and re-reads the entry under it: a tombstone
    /// replayed while the retry waits for the gate drops the entry and the node, and the retry
    /// then applies nothing (the stale row is not brought back, with the field declared or not).
    #[tokio::test]
    async fn the_retry_waits_for_the_apply_gate_and_does_not_apply_a_row_a_tombstone_released() {
        for declared in [true, false] {
            let (apply, _dir) = parked_apply().await;
            let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
            apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v3", true, 5, 3)]).await;
            assert_eq!(apply.sync_state.lock().await.parked_rows().len(), 1);
            if declared {
                declare_peerfield(ns).await;
            }
            let gate = apply.sync_state.lock().await.apply_gate();
            let held = gate.lock().await;
            let mut retry = tokio::spawn({
                let (ns, pe, oc) = (ns.clone(), pe.clone(), oc.clone());
                async move { retry_parked_rows(&ns, &pe, &oc).await }
            });
            // The retry has its snapshot and waits: it does not run ahead of the gate.
            if declared {
                // The retry has its field declared, so it has work: it must wait for the gate.
                // (With the field undeclared it has none and finishes at once, touching nothing.)
                tokio::select! {
                    _ = &mut retry => panic!("the retry ran without the apply gate"),
                    _ = tokio::time::sleep(Duration::from_millis(150)) => {}
                }
            }
            assert!(
                ns.get_node(PK).await.unwrap().is_none(),
                "nothing applied while the gate is held"
            );
            // The replay of the tombstone, holding the gate as a page does.
            assert!(apply_change(ns, pe, oc, peer_tombstone(PK, 4, 6))
                .await
                .is_ok());
            drop(held);

            assert_eq!(retry.await.unwrap(), 0, "declared: {declared}");
            assert!(
                ns.get_node(PK).await.unwrap().is_none(),
                "not resurrected, declared: {declared}"
            );
            let st = apply.sync_state.lock().await;
            assert!(
                st.parked_rows().is_empty(),
                "not re-parked, declared: {declared}"
            );
            assert!(
                !st.is_unconfirmed_root(PK),
                "not re-held, declared: {declared}"
            );
        }
    }

    /// A hard `NodeDelete` of the row releases the parked entry too.
    #[tokio::test]
    async fn a_hard_node_delete_releases_the_parked_row() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "v2", true, 5, 2)]).await;
        assert_eq!(apply.sync_state.lock().await.parked_rows().len(), 1);
        assert!(
            apply_change(ns, pe, oc, RemoteApply::NodeDelete { id: PK.to_string() })
                .await
                .is_ok()
        );
        let st = apply.sync_state.lock().await;
        assert!(st.parked_rows().is_empty());
        assert!(!st.is_unconfirmed_root(PK));
    }

    /// Two hundred parked rows are parked, not halted on, and all apply once the field is
    /// declared; the status text names the field.
    #[tokio::test]
    async fn two_hundred_parked_rows_do_not_halt_the_pull_and_apply_after_the_field_is_declared() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let ids: Vec<String> = (0..200)
            .map(|i| format!("00000000-0000-4000-8000-{:012x}", 0x1000 + i))
            .collect();
        let page: Vec<RemoteApply> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| peer_text(id, "x", true, 100 + i as i64, 1))
            .collect();
        for chunk in page.chunks(100) {
            let out = apply_node_upserts_batched(ns, pe, oc, chunk).await;
            assert!(!out.halted, "a parked row does not halt the page");
        }
        {
            let st = apply.sync_state.lock().await;
            assert_eq!(st.parked_row_count(), 200);
            let text = st.parked_fields_summary().unwrap();
            assert!(
                text.contains("text.peerfield") && text.contains("200"),
                "{text}"
            );
        }
        declare_peerfield(ns).await;
        assert_eq!(retry_parked_rows(ns, pe, oc).await, 200);
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 0);
        for id in &ids {
            assert!(ns.get_node(id).await.unwrap().is_some());
        }
    }

    /// A node edited here while its row was parked: the retry journals that edit before the
    /// cloud row lands over it, so it is recoverable.
    #[tokio::test]
    async fn the_retry_journals_a_local_edit_made_while_the_row_was_parked() {
        let (apply, dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let journal = test_journal(dir.path());
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "cloud v6", true, 6, 6)]).await;
        let local = ns.get_node(PK).await.unwrap().unwrap();
        ns.update_node(
            PK,
            local.version,
            NodeUpdate::new().with_content("my edit".to_string()),
        )
        .await
        .unwrap();
        declare_peerfield(ns).await;

        let applied = with_task_journal(journal.clone(), async {
            retry_parked_rows(ns, pe, oc).await
        })
        .await;
        assert_eq!(applied, 1);
        assert_eq!(ns.get_node(PK).await.unwrap().unwrap().content, "cloud v6");
        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].node_id, PK);
        assert_eq!(rows[0].losing_content.as_deref(), Some("my edit"));
        assert_eq!(rows[0].winning_version, Some(6));
    }

    /// A local delete of a parked node that was synced: the retry drops the entry, does not
    /// bring the node back, and forgets the sync record so the lost-delete recovery never pushes
    /// the delete (which would take a peer's newer, unseen content from everyone).
    #[tokio::test]
    async fn a_local_delete_of_a_parked_synced_node_is_never_pushed() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "old", false, 5, 1)]).await;
        apply.sync_state.lock().await.record_synced_id(PK);
        apply_node_upserts_batched(ns, pe, oc, &[peer_text(PK, "new", true, 6, 2)]).await;
        let local = ns.get_node(PK).await.unwrap().unwrap();
        ns.delete_node(PK, local.version).await.unwrap();
        declare_peerfield(ns).await;
        assert_eq!(retry_parked_rows(ns, pe, oc).await, 0);
        assert!(ns.get_node(PK).await.unwrap().is_none());
        let st = apply.sync_state.lock().await;
        assert!(
            !st.has_synced_id(PK),
            "no lost-delete recovery will push it"
        );
        assert!(st.parked_rows().is_empty());
    }

    /// A newer cloud row that the gate declines (the local edit is newer) settles the parked
    /// entry and its hold the same way on the page path and the per-row path.
    #[tokio::test]
    async fn a_declined_newer_row_releases_the_parked_entry_on_both_paths() {
        const PK2: &str = "00000000-0000-4000-8000-0000000000f6";
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        for (id, per_row) in [(PK, false), (PK2, true)] {
            apply_node_upserts_batched(ns, pe, oc, &[peer_text(id, "old", false, 5, 1)]).await;
            apply_node_upserts_batched(ns, pe, oc, &[peer_text(id, "v3", true, 6, 3)]).await;
            assert!(apply.sync_state.lock().await.is_unconfirmed_root(id));
            // Several local edits: the local row is ahead of the newer cloud version.
            for _ in 0..5 {
                let local = ns.get_node(id).await.unwrap().unwrap();
                ns.update_node(
                    id,
                    local.version,
                    NodeUpdate::new().with_content("local edit".to_string()),
                )
                .await
                .unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            // Newer version, but an older timestamp than the local edit: the gate declines it.
            let newer = peer_text_at(id, "v4", false, 7, 4, "2000-01-01T00:00:00+00:00");
            if per_row {
                assert!(apply_change(ns, pe, oc, newer).await.is_ok());
            } else {
                let out = apply_node_upserts_batched(ns, pe, oc, &[newer]).await;
                assert!(!out.halted);
                assert!(out.gate_declined.contains(id), "the gate declined it");
            }
            assert_eq!(
                ns.get_node(id).await.unwrap().unwrap().content,
                "local edit"
            );
            let st = apply.sync_state.lock().await;
            assert!(
                !st.parked_rows().iter().any(|(pid, _)| pid == id),
                "per_row {per_row}: the entry is released"
            );
            assert!(
                !st.is_unconfirmed_root(id),
                "per_row {per_row}: and so is the hold"
            );
        }
    }

    /// A pulled row carrying a field this device does not declare (a peer's custom field:
    /// core's schemas are device-only) no longer halts the pull. A page of three applies rows
    /// one and three, sets row two aside whole and holds its node back from every push, the
    /// cursor goes past it, and it applies once the field is declared.
    #[tokio::test]
    async fn a_row_with_an_undeclared_field_is_parked_and_applies_once_the_field_is_declared() {
        const R1: &str = "00000000-0000-4000-8000-0000000000f1";
        const R2: &str = "00000000-0000-4000-8000-0000000000f2";
        const R3: &str = "00000000-0000-4000-8000-0000000000f3";
        let (mut apply, _dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let page = [
            peer_text(R1, "one", false, 10, 1),
            peer_text(R2, "two", true, 11, 1),
            peer_text(R3, "three", false, 12, 1),
        ];

        let out =
            apply_node_upserts_batched(&apply.ns, &apply.pending_edges, &apply.order_cache, &page)
                .await;
        assert!(!out.halted, "the refused row does not halt the page");
        assert_eq!(
            out.applied_up_to,
            Some(12),
            "the cursor passes the parked row"
        );
        assert!(out.gate_declined.contains(R2), "it is not marked synced");
        assert_eq!(apply.ns.get_node(R1).await.unwrap().unwrap().content, "one");
        assert_eq!(
            apply.ns.get_node(R3).await.unwrap().unwrap().content,
            "three"
        );
        assert!(
            apply.ns.get_node(R2).await.unwrap().is_none(),
            "nothing of it is written"
        );
        let handle = {
            let st = apply.sync_state.lock().await;
            assert_eq!(st.parked_rows().len(), 1);
            assert!(st.parked_rows()[0].1.reason.contains("peerfield"));
            assert!(st.is_unconfirmed_root(R2), "held back from every push");
            st.unconfirmed_roots_handle()
        };
        let gate = nodespace_sync::built_in_policy::BuiltInGate::new(apply.ns.clone())
            .with_unconfirmed_roots(handle);
        assert!(
            gate.withholds_node(R2).await,
            "the push path withholds the parked node"
        );

        // Still undeclared: a retry changes nothing and the row stays parked and held.
        let again = retry_parked_rows(&apply.ns, &apply.pending_edges, &apply.order_cache).await;
        assert_eq!(again, 0);
        assert_eq!(apply.sync_state.lock().await.parked_rows().len(), 1);
        assert!(apply.sync_state.lock().await.is_unconfirmed_root(R2));

        // The person declares the field; the row applies and the hold goes.
        nodespace_core::schema::handle_update_schema(
            &apply.ns,
            serde_json::json!({
                "schema_id": "text",
                "add_fields": [{ "name": "peerfield", "type": "text" }]
            }),
        )
        .await
        .unwrap();
        let applied = retry_parked_rows(&apply.ns, &apply.pending_edges, &apply.order_cache).await;
        assert_eq!(applied, 1);
        let row = apply.ns.get_node(R2).await.unwrap().unwrap();
        assert_eq!(row.content, "two");
        assert_eq!(row.properties["text"]["peerfield"], "theirs");
        let st = apply.sync_state.lock().await;
        assert!(st.parked_rows().is_empty());
        assert!(!st.is_unconfirmed_root(R2), "released from the push hold");
    }

    /// The same refusal on a row this device already holds: the local row is left exactly as
    /// it was, nothing about it is pushed while it is parked (a PATCH would replace the
    /// cloud's properties wholesale and clear the field this device cannot hold), and the
    /// cursor goes on.
    #[tokio::test]
    async fn a_parked_update_leaves_the_local_row_alone_and_is_never_pushed_back() {
        const R: &str = "00000000-0000-4000-8000-0000000000f4";
        let (mut apply, _dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
        let first =
            apply_node_upserts_batched(&apply.ns, &pe, &oc, &[peer_text(R, "old", false, 5, 1)])
                .await;
        assert!(!first.halted);
        let before = apply.ns.get_node(R).await.unwrap().unwrap();

        let out =
            apply_node_upserts_batched(&apply.ns, &pe, &oc, &[peer_text(R, "new", true, 6, 2)])
                .await;
        assert!(!out.halted);
        assert_eq!(out.applied_up_to, Some(6));
        let after = apply.ns.get_node(R).await.unwrap().unwrap();
        assert_eq!(after.content, "old");
        assert_eq!(after.version, before.version, "the local row is untouched");
        let st = apply.sync_state.lock().await;
        assert!(st.is_unconfirmed_root(R), "its pushes are held");
        let gate = nodespace_sync::built_in_policy::BuiltInGate::new(apply.ns.clone())
            .with_unconfirmed_roots(st.unconfirmed_roots_handle());
        assert!(gate.withholds_node(R).await);
        // It is not a delete either: the local node is still there, so no local delete is owed.
        assert!(apply.ns.get_node(R).await.unwrap().is_some());
    }

    /// A pulled update of a seeded root goes through the batched update (it must not stamp the
    /// seed's edit mark), and carries a peer's `system` field value like any other row.
    #[tokio::test]
    async fn a_pulled_update_of_a_seeded_root_carries_a_system_field() {
        let (ns, _dir) = bound_ns().await;
        let id = ns
            .create_node(Node::new_with_id(
                PEER_PERSON.into(),
                "collection".into(),
                "Seeded".into(),
                serde_json::json!({ "_seed": { "key": "k", "config_version": "v" } }),
            ))
            .await
            .unwrap();
        let core = cloud_row(
            &id,
            "collection",
            5,
            "Seeded",
            serde_json::json!({
                "collection": { "owner_person_id": "p-1" },
                "_seed": { "key": "k", "config_version": "v" }
            }),
        );
        let applied = apply_node_upsert(&ns, &id, &core, 5, None).await.unwrap();
        assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
        let n = ns.get_node(&id).await.unwrap().unwrap();
        assert_eq!(
            nodespace_sync::node_kinds::owner_person_id_of(&n.properties),
            Some("p-1")
        );
    }

    /// The pull's lift covers its own write only: afterwards a user-facing write of the
    /// same fields is refused, and an ordinary field still writes.
    #[tokio::test]
    async fn the_system_field_guard_stays_active_for_user_facing_writes_after_a_pull() {
        let (ns, _dir) = bound_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let setting = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        let oc = cache_with_setting(&ns, setting);
        assert!(
            !apply_node_upserts_batched(&ns, &pe, &oc, &peer_page(1, "first"))
                .await
                .halted
        );

        let chat = ns.get_node(PEER_CHAT).await.unwrap().unwrap();
        let refused = ns
            .update_node(
                PEER_CHAT,
                chat.version,
                NodeUpdate::new()
                    .with_properties(serde_json::json!({ "ai-chat": { "summary": "mine" } })),
            )
            .await
            .expect_err("a user-facing write of a chat summary is refused");
        assert!(refused.to_string().contains("summary"), "{refused}");
        let person = ns.get_node(PEER_PERSON).await.unwrap().unwrap();
        let unchanged = ns.get_node(PEER_CHAT).await.unwrap().unwrap();
        assert_eq!(unchanged.properties["ai-chat"]["summary"], "first");

        // An ordinary field of the same node is not locked by any of it.
        ns.update_node(
            PEER_PERSON,
            person.version,
            NodeUpdate::new()
                .with_properties(serde_json::json!({ "person": { "first_name": "Ada" } })),
        )
        .await
        .expect("a user's own field writes");
    }

    /// A pulled row, shaped as the cloud sends it.
    fn row_at(id: &str, ty: &str, props: serde_json::Value, seq: u64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": ty, "content": id, "properties": props,
                    "version": 3, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": seq,
                }))
                .unwrap(),
            ),
        }
    }

    const REFUSED_ID: &str = "00000000-0000-4000-8000-00000000f001";
    const LATER_ID: &str = "00000000-0000-4000-8000-00000000f002";

    /// The row a peer sends for a user schema it made with `create_schema` (`definition`), with
    /// `extra` properties added the way a row can carry them.
    async fn peer_schema_row(
        definition: serde_json::Value,
        extra: serde_json::Value,
        seq: u64,
    ) -> RemoteApply {
        let (peer, _dir) = test_ns().await;
        let out = nodespace_core::schema::handle_create_schema(&peer, definition)
            .await
            .unwrap();
        let stored = peer
            .get_node(out["schemaId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        let mut props = stored.properties.clone();
        for (k, v) in extra.as_object().unwrap() {
            props[k] = v.clone();
        }
        let mut row = row_at(&stored.id, "schema", props, seq);
        if let RemoteApply::NodeUpsert { node } = &mut row {
            node.content = stored.content.clone();
        }
        row
    }

    fn color_schema() -> serde_json::Value {
        serde_json::json!({
            "name": "rigcase",
            "fields": [{ "name": "color", "type": "text", "protection": "user", "indexed": false }],
        })
    }

    async fn user_schema_row(seq: u64) -> RemoteApply {
        peer_schema_row(color_schema(), serde_json::json!({}), seq).await
    }

    /// A user-made schema that arrives with fields is made through core's schema path (a plain
    /// create refuses it), so the device holds the schema with its fields, the row is not set
    /// aside, and the rows behind it apply. Both the per-row and the batched page (the batched
    /// write refuses a schema with fields, so that page goes through the per-row path whole).
    async fn a_pulled_schema_with_fields_is_applied(batched: bool) {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let page = vec![
            user_schema_row(4).await,
            row_at(LATER_ID, "text", serde_json::json!({}), 5),
        ];
        if batched {
            let out = apply_node_upserts_batched(ns, pe, oc, &page).await;
            assert!(!out.halted, "the page does not halt on the schema");
            assert_eq!(out.applied_up_to, Some(5));
        } else {
            for change in page {
                let applied = apply_change(ns, pe, oc, change).await.expect("applied");
                assert!(!applied.parked, "the schema is applied, not set aside");
            }
        }
        let schema = ns
            .get_schema_node("rigcase")
            .await
            .unwrap()
            .expect("the schema");
        assert_eq!(schema.fields.len(), 1, "the fields arrive with it");
        assert_eq!(schema.fields[0].name, "color");
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 0);
        assert!(
            ns.get_node(LATER_ID).await.unwrap().is_some(),
            "the row behind applies"
        );
        // The device can then hold an instance of the type.
        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-00000000f003".into(),
            "rigcase".into(),
            "x".into(),
            serde_json::json!({}),
        ))
        .await
        .expect("an instance of the pulled schema");
    }

    #[tokio::test]
    async fn a_pulled_schema_with_fields_is_applied_per_row() {
        a_pulled_schema_with_fields_is_applied(false).await;
    }

    #[tokio::test]
    async fn a_pulled_schema_with_fields_is_applied_in_a_batched_page() {
        a_pulled_schema_with_fields_is_applied(true).await;
    }

    /// The version the local schema row holds is what the apply reports, not the cloud's.
    #[tokio::test]
    async fn a_pulled_schema_reports_the_version_the_local_row_holds() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let applied = apply_change(ns, pe, oc, user_schema_row(4).await)
            .await
            .unwrap();
        let held = ns.get_node("rigcase").await.unwrap().unwrap().version;
        assert_eq!(applied.local_version, Some(held));
    }

    /// A pulled schema carrying the type it extends, a relationship, a description and fields
    /// arrives whole: the device holds the chain, the relationship and the description, an
    /// instance using a field inherited from the parent applies without being set aside, and the
    /// stored row holds the same content as the cloud row, so nothing is sent back changed.
    #[tokio::test]
    async fn a_pulled_schema_with_an_extends_a_relationship_and_a_description_arrives_whole() {
        let relationship = serde_json::json!({
            "name": "related_work", "targetType": "task", "direction": "out",
            "cardinality": "many", "reverseName": "related_to", "reverseCardinality": "many",
        });
        let mut definition = color_schema();
        definition["extends"] = "task".into();
        definition["description"] = "A case from the rig".into();
        definition["relationships"] = serde_json::json!([relationship]);
        // The peer's node row holds neither the parent, the relationships nor the description;
        // a row that carries them is the one the device must not reduce.
        let row = peer_schema_row(
            definition,
            serde_json::json!({
                "extends": "task",
                "description": "A case from the rig",
                "relationships": [relationship],
            }),
            4,
        )
        .await;
        let synced = row.synced_content().unwrap();
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let applied = apply_change(ns, pe, oc, row).await.expect("applied");
        assert!(
            !applied.parked,
            "the schema is applied whole, not set aside"
        );
        let schema = ns
            .get_schema_node("rigcase")
            .await
            .unwrap()
            .expect("the schema");
        assert_eq!(schema.extends.as_deref(), Some("task"), "the chain arrives");
        assert_eq!(schema.relationships.len(), 1, "the relationship arrives");
        assert_eq!(schema.relationships[0].name, "related_work");
        assert_eq!(schema.fields[0].name, "color");
        let kids = ns.get_children("rigcase").await.unwrap();
        assert!(
            kids.iter()
                .any(|k| k.content.contains("A case from the rig")),
            "the description arrives as the schema's subtree"
        );
        // The stored row re-fingerprints equal to the cloud row: it is not sent back changed.
        let stored = ns.get_node("rigcase").await.unwrap().unwrap();
        assert_eq!(nodespace_sync::merge::fingerprint_of_node(&stored), synced);
        // An instance using a field inherited from `task` applies without being set aside.
        let applied = apply_change(
            ns,
            pe,
            oc,
            row_at(
                LATER_ID,
                "rigcase",
                serde_json::json!({ "task": { "status": "open" } }),
                5,
            ),
        )
        .await
        .expect("applied");
        assert!(!applied.parked);
        let instance = ns.get_node(LATER_ID).await.unwrap().unwrap();
        assert_eq!(instance.properties["task"]["status"], "open");
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 0);
    }

    /// A schema row that carries something `create_schema` cannot take (an unknown key, custom
    /// fields) is set aside whole rather than made as a reduced copy, and nothing is made.
    #[tokio::test]
    async fn a_pulled_schema_carrying_what_core_cannot_take_is_set_aside_not_reduced() {
        for (what, extra) in [
            ("an unknown key", serde_json::json!({ "futureKey": 1 })),
            (
                "custom fields",
                serde_json::json!({ "customFields": [{ "name": "x", "type": "text", "protection": "user", "indexed": false }] }),
            ),
        ] {
            let (apply, _dir) = parked_apply().await;
            let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
            let row = peer_schema_row(color_schema(), extra, 4).await;
            let applied = apply_change(ns, pe, oc, row).await.expect("settled");
            assert!(applied.parked, "{what}: set aside");
            let reason = apply
                .sync_state
                .lock()
                .await
                .parked_row("rigcase")
                .unwrap()
                .reason;
            assert!(
                reason.contains("cannot hold") || reason.contains("cannot take"),
                "{what}: {reason}"
            );
            assert!(
                ns.get_node("rigcase").await.unwrap().is_none(),
                "{what}: nothing made"
            );
        }
    }

    /// A schema core would store differently from the workspace's row (here a field without the
    /// friendly name every `create_schema` adds) is not kept: this device would send it back
    /// changed. The schema just made is removed and the row is set aside.
    #[tokio::test]
    async fn a_pulled_schema_that_would_be_stored_differently_is_removed_and_set_aside() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let row = row_at(
            "rigcase",
            "schema",
            serde_json::json!({
                "isCore": false, "schemaVersion": 1,
                "fields": [{ "name": "color", "type": "text", "protection": "user", "indexed": false }],
            }),
            4,
        );
        let applied = apply_change(ns, pe, oc, row).await.expect("settled");
        assert!(applied.parked);
        assert!(
            ns.get_node("rigcase").await.unwrap().is_none(),
            "the copy is removed again"
        );
    }

    /// A schema row stored under an id other than its name's cannot be made through
    /// `create_schema`: it is set aside, not retried for ever.
    #[tokio::test]
    async fn a_pulled_schema_under_the_wrong_id_is_set_aside() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let mut row = user_schema_row(4).await;
        if let RemoteApply::NodeUpsert { node } = &mut row {
            node.content = "Another Name".into();
        }
        let applied = apply_change(ns, pe, oc, row).await.expect("settled");
        assert!(applied.parked);
        assert!(ns.get_schema_node("another-name").await.unwrap().is_none());
        assert!(ns.get_schema_node("rigcase").await.unwrap().is_none());
    }

    /// A row core refuses for a reason that never changes (here a task with a status its schema
    /// does not allow) is set aside and reported; the page goes on past it, the rows behind it
    /// apply, and nothing is held. Per-row and batched.
    async fn a_permanently_refused_row_is_set_aside(batched: bool) {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let page = vec![
            row_at(
                REFUSED_ID,
                "task",
                serde_json::json!({ "task": { "status": "not-a-status" } }),
                4,
            ),
            row_at(LATER_ID, "text", serde_json::json!({}), 5),
        ];
        if batched {
            let out = apply_node_upserts_batched(ns, pe, oc, &page).await;
            assert!(!out.halted, "the page goes on past the refused row");
            assert_eq!(out.applied_up_to, Some(5), "the cursor passes it");
        } else {
            let out = apply_page_per_row(ns, pe, oc, &page).await;
            assert!(!out.halted);
            assert_eq!(out.applied_up_to, Some(5));
        }
        assert!(ns.get_node(REFUSED_ID).await.unwrap().is_none());
        assert!(
            ns.get_node(LATER_ID).await.unwrap().is_some(),
            "the later row applies"
        );
        let st = apply.sync_state.lock().await;
        assert_eq!(st.parked_row_count(), 1, "the refused row is set aside");
        assert!(st.parked_ids().contains(&REFUSED_ID.to_string()));
        // The status pill says the row was refused and why, not that a field is missing.
        let text = st.parked_fields_summary().unwrap();
        assert!(text.contains("refused"), "{text}");
        assert!(text.contains("not-a-status"), "{text}");
        assert!(!text.contains("waiting for fields"), "{text}");
        assert!(!text.contains("(unreadable)"), "{text}");
    }

    #[tokio::test]
    async fn a_permanently_refused_row_is_set_aside_per_row() {
        a_permanently_refused_row_is_set_aside(false).await;
    }

    #[tokio::test]
    async fn a_permanently_refused_row_is_set_aside_in_a_batched_page() {
        a_permanently_refused_row_is_set_aside(true).await;
    }

    /// Make the create of `id` fail with `make()` while `body` runs.
    async fn failing_create<T>(
        id: &str,
        make: fn() -> NodeServiceError,
        body: impl std::future::Future<Output = T>,
    ) -> T {
        FAIL_NODE_CREATES.with(|f| *f.borrow_mut() = Some((id.to_string(), make)));
        let out = body.await;
        FAIL_NODE_CREATES.with(|f| *f.borrow_mut() = None);
        out
    }

    /// A failure that is not a verdict on the row (a busy store, a parent not landed, a version
    /// conflict, a node not found) is not set aside at once: the page halts in front of the row,
    /// nothing is parked, and the same row applies on the next try.
    #[tokio::test]
    async fn a_transient_failure_still_halts_and_retries() {
        let errors: [(&str, MakeError); 4] = [
            ("a busy store", || {
                NodeServiceError::QueryFailed("database is locked".into())
            }),
            ("a parent not landed", || {
                NodeServiceError::invalid_parent("p")
            }),
            ("a version conflict", || {
                NodeServiceError::version_conflict("n", 1, 2)
            }),
            ("a node not found", || NodeServiceError::node_not_found("n")),
        ];
        for (i, (what, make)) in errors.into_iter().enumerate() {
            let id = format!("00000000-0000-4000-8000-00000000f1{i:02}");
            let (apply, _dir) = parked_apply().await;
            let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
            let page = vec![
                row_at(&id, "text", serde_json::json!({}), 4),
                row_at(LATER_ID, "text", serde_json::json!({}), 5),
            ];
            let out = failing_create(&id, make, apply_page_per_row(ns, pe, oc, &page)).await;
            assert!(out.halted, "{what}: the page halts");
            assert_eq!(
                out.applied_up_to, None,
                "{what}: the cursor stays in front of it"
            );
            assert_eq!(
                apply.sync_state.lock().await.parked_row_count(),
                0,
                "{what}: nothing is set aside"
            );
            assert!(ns.get_node(&id).await.unwrap().is_none());

            let out = apply_page_per_row(ns, pe, oc, &page).await;
            assert!(!out.halted, "{what}: the retry applies the row");
            assert_eq!(out.applied_up_to, Some(5));
            assert!(ns.get_node(&id).await.unwrap().is_some());
        }
    }

    /// The other verdicts on a row (an invariant rule fails, a tree rule or a hierarchy rule is
    /// broken) are set aside at once, and the page goes on.
    #[tokio::test]
    async fn an_invariant_or_hierarchy_refusal_is_set_aside_and_the_page_goes_on() {
        let errors: [(&str, MakeError); 3] = [
            ("an invariant rule", || {
                NodeServiceError::InvariantRuleFailed {
                    play_id: "p".into(),
                    rule_name: "r".into(),
                    message: "no".into(),
                }
            }),
            ("a tree rule", || {
                nodespace_core::db::TreeInvariantViolation::must_be_root("t", None).into()
            }),
            ("a hierarchy rule", || {
                NodeServiceError::HierarchyViolation("no".into())
            }),
        ];
        for (i, (what, make)) in errors.into_iter().enumerate() {
            let id = format!("00000000-0000-4000-8000-00000000f2{i:02}");
            let (apply, _dir) = parked_apply().await;
            let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
            let page = vec![
                row_at(&id, "text", serde_json::json!({}), 4),
                row_at(LATER_ID, "text", serde_json::json!({}), 5),
            ];
            let out = failing_create(&id, make, apply_page_per_row(ns, pe, oc, &page)).await;
            assert!(!out.halted, "{what}: the page goes on");
            assert_eq!(out.applied_up_to, Some(5));
            assert_eq!(
                apply.sync_state.lock().await.parked_row_count(),
                1,
                "{what}: set aside"
            );
            assert!(ns.get_node(LATER_ID).await.unwrap().is_some());
        }
    }

    /// No row halts the pull for ever, whatever the error: one that fails
    /// `MAX_CONSECUTIVE_HALTS` times in a row (here a store error that looks like a lasting
    /// refusal) is set aside with its last error, the page goes on past it, and the status says
    /// so. Before that it still halts and retries.
    #[tokio::test]
    async fn a_row_that_halts_the_page_too_many_times_in_a_row_is_set_aside() {
        let id = "00000000-0000-4000-8000-00000000f301";
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let page = vec![
            row_at(id, "text", serde_json::json!({}), 4),
            row_at(LATER_ID, "text", serde_json::json!({}), 5),
        ];
        let make: fn() -> NodeServiceError =
            || NodeServiceError::QueryFailed("trigger refused the row".into());
        for attempt in 1..MAX_CONSECUTIVE_HALTS {
            let out = failing_create(id, make, apply_page_per_row(ns, pe, oc, &page)).await;
            assert!(out.halted, "attempt {attempt} still halts");
            assert_eq!(apply.sync_state.lock().await.parked_row_count(), 0);
        }
        let out = failing_create(id, make, apply_page_per_row(ns, pe, oc, &page)).await;
        assert!(
            !out.halted,
            "the attempt that reaches the bound sets the row aside"
        );
        assert_eq!(out.applied_up_to, Some(5), "and the cursor goes on");
        assert!(ns.get_node(LATER_ID).await.unwrap().is_some());
        let st = apply.sync_state.lock().await;
        assert_eq!(st.parked_row_count(), 1);
        let text = st.parked_fields_summary().unwrap();
        assert!(text.contains("trigger refused the row"), "{text}");
        assert!(
            text.contains(&format!("{MAX_CONSECUTIVE_HALTS} tries")),
            "{text}"
        );
    }

    /// A row that applies between failures starts its count again: the failures must be in a row.
    #[tokio::test]
    async fn a_success_between_failures_resets_the_halt_count() {
        let id = "00000000-0000-4000-8000-00000000f302";
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let page = vec![row_at(id, "text", serde_json::json!({}), 4)];
        let make: fn() -> NodeServiceError =
            || NodeServiceError::QueryFailed("database is locked".into());
        for _ in 0..MAX_CONSECUTIVE_HALTS - 1 {
            assert!(
                failing_create(id, make, apply_page_per_row(ns, pe, oc, &page))
                    .await
                    .halted
            );
        }
        assert!(
            !apply_page_per_row(ns, pe, oc, &page).await.halted,
            "it applies"
        );
        // Fresh count: failing again does not reach the bound at the first failure.
        let (ns2, _d) = test_ns().await;
        let out = failing_create(id, make, apply_page_per_row(&ns2, pe, oc, &page)).await;
        assert!(out.halted);
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 0);
    }

    /// A store that says it is locked is given longer than other failures before its row is set
    /// aside (it clears by itself), but the bound is still there: at `MAX_CONSECUTIVE_HALTS_BUSY`
    /// the row is set aside and the catch-up goes on.
    #[tokio::test]
    async fn a_busy_store_is_given_a_longer_bound_that_is_still_a_bound() {
        assert!(
            (MAX_CONSECUTIVE_HALTS..=100).contains(&MAX_CONSECUTIVE_HALTS_BUSY),
            "a longer bound, but a small one"
        );
        let id = "00000000-0000-4000-8000-00000000f401";
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let page = vec![
            row_at(id, "text", serde_json::json!({}), 4),
            row_at(LATER_ID, "text", serde_json::json!({}), 5),
        ];
        let make: MakeError = || NodeServiceError::QueryFailed("database is locked".into());
        for attempt in 1..MAX_CONSECUTIVE_HALTS_BUSY {
            let out = failing_create(id, make, apply_page_per_row(ns, pe, oc, &page)).await;
            assert!(
                out.halted,
                "attempt {attempt}: a busy store still halts and retries"
            );
            assert_eq!(
                apply.sync_state.lock().await.parked_row_count(),
                0,
                "attempt {attempt}"
            );
        }
        let out = failing_create(id, make, apply_page_per_row(ns, pe, oc, &page)).await;
        assert!(!out.halted, "the bound still sets the row aside");
        assert_eq!(out.applied_up_to, Some(5));
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 1);
    }

    /// Only a store that says it is locked or busy gets the longer bound.
    #[test]
    fn only_a_locked_or_busy_store_gets_the_longer_halt_bound() {
        let busy = NodeServiceError::QueryFailed("database is locked".into());
        let also_busy = NodeServiceError::TransactionFailed {
            context: "Busy".into(),
        };
        let other = NodeServiceError::QueryFailed("trigger refused the row".into());
        assert_eq!(halt_bound_for(&busy), MAX_CONSECUTIVE_HALTS_BUSY);
        assert_eq!(halt_bound_for(&also_busy), MAX_CONSECUTIVE_HALTS_BUSY);
        assert_eq!(halt_bound_for(&other), MAX_CONSECUTIVE_HALTS);
        assert_eq!(
            halt_bound_for(&NodeServiceError::node_not_found("n")),
            MAX_CONSECUTIVE_HALTS
        );
    }

    /// When the set-aside list is full the log says plainly that the catch-up is stopped, why,
    /// and at which row.
    #[test]
    fn the_full_list_error_names_the_row_and_says_the_catch_up_is_stopped() {
        let text =
            set_aside_list_full_message("row-17", "task", "2000 synced item(s) are refused.");
        assert!(text.contains("catch-up is stopped"), "{text}");
        assert!(text.contains("row-17"), "{text}");
        assert!(
            text.contains("list of rows it has set aside is full"),
            "{text}"
        );
    }

    /// A later row for a schema already held, changing only the parent, relationships or
    /// description, is not applied (those are applied when the schema is first made); it is
    /// noticed (the keys are listed) and the schema keeps what it holds.
    #[tokio::test]
    async fn a_schema_update_changing_only_the_creation_time_keys_is_noticed_and_not_applied() {
        let mut definition = color_schema();
        definition["extends"] = "task".into();
        let first = peer_schema_row(definition, serde_json::json!({ "extends": "task" }), 4).await;
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        apply_change(ns, pe, oc, first.clone()).await.unwrap();
        let RemoteApply::NodeUpsert { node } = &first else {
            unreachable!()
        };
        let mut changed = (**node).clone();
        changed.properties["extends"] = "note".into();
        changed.properties["description"] = "now described".into();
        changed.version = 9;
        assert_eq!(schema_extras_of(&changed), ["extends", "description"]);
        assert!(schema_extras_of(&(**node).clone()).contains(&"extends"));
        apply_change(
            ns,
            pe,
            oc,
            RemoteApply::NodeUpsert {
                node: Box::new(changed),
            },
        )
        .await
        .unwrap();
        let schema = ns.get_schema_node("rigcase").await.unwrap().unwrap();
        assert_eq!(
            schema.extends.as_deref(),
            Some("task"),
            "the held parent is kept"
        );
        let mut plain = (**node).clone();
        plain.properties = serde_json::json!({ "fields": [] });
        assert!(schema_extras_of(&plain).is_empty());
        plain.node_type = "text".into();
        plain.properties = serde_json::json!({ "extends": "x" });
        assert!(schema_extras_of(&plain).is_empty(), "only schema rows");
    }

    /// Which refusals are verdicts on the row and which may pass on their own.
    #[test]
    fn only_verdicts_on_the_row_are_permanent_refusals() {
        for permanent in [
            NodeServiceError::invalid_update("x"),
            NodeServiceError::UnknownNodeType {
                node_type: "t".into(),
            },
            NodeServiceError::PlayValidationFailed { errors: "e".into() },
            NodeServiceError::SerializationError("s".into()),
            NodeServiceError::InvariantRuleFailed {
                play_id: "p".into(),
                rule_name: "r".into(),
                message: "m".into(),
            },
            NodeServiceError::HierarchyViolation("h".into()),
            nodespace_core::db::TreeInvariantViolation::must_be_root("t", None).into(),
        ] {
            assert!(is_permanent_refusal(&permanent), "{permanent}");
        }
        for transient in [
            NodeServiceError::QueryFailed("FOREIGN KEY constraint failed".into()),
            NodeServiceError::QueryFailed("database is locked".into()),
            NodeServiceError::TransactionFailed {
                context: "c".into(),
            },
            NodeServiceError::node_not_found("n"),
            NodeServiceError::invalid_parent("p"),
            NodeServiceError::version_conflict("n", 1, 2),
        ] {
            assert!(!is_permanent_refusal(&transient), "{transient}");
        }
    }

    /// Finding for the wedge question: a row core refuses makes `apply_change` fail and the
    /// page `halted` with the cursor left in front of it, so every later row of the page
    /// waits and the next reconnect meets the same refusal. Here the database is not
    /// bound and the person row names a key no type declares, so core refuses it even inside
    /// the lift.
    #[tokio::test]
    async fn a_row_core_refuses_halts_the_page_and_the_cursor_stays_in_front_of_it() {
        let (ns, _dir) = unbound_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let mut page = peer_page_with_person(
            1,
            "first",
            serde_json::json!({ "person": { "undeclared_field": "x" } }),
        );
        // seq 4 (an ordinary note), then the person (seq 110, refused) and the chat (seq 112).
        page.insert(
            0,
            RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": "00000000-0000-4000-8000-0000000000d3", "node_type": "text",
                        "content": "fine", "properties": {}, "version": 1, "sync_seq": 4,
                    }))
                    .unwrap(),
                ),
            },
        );
        let out = apply_node_upserts_batched(&ns, &pe, &oc, &page).await;
        assert!(out.halted, "the refused row halts the page");
        assert_eq!(
            out.applied_up_to,
            Some(4),
            "the cursor stops at the last row before the refused one"
        );
        assert!(
            ns.get_node(PEER_CHAT).await.unwrap().is_none(),
            "the rows behind the refused one wait"
        );
        assert!(
            ns.get_node(PEER_PERSON).await.unwrap().is_none(),
            "the person row is not written"
        );
    }

    /// A pulled row in a shape this version of Sync does not read (a retired `sync-*` type, a
    /// retired subtype bucket, a `plugin:`-prefixed state key) is not applied as it is: it is
    /// set aside like a row core refused, held back from every push, and the cursor goes on.
    /// The same page applies the rows around it, and no schema of a subtype is created.
    async fn retired_rows_are_parked_not_applied(batched: bool) {
        let retired = [
            (
                "type sync-collection",
                "sync-collection",
                serde_json::json!({ "sync-collection": { "owner_person_id": "p-1" } }),
            ),
            ("type sync-person", "sync-person", serde_json::json!({})),
            (
                "bucket on a collection",
                "collection",
                serde_json::json!({ "collection": {}, "sync-collection": { "owner_person_id": "p-1" } }),
            ),
            (
                "bucket on a person",
                "person",
                serde_json::json!({ "sync-person": { "auth_status": "bound" } }),
            ),
            (
                "plugin owner key",
                "collection",
                serde_json::json!({ "collection": { "plugin:owner_person_id": "p-1" } }),
            ),
            (
                "plugin status key",
                "person",
                serde_json::json!({ "person": { "plugin:auth_status": "bound" } }),
            ),
        ];
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let upsert = |id: &str, ty: &str, props: serde_json::Value| RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": ty, "content": "C", "properties": props,
                    "version": 1, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 5,
                }))
                .unwrap(),
            ),
        };
        let ids: Vec<String> = (0..retired.len())
            .map(|i| format!("00000000-0000-4000-8000-00000000e0{i:02}"))
            .collect();
        let mut page: Vec<RemoteApply> = retired
            .iter()
            .zip(&ids)
            .map(|((_, ty, props), id)| upsert(id, ty, props.clone()))
            .collect();
        // A bare row beside them applies.
        page.push(upsert(
            NEW_COLL,
            "collection",
            serde_json::json!({ "collection": { "description": "d" } }),
        ));
        if batched {
            let out = apply_node_upserts_batched(ns, pe, oc, &page).await;
            assert!(!out.halted, "the page does not halt");
        } else {
            for change in page {
                let applied = apply_change(ns, pe, oc, change).await.expect("settled");
                assert!(applied.durable);
            }
        }
        for ((what, _, _), id) in retired.iter().zip(&ids) {
            assert!(
                ns.get_node(id).await.unwrap().is_none(),
                "a row with a {what} is not applied"
            );
        }
        assert_eq!(
            apply.sync_state.lock().await.parked_row_count(),
            retired.len(),
            "every retired row is parked"
        );
        assert!(
            ns.get_node(NEW_COLL).await.unwrap().is_some(),
            "the bare row applies"
        );
        for schema in [
            nodespace_sync::node_kinds::LEGACY_SYNC_COLLECTION,
            nodespace_sync::node_kinds::LEGACY_SYNC_PERSON,
        ] {
            assert!(ns.get_node(schema).await.unwrap().is_none());
        }
        // Retrying does not apply them either: the row is still in a retired shape.
        retry_parked_rows(ns, pe, oc).await;
        for id in &ids {
            assert!(ns.get_node(id).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn a_pulled_row_in_a_retired_shape_is_parked_not_applied_per_row() {
        retired_rows_are_parked_not_applied(false).await;
    }

    #[tokio::test]
    async fn a_pulled_row_in_a_retired_shape_is_parked_not_applied_in_a_batched_page() {
        retired_rows_are_parked_not_applied(true).await;
    }

    /// A retired row core WOULD accept (the database still has a `sync-collection` schema,
    /// as a database not yet moved off the subtypes does) is still parked by a batched page,
    /// not written: the batch must not rely on core refusing it.
    #[tokio::test]
    async fn a_batched_page_parks_a_retired_row_that_core_would_accept() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let retired = nodespace_sync::node_kinds::LEGACY_SYNC_COLLECTION;
        nodespace_core::schema::handle_create_schema(
            ns,
            serde_json::json!({ "name": retired, "extends": "collection", "fields": [] }),
        )
        .await
        .unwrap();
        let id = "00000000-0000-4000-8000-00000000e0ff";
        let page = vec![RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": retired, "content": "C", "properties": {},
                    "version": 1, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 5,
                }))
                .unwrap(),
            ),
        }];
        let out = apply_node_upserts_batched(ns, pe, oc, &page).await;
        assert!(!out.halted);
        assert!(ns.get_node(id).await.unwrap().is_none(), "not written");
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 1);
    }

    /// A tombstone or hard delete of a row parked for its shape releases the entry, like any
    /// parked row: a deleted row is never brought back.
    #[tokio::test]
    async fn a_cloud_delete_releases_a_row_parked_for_its_shape() {
        let (apply, _dir) = parked_apply().await;
        let (ns, pe, oc) = (&apply.ns, &apply.pending_edges, &apply.order_cache);
        let row = |deleted: bool, version: i64| RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": PK, "node_type": "sync-collection", "content": "C",
                    "properties": {}, "version": version, "is_deleted": deleted,
                    "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 5,
                }))
                .unwrap(),
            ),
        };
        apply_change(ns, pe, oc, row(false, 1)).await.unwrap();
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 1);
        apply_change(ns, pe, oc, row(true, 2)).await.unwrap();
        assert_eq!(apply.sync_state.lock().await.parked_row_count(), 0);
    }

    /// A collection row with no owner key, or a null owner, is an ordinary shared collection:
    /// the pull applies it. One with any non-null `owner_person_id`, a blank one included
    /// (the cloud judges it private), is never applied here.
    #[tokio::test]
    async fn the_pull_applies_a_collection_and_skips_only_one_with_an_owner() {
        let (ns, _dir) = typed_ns().await;
        let pe = Arc::new(Mutex::new(PendingEdges::default()));
        let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
        let upsert = |id: &str, props: serde_json::Value| RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": "collection", "properties": props,
                    "content": "C", "version": 1, "sync_seq": 5,
                }))
                .unwrap(),
            ),
        };
        let empty = "00000000-0000-4000-8000-0000000000d1";
        let foreign = "00000000-0000-4000-8000-0000000000d2";
        let blank = "00000000-0000-4000-8000-0000000000d3";
        let null_owner = "00000000-0000-4000-8000-0000000000d5";
        for change in [
            upsert(empty, serde_json::json!({ "collection": {} })),
            upsert(
                foreign,
                serde_json::json!({ "collection": { "owner_person_id": "someone-else" } }),
            ),
            upsert(
                blank,
                serde_json::json!({ "collection": { "owner_person_id": "  " } }),
            ),
            upsert(
                null_owner,
                serde_json::json!({ "collection": { "owner_person_id": null } }),
            ),
        ] {
            apply_change(&ns, &pe, &oc, change).await.unwrap();
        }
        assert!(ns.get_node(empty).await.unwrap().is_some(), "no owner");
        assert!(
            ns.get_node(null_owner).await.unwrap().is_some(),
            "null owner"
        );
        assert!(
            ns.get_node(blank).await.unwrap().is_none(),
            "a blank owner is private in the cloud, so it is not applied"
        );
        assert!(
            ns.get_node(foreign).await.unwrap().is_none(),
            "another member's private collection is never applied"
        );
    }

    /// A collection whose owner is held under its own key is "only what was last synced"
    /// when the digest recorded for it equals the digest of the local node, so a peer's
    /// newer edit arriving afterwards is applied, not held back as a local edit and pushed
    /// over.
    #[tokio::test]
    async fn a_peers_edit_applies_over_a_row_that_holds_only_what_was_last_synced() {
        let (ns, _dir) = typed_ns().await;
        let id = ns
            .create_node(Node::new(
                "collection".into(),
                "Team".into(),
                nodespace_sync::node_kinds::with_owner_person_id(&serde_json::json!({}), "p-1")
                    .unwrap(),
            ))
            .await
            .unwrap();
        let held = ns.get_node(&id).await.unwrap().unwrap();
        let base = base_of(
            &nodespace_sync::merge::content_fingerprint(
                "collection",
                "Team",
                &serde_json::json!({ "collection": { "owner_person_id": "p-1" } }),
                "active",
            ),
            held.version as u64,
        );
        // The peer renamed it at the version the device holds, an instant later.
        let mut core = cloud_row(
            &id,
            "collection",
            held.version,
            "Team, renamed",
            serde_json::json!({ "collection": { "owner_person_id": "p-1" } }),
        );
        core.modified_at = held.modified_at + chrono::Duration::seconds(1);

        let applied = apply_node_upsert(&ns, &id, &core, core.version, Some(&base))
            .await
            .unwrap();

        assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
        let n = ns.get_node(&id).await.unwrap().unwrap();
        assert_eq!(n.content, "Team, renamed");
        assert_eq!(n.node_type, "collection");
    }

    /// The batched path of a cold pull applies as the single-row path does: a page of cloud
    /// collections, new and existing, lands as `collection`.
    #[tokio::test]
    async fn batched_apply_applies_cloud_collections_as_collections() {
        let (ns, _dir) = typed_ns().await;
        let existing = ns
            .create_node(Node::new(
                "collection".into(),
                "Old".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        let page: Vec<RemoteApply> = [(existing.as_str(), 7, "Existing, renamed"), (NEW_COLL, 1, "Brand new")]
            .into_iter()
            .enumerate()
            .map(|(i, (id, version, content))| RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": id,
                        "node_type": "collection",
                        "properties": { "collection": {} },
                        "content": content,
                        "version": version,
                        "modified_at": (chrono::Utc::now() + chrono::Duration::seconds(10)).to_rfc3339(),
                        "sync_seq": i as i64 + 1,
                    }))
                    .unwrap(),
                ),
            })
            .collect();
        let pending = Arc::new(Mutex::new(PendingEdges::default()));
        let cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        let outcome = apply_node_upserts_batched(&ns, &pending, &cache, &page).await;

        assert!(!outcome.halted);
        for id in [existing.as_str(), NEW_COLL] {
            let n = ns.get_node(id).await.unwrap().unwrap();
            assert_eq!(n.node_type, "collection", "{id}");
        }
        assert_eq!(
            ns.get_node(&existing).await.unwrap().unwrap().content,
            "Existing, renamed"
        );
    }

    /// After the pull applies cloud rows and the push builds the rows a bound database
    /// sends, no node of the database has a Sync subtype name, and the rows sent hold
    /// Sync's state fields under their own keys.
    #[tokio::test]
    async fn no_node_has_a_sync_subtype_name_after_pull_and_push() {
        let (ns, _dir) = unbound_ns().await;
        crate::sync_settings::set_bound_tenant(&ns, "tenant_test", "")
            .await
            .unwrap();
        for (id, ty, props) in [
            (
                NEW_COLL,
                "collection",
                serde_json::json!({ "collection": { "owner_person_id": "p-1" } }),
            ),
            (TYPED_COLL, "collection", serde_json::json!({})),
            (
                PLAIN_COLL,
                "person",
                serde_json::json!({ "person": { "first_name": "Ada" } }),
            ),
        ] {
            let content = if ty == "person" { "" } else { "Row" };
            let core = cloud_row(id, ty, 1, content, props);
            apply_node_upsert(&ns, id, &core, 1, None).await.unwrap();
        }
        let mine = ns
            .maintaining_system_fields(
                ns.create_node(Node::new(
                    "collection".into(),
                    "Mine".into(),
                    nodespace_sync::node_kinds::with_owner_person_id(&serde_json::json!({}), "p-1")
                        .unwrap(),
                )),
            )
            .await
            .unwrap();

        for ty in [
            nodespace_sync::node_kinds::LEGACY_SYNC_COLLECTION,
            nodespace_sync::node_kinds::LEGACY_SYNC_PERSON,
        ] {
            assert!(
                ns.query_nodes_by_type(ty, true).await.unwrap().is_empty(),
                "no node is typed {ty}"
            );
            assert!(ns.get_node(ty).await.unwrap().is_none(), "no {ty} schema");
        }
        for id in [NEW_COLL, TYPED_COLL, PLAIN_COLL, mine.as_str()] {
            let n = ns.get_node(id).await.unwrap().unwrap();
            let row = nodespace_sync::migration::push::node_row(&n);
            assert!(
                row["node_type"] == "collection" || row["node_type"] == "person",
                "{row}"
            );
            assert!(
                nodespace_sync::node_kinds::retired_shape(
                    row["node_type"].as_str().unwrap(),
                    &row["properties"]
                )
                .is_none(),
                "{row}"
            );
        }
        let row =
            nodespace_sync::migration::push::node_row(&ns.get_node(&mine).await.unwrap().unwrap());
        assert_eq!(row["properties"]["collection"]["owner_person_id"], "p-1");
    }

    /// A peer device that declared `work_status` on `decision`, and the row it sends for a
    /// decision holding a value: the wire body the writer builds, with the definition under
    /// `properties._declares`.
    async fn decision_row_from_a(
        id: &str,
        status: &str,
        seq: i64,
        field: serde_json::Value,
    ) -> (RemoteApply, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let a = Arc::new(NodeService::new(&mut store).await.unwrap());
        nodespace_core::schema::handle_update_schema(
            &a,
            serde_json::json!({ "schema_id": "decision", "add_fields": [field] }),
        )
        .await
        .unwrap();
        let mut row = serde_json::json!({
            "id": id, "node_type": "decision", "content": "d", "lifecycle_status": "active",
            "properties": { "decision": { "work_status": status } },
            "version": 1, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": seq,
        });
        let d = nodespace_sync::declarations::collect(&a, "decision", &row["properties"])
            .await
            .unwrap()
            .unwrap();
        nodespace_sync::declarations::attach(&mut row, &d);
        let node = serde_json::from_value(row).unwrap();
        (
            RemoteApply::NodeUpsert {
                node: Box::new(node),
            },
            dir,
        )
    }

    fn work_status(kind: &str) -> serde_json::Value {
        if kind == "enum" {
            serde_json::json!({ "name": "work_status", "type": "enum",
                "coreValues": [{ "value": "open", "label": "Open" }, { "value": "done", "label": "Done" }] })
        } else {
            serde_json::json!({ "name": "work_status", "type": "text" })
        }
    }

    const DEC: &str = "00000000-0000-4000-8000-0000000000d1";

    /// The failure this exists to prevent: a fresh device pulls a row whose custom field it
    /// lacks. The definition came with the row, so the device declares it and applies the row:
    /// nothing parked, no Problem, the definition is not kept on the node.
    #[tokio::test]
    async fn a_row_sent_with_its_definition_applies_on_a_fresh_device() {
        for per_row in [false, true] {
            let (row, _peer) = decision_row_from_a(DEC, "open", 5, work_status("enum")).await;
            let (mut apply, _dir) = daemon_apply(0).await;
            apply.order_cache =
                Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
            let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
            if per_row {
                assert!(apply_change(&apply.ns, &pe, &oc, row).await.is_ok());
            } else {
                let out = apply_node_upserts_batched(&apply.ns, &pe, &oc, &[row]).await;
                assert!(!out.halted);
            }
            let node = apply.ns.get_node(DEC).await.unwrap().expect("applied");
            assert_eq!(
                node.properties["decision"]["work_status"], "open",
                "per_row {per_row}"
            );
            assert!(
                node.properties
                    .get(nodespace_sync::declarations::KEY)
                    .is_none(),
                "the definition is not stored on the node"
            );
            let st = apply.sync_state.lock().await;
            assert!(st.parked_rows().is_empty(), "per_row {per_row}");
            assert!(st.parked_fields_summary().is_none());
        }
    }

    /// A definition that clashes with the local field of the same name changes nothing: the
    /// row is parked, the status names the field and says what to do, the local field is as it
    /// was. Once the person removes the conflicting field, the retry declares and applies.
    #[tokio::test]
    async fn a_row_whose_definition_clashes_is_parked_with_a_named_status_and_nothing_changes() {
        let (row, _peer) = decision_row_from_a(DEC, "open", 5, work_status("enum")).await;
        let (mut apply, _dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
        nodespace_core::schema::handle_update_schema(
            &apply.ns,
            serde_json::json!({ "schema_id": "decision", "add_fields": [work_status("text")] }),
        )
        .await
        .unwrap();
        let out = apply_node_upserts_batched(&apply.ns, &pe, &oc, &[row]).await;
        assert!(!out.halted, "the pull goes on");
        assert!(
            apply.ns.get_node(DEC).await.unwrap().is_none(),
            "nothing applied"
        );
        {
            let st = apply.sync_state.lock().await;
            assert_eq!(st.parked_rows().len(), 1);
            assert!(st.is_unconfirmed_root(DEC), "held from every push");
            let text = st.parked_fields_summary().unwrap();
            assert!(
                text.contains("decision.work_status is defined differently"),
                "{text}"
            );
            assert!(text.contains("Make the two definitions the same"), "{text}");
        }
        let schema = apply.ns.get_schema_node("decision").await.unwrap().unwrap();
        let f = schema
            .custom_fields
            .iter()
            .find(|f| f.name == "work_status")
            .unwrap();
        assert_eq!(
            f.field_type,
            nodespace_core::models::schema::SchemaFieldType::Text
        );

        nodespace_core::schema::handle_update_schema(
            &apply.ns,
            serde_json::json!({ "schema_id": "decision", "remove_fields": ["work_status"], "force": true }),
        )
        .await
        .unwrap();
        assert_eq!(retry_parked_rows(&apply.ns, &pe, &oc).await, 1);
        let node = apply.ns.get_node(DEC).await.unwrap().unwrap();
        assert_eq!(node.properties["decision"]["work_status"], "open");
        assert!(apply.sync_state.lock().await.parked_rows().is_empty());
    }

    /// A definition larger than the cap is not taken: the row is parked with a named status and
    /// nothing is declared (a peer chooses the size).
    #[tokio::test]
    async fn a_row_with_an_oversized_definition_is_parked_and_declares_nothing() {
        let (row, _peer) = decision_row_from_a(DEC, "open", 5, work_status("enum")).await;
        let RemoteApply::NodeUpsert { mut node } = row else {
            unreachable!()
        };
        let fields: Vec<serde_json::Value> = (0..=nodespace_sync::declarations::MAX_ENTRIES)
            .map(|i| serde_json::json!({ "schema": "decision", "field": { "name": format!("f{i}"), "type": "text" } }))
            .collect();
        node.properties[nodespace_sync::declarations::KEY]["fields"] =
            serde_json::Value::Array(fields);
        let (mut apply, _dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
        let out =
            apply_node_upserts_batched(&apply.ns, &pe, &oc, &[RemoteApply::NodeUpsert { node }])
                .await;
        assert!(!out.halted);
        let text = apply
            .sync_state
            .lock()
            .await
            .parked_fields_summary()
            .unwrap();
        assert!(text.contains("too large"), "{text}");
        let schema = apply.ns.get_schema_node("decision").await.unwrap().unwrap();
        assert!(
            schema
                .custom_fields
                .iter()
                .all(|f| !f.name.starts_with('f')),
            "nothing declared"
        );
    }

    /// A relationship this device defines differently is logged, never held: the row applies
    /// (its edges never sync, so nothing in the row depends on the relationship).
    #[tokio::test]
    async fn a_relationship_clash_does_not_hold_the_row() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let a = Arc::new(NodeService::new(&mut store).await.unwrap());
        let rel = |card: &str| {
            serde_json::json!({ "name": "described_by", "targetType": "text",
            "direction": "out", "cardinality": card, "reverseName": "describes", "reverseCardinality": "many" })
        };
        nodespace_core::schema::handle_update_schema(
            &a,
            serde_json::json!({ "schema_id": "text", "add_relationships": [rel("many")] }),
        )
        .await
        .unwrap();
        let mut row = serde_json::json!({ "id": DEC, "node_type": "text", "content": "t", "lifecycle_status": "active",
            "properties": { "text": {} }, "version": 1, "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": 5 });
        let d = nodespace_sync::declarations::collect(&a, "text", &row["properties"])
            .await
            .unwrap()
            .unwrap();
        nodespace_sync::declarations::attach(&mut row, &d);
        let node = serde_json::from_value(row).unwrap();
        let (mut apply, _dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
        nodespace_core::schema::handle_update_schema(
            &apply.ns,
            serde_json::json!({ "schema_id": "text", "add_relationships": [rel("one")] }),
        )
        .await
        .unwrap();
        let out = apply_node_upserts_batched(
            &apply.ns,
            &pe,
            &oc,
            &[RemoteApply::NodeUpsert {
                node: Box::new(node),
            }],
        )
        .await;
        assert!(!out.halted);
        assert!(
            apply.ns.get_node(DEC).await.unwrap().is_some(),
            "the row applies"
        );
        assert!(apply.sync_state.lock().await.parked_rows().is_empty());
    }

    /// A row sent without its definition (by a build that does not send them, or before) is
    /// parked as before, and the status now says what to do.
    #[tokio::test]
    async fn a_row_with_no_definition_is_parked_and_the_status_names_the_action() {
        let (row, _peer) = decision_row_from_a(DEC, "open", 5, work_status("enum")).await;
        let RemoteApply::NodeUpsert { mut node } = row else {
            unreachable!()
        };
        node.properties
            .as_object_mut()
            .unwrap()
            .remove(nodespace_sync::declarations::KEY);
        let (mut apply, _dir) = daemon_apply(0).await;
        apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
        let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
        let out =
            apply_node_upserts_batched(&apply.ns, &pe, &oc, &[RemoteApply::NodeUpsert { node }])
                .await;
        assert!(!out.halted);
        let text = apply
            .sync_state
            .lock()
            .await
            .parked_fields_summary()
            .unwrap();
        assert!(text.contains("decision.work_status"), "{text}");
        assert!(text.contains("Add each field to its type here"), "{text}");
    }

    /// The rows this build sends for custom data, kept in
    /// `tests/fixtures/next_build_rows.json`: the compatibility check feeds them to the previous
    /// release's apply code (a throwaway checkout of its tag). The test fails when the writer's
    /// output no longer matches the file; `UPDATE_FIXTURE=1` rewrites it.
    #[tokio::test]
    async fn the_rows_sent_for_custom_data_match_the_compatibility_fixture() {
        async fn wire_row(
            id: &str,
            node_type: &str,
            props: serde_json::Value,
            updates: Vec<serde_json::Value>,
            seq: i64,
        ) -> serde_json::Value {
            let dir = tempfile::tempdir().unwrap();
            let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
            let a = Arc::new(NodeService::new(&mut store).await.unwrap());
            for u in updates {
                nodespace_core::schema::handle_update_schema(&a, u)
                    .await
                    .unwrap();
            }
            let mut row = serde_json::json!({
                "id": id, "node_type": node_type,
                "content": if node_type == "person" { "" } else { "c" },
                "lifecycle_status": "active",
                "properties": props, "version": 1,
                "modified_at": "2099-01-01T00:00:00+00:00", "sync_seq": seq,
            });
            if let Some(d) =
                nodespace_sync::declarations::collect(&a, node_type, &row["properties"])
                    .await
                    .unwrap()
            {
                nodespace_sync::declarations::attach(&mut row, &d);
            }
            row
        }
        let text_field = serde_json::json!({ "name": "peerfield", "type": "text" });
        let rel = |name: &str| {
            serde_json::json!({ "schema_id": "text", "add_relationships": [{
                "name": name, "targetType": "text", "direction": "out", "cardinality": "many",
                "reverseName": "reverse", "reverseCardinality": "many" }] })
        };
        // A node case carries its baseline: the same row without the data this build added
        // (no custom bucket, no definition). An edge case carries the edge without its extra
        // properties. A case with no baseline is a baseline itself.
        let node_case = |label: &str, declared_first: bool, row: serde_json::Value| {
            let mut baseline = row.clone();
            baseline["properties"] = serde_json::json!({});
            serde_json::json!({ "label": label, "kind": "node",
                "declare_text_peerfield_first": declared_first, "row": row, "baseline_row": baseline })
        };
        // A row whose shape this build did not change (a person, a private collection, which
        // another device never applies): its baseline is the row itself, so the case records
        // that the previous release treats it the same way.
        let unchanged_case = |label: &str, row: serde_json::Value| {
            serde_json::json!({ "label": label, "kind": "node",
                "declare_text_peerfield_first": false, "row": row.clone(), "baseline_row": row })
        };
        // An edge case carries the edge, the baseline (an edge of the kind the previous release
        // knows, possibly another kind and without the extra properties), and the outcome the
        // previous release is expected to have: `applied`, or `ignored_by_old_build` for a kind it
        // does not know (dropped without a park or a status). `ends` are the node types of the
        // source and target the harness creates; `source_content` the text of the source, where
        // `{target}` stands for the target's id (the marker a mention is derived from).
        // The id is the one the writer derives for the kind, so a removal that names only the id
        // (what realtime delivers) resolves as it does in production.
        let edge_row = |kind: &str, props: serde_json::Value| {
            let (a, b) = (
                "00000000-0000-4000-8000-0000000f0001",
                "00000000-0000-4000-8000-0000000f0002",
            );
            let id = if kind == "member_of" {
                nodespace_sync::push::postgrest::member_of_edge_id(a, b)
            } else {
                nodespace_sync::push::supabase::edge_id(a, b, kind)
            };
            serde_json::json!({
                "id": id, "in_node": a, "out_node": b,
                "relationship_type": kind, "properties": props, "sync_seq": 20 })
        };
        let edge_case = |label: &str,
                         kind: &str,
                         props: serde_json::Value,
                         base_kind: &str,
                         base: serde_json::Value,
                         expect: &str,
                         ends: (&str, &str),
                         source_content: Option<&str>| {
            // A mention stays when its source's text still holds the marker; every other kind is
            // removed (or was never held) when the workspace removes it.
            let expect_remove = if kind == "mentions" {
                "kept_by_content"
            } else {
                "removed"
            };
            let mut case = serde_json::json!({ "label": label, "kind": "edge",
                "expect": expect, "expect_remove": expect_remove, "in_type": ends.0, "out_type": ends.1,
                "declare_text_peerfield_first": false,
                "row": edge_row(kind, props), "baseline_row": edge_row(base_kind, base) });
            if let Some(content) = source_content {
                case["source_content"] = content.into();
            }
            case
        };
        // The kinds the previous release knows: applied, and their own baseline.
        let known = |label: &str,
                     kind: &str,
                     props: serde_json::Value,
                     base: serde_json::Value,
                     ends: (&str, &str),
                     content: Option<&str>| {
            edge_case(label, kind, props, kind, base, "applied", ends, content)
        };
        // A kind that is new in this build: dropped by the previous release, and judged against
        // a parent edge between the same two nodes. Each kind with and without properties.
        // The row is the one this build's writer makes (`typed_edges::edge_row`), so a change to
        // its shape changes this file.
        let new_kind = |kind: &str, props: serde_json::Value, label: String| {
            let mut case = edge_case(
                &label,
                kind,
                props.clone(),
                "has_child",
                serde_json::json!({ "order": 1.0 }),
                "ignored_by_old_build",
                ("text", "text"),
                None,
            );
            let mut written = nodespace_sync::typed_edges::edge_row(
                "00000000-0000-4000-8000-0000000f0001",
                "00000000-0000-4000-8000-0000000f0002",
                kind,
                &props,
            );
            written["sync_seq"] = 20.into();
            case["row"] = written;
            case
        };

        let cases = serde_json::json!([
            node_case("enum_field_on_decision_undeclared_on_the_old_device", false,
                wire_row("00000000-0000-4000-8000-0000000000b1", "decision",
                    serde_json::json!({ "decision": { "work_status": "open" } }),
                    vec![serde_json::json!({ "schema_id": "decision", "add_fields": [work_status("enum")] })], 5).await),
            node_case("text_field_declared_on_the_old_device", true,
                wire_row("00000000-0000-4000-8000-0000000000b2", "text",
                    serde_json::json!({ "text": { "peerfield": "v" } }),
                    vec![serde_json::json!({ "schema_id": "text", "add_fields": [text_field.clone()] })], 6).await),
            node_case("text_field_undeclared_on_the_old_device", false,
                wire_row("00000000-0000-4000-8000-0000000000b3", "text",
                    serde_json::json!({ "text": { "peerfield": "v" } }),
                    vec![serde_json::json!({ "schema_id": "text", "add_fields": [text_field.clone()] })], 7).await),
            node_case("relationship_only_with_own_bucket", false,
                wire_row("00000000-0000-4000-8000-0000000000b4", "text",
                    serde_json::json!({ "text": {} }), vec![rel("described_by")], 8).await),
            node_case("relationship_only_no_own_bucket", false,
                wire_row("00000000-0000-4000-8000-0000000000b5", "text",
                    serde_json::json!({}), vec![rel("described_by")], 9).await),
            node_case("plain_text_node", false,
                wire_row("00000000-0000-4000-8000-0000000000b6", "text",
                    serde_json::json!({}), vec![], 10).await),
            node_case("plain_task_node_with_core_field", false,
                wire_row("00000000-0000-4000-8000-0000000000b7", "task",
                    serde_json::json!({ "task": { "status": "open" } }), vec![], 11).await),
            unchanged_case("plain_person_node",
                wire_row("00000000-0000-4000-8000-0000000000b8", "person",
                    serde_json::json!({ "person": { "first_name": "Ada" } }), vec![], 12).await),
            unchanged_case("private_collection_row_is_skipped",
                wire_row("00000000-0000-4000-8000-0000000000b9", "collection",
                    serde_json::json!({ "collection": { "owner_person_id": "00000000-0000-4000-8000-0000000000b8" } }), vec![], 13).await),
            known("has_child_edge_with_order_and_moved_at", "has_child",
                serde_json::json!({ "order": 1.5, "moved_at": "2099-01-01T00:00:00+00:00" }),
                serde_json::json!({ "order": 1.5 }), ("text", "text"), None),
            known("has_child_edge_with_order_and_origin", "has_child",
                serde_json::json!({ "order": 1.5, "origin": "0a1b2c3d-0000-4000-8000-000000000001" }),
                serde_json::json!({ "order": 1.5 }), ("text", "text"), None),
            known("has_child_edge_with_order", "has_child",
                serde_json::json!({ "order": 1.5 }), serde_json::json!({ "order": 1.5 }), ("text", "text"), None),
            known("member_of_edge_with_permission", "member_of",
                serde_json::json!({ "sync": { "permission": "modify" } }), serde_json::json!({}),
                ("collection", "text"), None),
            known("mentions_edge", "mentions", serde_json::json!({}), serde_json::json!({}),
                ("text", "text"), Some("see [t](nodespace://{target})")),
            // The assignee and the project of a task are both a `tasks` edge (the person or
            // project is the source); decision links, `blocks`, `duplicates`, `relates_to`, and a
            // relationship a person declared (`described_by`) are the other kinds this build sends.
            new_kind("tasks", serde_json::json!({}), "tasks_edge_assignee_or_project".into()),
            new_kind("tasks", serde_json::json!({ "role": "lead" }), "tasks_edge_assignee_or_project_with_properties".into()),
            new_kind("decisions", serde_json::json!({}), "decisions_edge".into()),
            new_kind("decisions", serde_json::json!({ "note": "n" }), "decisions_edge_with_properties".into()),
            new_kind("blocks", serde_json::json!({}), "blocks_edge".into()),
            new_kind("blocks", serde_json::json!({ "why": "api" }), "blocks_edge_with_properties".into()),
            new_kind("duplicates", serde_json::json!({}), "duplicates_edge".into()),
            new_kind("duplicates", serde_json::json!({ "why": "same" }), "duplicates_edge_with_properties".into()),
            new_kind("relates_to", serde_json::json!({}), "relates_to_edge".into()),
            new_kind("relates_to", serde_json::json!({ "note": "n" }), "relates_to_edge_with_properties".into()),
            new_kind("described_by", serde_json::json!({}), "user_declared_edge".into()),
            new_kind("described_by", serde_json::json!({ "p": 1 }), "user_declared_edge_with_properties".into()),
        ]);
        let path = format!(
            "{}/tests/fixtures/next_build_rows.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let rendered = serde_json::to_string_pretty(&cases).unwrap() + "\n";
        if std::env::var("UPDATE_FIXTURE").is_ok() {
            std::fs::write(&path, &rendered).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            rendered,
            "the fixture of the rows this build sends is stale (UPDATE_FIXTURE=1 rewrites it)"
        );
    }

    // ── A replay of content the device already holds changes nothing ────────────

    const HELD: &str = "00000000-0000-4000-8000-000000d00001";

    /// A local row at version 1 whose text equals what the cloud holds at version 3 (one
    /// cloud write that coalesced several edits, or a reconnect after a reset of the
    /// counter): replaying it must leave the version and modified time as they were.
    #[tokio::test]
    async fn a_replayed_row_with_the_content_the_device_holds_keeps_its_version() {
        let (apply, _dir) = daemon_apply(0).await;
        seed_local(&apply.ns, HELD, "same text", 1).await;
        let before = apply.ns.get_node(HELD).await.unwrap().unwrap();

        let landed = apply
            .apply(upsert_active(
                HELD,
                3,
                "same text",
                "2099-01-01T00:00:00Z",
                9,
            ))
            .await
            .unwrap();

        let after = apply.ns.get_node(HELD).await.unwrap().unwrap();
        assert_eq!(after.version, before.version, "the version must not move");
        assert_eq!(
            after.modified_at, before.modified_at,
            "the modified time must not move"
        );
        assert_eq!(landed, None, "nothing was written, so nothing is echoed");
    }

    /// The same replay through the batched page path the reconnect catch-up uses.
    #[tokio::test]
    async fn a_replayed_page_with_the_content_the_device_holds_keeps_its_version() {
        let (apply, _dir) = daemon_apply(0).await;
        seed_local(&apply.ns, HELD, "same text", 1).await;
        let before = apply.ns.get_node(HELD).await.unwrap().unwrap();
        let page = vec![upsert_active(
            HELD,
            3,
            "same text",
            "2099-01-01T00:00:00Z",
            9,
        )];
        let pe = Arc::new(Mutex::new(PendingEdges::default()));

        let out = apply_node_upserts_batched(&apply.ns, &pe, &apply.order_cache, &page).await;

        assert!(!out.halted);
        let after = apply.ns.get_node(HELD).await.unwrap().unwrap();
        assert_eq!(after.version, before.version, "the version must not move");
        assert_eq!(after.modified_at, before.modified_at);
    }

    /// A write made with the version read before the reconnect still succeeds when the
    /// replay found nothing changed.
    #[tokio::test]
    async fn a_write_with_a_version_read_before_a_replay_succeeds_when_nothing_changed() {
        let (apply, _dir) = daemon_apply(0).await;
        seed_local(&apply.ns, HELD, "same text", 1).await;
        let read_before = apply.ns.get_node(HELD).await.unwrap().unwrap().version;

        apply
            .apply(upsert_active(
                HELD,
                3,
                "same text",
                "2099-01-01T00:00:00Z",
                9,
            ))
            .await
            .unwrap();

        apply
            .ns
            .update_node(
                HELD,
                read_before,
                NodeUpdate {
                    content: Some("edited after the reconnect".into()),
                    ..Default::default()
                },
            )
            .await
            .expect("the version read before the replay must still be current");
    }

    /// The sweep mark of a row left as it was is in local version space: the person's next
    /// edit is still seen as unsynced and pushed.
    #[tokio::test]
    async fn a_row_left_as_it_was_by_a_replay_does_not_hide_the_next_local_edit() {
        let (apply, _dir) = daemon_apply(0).await;
        seed_local(&apply.ns, HELD, "same text", 1).await;

        apply
            .apply(upsert_active(
                HELD,
                3,
                "same text",
                "2099-01-01T00:00:00Z",
                9,
            ))
            .await
            .unwrap();
        apply
            .ns
            .update_node(
                HELD,
                1,
                NodeUpdate {
                    content: Some("typed after the replay".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let st = apply.sync_state.lock().await;
        let local = HashMap::from([(HELD.to_string(), 2u64)]);
        assert_eq!(
            st.find_unsynced_nodes(&local),
            vec![HELD.to_string()],
            "the edit made after the replay is still owed to the cloud"
        );
    }

    /// A newer cloud row whose content differs is still written.
    #[tokio::test]
    async fn a_replayed_row_with_other_content_is_still_written() {
        let (apply, _dir) = daemon_apply(0).await;
        seed_local(&apply.ns, HELD, "old text", 1).await;

        apply
            .apply(upsert(HELD, 3, "new text", "2099-01-01T00:00:00Z", 9))
            .await
            .unwrap();

        let after = apply.ns.get_node(HELD).await.unwrap().unwrap();
        assert_eq!(after.content, "new text");
        assert_eq!(after.version, 2);
    }

    // ---- a property the cloud row dropped leaves the device that held it ----

    const DROP: &str = "00000000-0000-4000-8000-000000d00001";

    async fn seed_task(ns: &Arc<NodeService>, props: serde_json::Value) -> Node {
        ns.create_node(Node::new_with_id(
            DROP.into(),
            "task".into(),
            "a task".into(),
            props,
        ))
        .await
        .unwrap();
        ns.get_node(DROP).await.unwrap().unwrap()
    }

    fn cloud_task(local: &Node, props: serde_json::Value) -> Node {
        Node {
            content: "a task, edited elsewhere".into(),
            version: local.version + 1,
            modified_at: ts("2099-01-01T00:00:00Z"),
            properties: props,
            ..local.clone()
        }
    }

    fn task_bucket(node: &Node) -> serde_json::Map<String, serde_json::Value> {
        node.properties
            .get("task")
            .and_then(|b| b.as_object())
            .cloned()
            .unwrap_or_default()
    }

    async fn apply_one(ns: &Arc<NodeService>, cloud: &Node, batched: bool) {
        if batched {
            let pe = Arc::new(Mutex::new(PendingEdges::default()));
            let oc: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let page = vec![RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": cloud.id,
                        "node_type": cloud.node_type,
                        "properties": cloud.properties,
                        "content": cloud.content,
                        "version": cloud.version,
                        "modified_at": cloud.modified_at.to_rfc3339(),
                        "sync_seq": 7,
                    }))
                    .unwrap(),
                ),
            }];
            let out = apply_node_upserts_batched(ns, &pe, &oc, &page).await;
            assert!(!out.halted);
        } else {
            let applied = apply_node_upsert(ns, &cloud.id, cloud, cloud.version, None)
                .await
                .unwrap();
            assert!(matches!(applied, UpsertApplied::Written(_)), "{applied:?}");
        }
    }

    async fn a_dropped_property_is_removed(batched: bool) {
        let (ns, _dir) = test_ns().await;
        let local = seed_task(
            &ns,
            serde_json::json!({"status": "in_progress", "priority": "high"}),
        )
        .await;
        assert!(task_bucket(&local).contains_key("priority"));
        let cloud = cloud_task(&local, serde_json::json!({"task": {"status": "done"}}));
        apply_one(&ns, &cloud, batched).await;
        let after = ns.get_node(DROP).await.unwrap().unwrap();
        assert_eq!(after.content, "a task, edited elsewhere");
        let bucket = task_bucket(&after);
        assert_eq!(bucket.get("status"), Some(&serde_json::json!("done")));
        assert!(
            !bucket.contains_key("priority"),
            "the property the cloud row dropped is still here: {bucket:?}"
        );
    }

    #[tokio::test]
    async fn the_batched_pull_removes_a_property_the_cloud_row_dropped() {
        a_dropped_property_is_removed(true).await;
    }

    #[tokio::test]
    async fn the_single_row_pull_removes_a_property_the_cloud_row_dropped() {
        a_dropped_property_is_removed(false).await;
    }

    async fn a_held_property_is_kept(batched: bool) {
        let (ns, _dir) = test_ns().await;
        let local = seed_task(
            &ns,
            serde_json::json!({"status": "in_progress", "priority": "high"}),
        )
        .await;
        // The cloud row holds both keys (one changed).
        let cloud = cloud_task(
            &local,
            serde_json::json!({"task": {"status": "done", "priority": "high"}}),
        );
        apply_one(&ns, &cloud, batched).await;
        let bucket = task_bucket(&ns.get_node(DROP).await.unwrap().unwrap());
        assert_eq!(bucket.get("status"), Some(&serde_json::json!("done")));
        assert_eq!(bucket.get("priority"), Some(&serde_json::json!("high")));
    }

    #[tokio::test]
    async fn the_batched_pull_keeps_properties_the_cloud_row_holds() {
        a_held_property_is_kept(true).await;
    }

    #[tokio::test]
    async fn the_single_row_pull_keeps_properties_the_cloud_row_holds() {
        a_held_property_is_kept(false).await;
    }

    /// The removal is a Sync-tagged write, so the push side sees nothing to send back, and
    /// the node afterwards fingerprints equal to the cloud row.
    async fn a_removal_is_not_pushed_back(batched: bool) {
        let (ns, _dir) = test_ns().await;
        let local = seed_task(
            &ns,
            serde_json::json!({"status": "in_progress", "priority": "high"}),
        )
        .await;
        let mut events = ns.subscribe_to_events();
        let cloud = cloud_task(&local, serde_json::json!({"task": {"status": "done"}}));
        apply_one(&ns, &cloud, batched).await;
        let mut seen = 0;
        while let Ok(envelope) = events.try_recv() {
            seen += 1;
            assert!(
                nodespace_sync::echo::EchoGuard::is_own_event(
                    envelope.metadata.source_client_id.as_deref()
                ),
                "an event of the pulled write is not tagged as Sync's own"
            );
        }
        assert!(seen > 0, "the pull wrote nothing");
        let after = ns.get_node(DROP).await.unwrap().unwrap();
        assert!(!task_bucket(&after).contains_key("priority"));
        assert!(
            holds_cloud_content(&after, &cloud),
            "the row still differs from the cloud row, so a sweep would push it back"
        );
    }

    #[tokio::test]
    async fn the_batched_removal_is_tagged_and_converged() {
        a_removal_is_not_pushed_back(true).await;
    }

    #[tokio::test]
    async fn the_single_row_removal_is_tagged_and_converged() {
        a_removal_is_not_pushed_back(false).await;
    }

    fn node_of(node_type: &str, props: serde_json::Value) -> Node {
        Node::new_with_id(DROP.into(), node_type.into(), "x".into(), props)
    }

    #[test]
    fn dropped_keys_skip_bookkeeping_state_and_what_the_cloud_holds_elsewhere() {
        // `_`-prefixed keys and Sync's own state field are never the cloud's to remove.
        let local = node_of(
            "collection",
            serde_json::json!({
                "_seed": {"config_version": "a"},
                "collection": {"owner_person_id": "p1", "note": "n", "moved": 1},
                "other": {"label": "l"}
            }),
        );
        // `moved` is held by the cloud in another bucket: unsetting it would delete that value.
        let cloud = serde_json::json!({"collection": {}, "other": {"moved": 2}});
        let keys = keys_dropped_by_cloud_row(&local, "collection", &cloud, true);
        assert_eq!(keys, vec!["label".to_string(), "note".to_string()]);
    }

    #[test]
    fn nothing_is_dropped_from_a_schema_or_by_a_cloud_row_without_properties() {
        let schema = node_of("schema", serde_json::json!({"fields": {"a": 1}}));
        assert!(
            keys_dropped_by_cloud_row(&schema, "schema", &serde_json::json!({}), true).is_empty()
        );
        let task = node_of("task", serde_json::json!({"task": {"status": "open"}}));
        assert!(
            keys_dropped_by_cloud_row(&task, "task", &serde_json::Value::Null, true).is_empty()
        );
    }

    // ---- the removal is journaled first, and fails closed ----

    fn cloud_task_ahead(local: &Node, by: i64, props: serde_json::Value) -> Node {
        Node {
            version: local.version + by,
            ..cloud_task(local, props)
        }
    }

    /// A property added here and not pushed is journaled before a newer cloud row removes it.
    async fn an_unpushed_property_is_journaled_then_removed(batched: bool, ahead_by: i64) {
        let (ns, dir) = test_ns().await;
        let local = seed_task(
            &ns,
            serde_json::json!({"status": "in_progress", "priority": "high"}),
        )
        .await;
        let journal = fresh_journal(&dir);
        let cloud = cloud_task_ahead(
            &local,
            ahead_by,
            serde_json::json!({"task": {"status": "done"}}),
        );
        with_task_journal(journal.clone(), apply_one(&ns, &cloud, batched)).await;
        let after = ns.get_node(DROP).await.unwrap().unwrap();
        assert!(!task_bucket(&after).contains_key("priority"));
        let held = journal.read_all();
        assert_eq!(held.len(), 1, "{held:?}");
        assert_eq!(held[0].node_id, DROP);
        assert_eq!(
            held[0].losing_properties.as_ref().unwrap()["task"]["priority"],
            "high",
            "the removed value is in the journal"
        );
    }

    #[tokio::test]
    async fn the_batched_pull_journals_an_unpushed_property_before_removing_it() {
        an_unpushed_property_is_journaled_then_removed(true, 1).await;
    }

    #[tokio::test]
    async fn the_single_row_pull_journals_an_unpushed_property_before_removing_it() {
        an_unpushed_property_is_journaled_then_removed(false, 1).await;
    }

    #[tokio::test]
    async fn the_batched_pull_journals_a_removal_by_a_row_several_versions_ahead() {
        an_unpushed_property_is_journaled_then_removed(true, 5).await;
    }

    #[tokio::test]
    async fn the_single_row_pull_journals_a_removal_by_a_row_several_versions_ahead() {
        an_unpushed_property_is_journaled_then_removed(false, 5).await;
    }

    /// A journal that cannot take the record: the property stays, the rest of the row lands.
    async fn a_journal_failure_leaves_the_property_in_place(batched: bool) {
        let (ns, dir) = test_ns().await;
        let local = seed_task(
            &ns,
            serde_json::json!({"status": "in_progress", "priority": "high"}),
        )
        .await;
        let cloud = cloud_task(&local, serde_json::json!({"task": {"status": "done"}}));
        with_task_journal(broken_journal(dir.path()), apply_one(&ns, &cloud, batched)).await;
        let after = ns.get_node(DROP).await.unwrap().unwrap();
        let bucket = task_bucket(&after);
        assert_eq!(bucket.get("status"), Some(&serde_json::json!("done")));
        assert_eq!(bucket.get("priority"), Some(&serde_json::json!("high")));
    }

    #[tokio::test]
    async fn the_batched_pull_keeps_the_property_when_the_journal_cannot_take_it() {
        a_journal_failure_leaves_the_property_in_place(true).await;
    }

    #[tokio::test]
    async fn the_single_row_pull_keeps_the_property_when_the_journal_cannot_take_it() {
        a_journal_failure_leaves_the_property_in_place(false).await;
    }

    /// A row still exactly as last synced has nothing of the person's to lose: removed, no record.
    #[tokio::test]
    async fn a_row_held_as_synced_loses_its_property_without_a_journal_record() {
        let (ns, dir) = test_ns().await;
        let local = seed_task(
            &ns,
            serde_json::json!({"status": "in_progress", "priority": "high"}),
        )
        .await;
        let base = base_of(&nodespace_sync::merge::fingerprint_of_node(&local), 1);
        let journal = fresh_journal(&dir);
        let cloud = cloud_task(&local, serde_json::json!({"task": {"status": "done"}}));
        with_task_journal(journal.clone(), async {
            apply_node_upsert(&ns, DROP, &cloud, cloud.version, Some(&base))
                .await
                .unwrap()
        })
        .await;
        let after = ns.get_node(DROP).await.unwrap().unwrap();
        assert!(!task_bucket(&after).contains_key("priority"));
        assert!(journal.read_all().is_empty());
    }

    // ---- localOnly fields of a non-core type, and the chain ----

    async fn local_only_type(ns: &Arc<NodeService>, ty: &str) {
        nodespace_core::schema::handle_create_schema(
            ns,
            serde_json::json!({
                "name": ty,
                "fields": [
                    { "name": "note", "type": "text" },
                    { "name": "scratch", "type": "text", "localOnly": true }
                ]
            }),
        )
        .await
        .unwrap();
    }

    async fn a_device_only_field_of_a_user_type_stays(batched: bool, ty: &str) {
        let (ns, _dir) = test_ns().await;
        local_only_type(&ns, ty).await;
        nodespace_sync::local_only::remember_chain(ty, None);
        let id = "00000000-0000-4000-8000-000000d00002";
        ns.create_node(Node::new_with_id(
            id.into(),
            ty.into(),
            "x".into(),
            serde_json::json!({ ty: { "note": "n", "scratch": "/home/me/key" } }),
        ))
        .await
        .unwrap();
        let local = ns.get_node(id).await.unwrap().unwrap();
        let cloud = Node {
            content: "x, edited elsewhere".into(),
            version: local.version + 1,
            modified_at: ts("2099-01-01T00:00:00Z"),
            properties: serde_json::json!({ ty: {} }),
            ..local.clone()
        };
        apply_one(&ns, &cloud, batched).await;
        let after = ns.get_node(id).await.unwrap().unwrap();
        assert_eq!(after.content, "x, edited elsewhere");
        let bucket = after.properties[ty].as_object().unwrap().clone();
        assert!(
            !bucket.contains_key("note"),
            "the dropped synced field is removed: {bucket:?}"
        );
        assert_eq!(
            bucket.get("scratch"),
            Some(&serde_json::json!("/home/me/key")),
            "the device-only value is kept"
        );
        nodespace_sync::local_only::remember_chain(ty, None);
    }

    #[tokio::test]
    async fn the_batched_pull_keeps_a_device_only_field_of_a_user_type() {
        a_device_only_field_of_a_user_type_stays(true, "ltype-batched").await;
    }

    #[tokio::test]
    async fn the_single_row_pull_keeps_a_device_only_field_of_a_user_type() {
        a_device_only_field_of_a_user_type_stays(false, "ltype-single").await;
    }

    #[test]
    fn nothing_is_dropped_while_a_types_local_only_chain_is_unresolved() {
        let ty = "ltype-unresolved";
        let local = Node::new_with_id(
            DROP.into(),
            ty.into(),
            "x".into(),
            serde_json::json!({ ty: { "note": "n", "scratch": "/home/me/key" } }),
        );
        let cloud = serde_json::json!({ ty: {} });
        nodespace_sync::local_only::remember_chain(ty, None);
        // The local type's chain is not known to the row builders.
        assert!(keys_dropped_by_cloud_row(&local, ty, &cloud, true).is_empty());
        // The chain is known locally but the cloud type's did not resolve.
        nodespace_sync::local_only::remember_chain(
            ty,
            Some(nodespace_sync::local_only::resolved_chain(
                &[],
                &HashMap::new(),
                vec![ty.to_string()],
            )),
        );
        assert!(keys_dropped_by_cloud_row(&local, ty, &cloud, false).is_empty());
        // Resolved on both sides: the keys go.
        assert_eq!(
            keys_dropped_by_cloud_row(&local, ty, &cloud, true),
            vec!["note".to_string(), "scratch".to_string()]
        );
        nodespace_sync::local_only::remember_chain(ty, None);
    }

    /// Core removes a bare name from every bucket, so a key the push strips in one bucket
    /// (a dead person `auth_status`, `bound`) is a reason to leave the same name alone in
    /// another bucket, or the removal would take the device-only value with it.
    #[test]
    fn a_name_the_push_strips_in_another_bucket_is_not_removed() {
        let local = node_of(
            "person",
            serde_json::json!({
                "person": { "auth_status": "bound", "first_name": "Ada" },
                "other": { "auth_status": "x" }
            }),
        );
        let cloud = serde_json::json!({ "person": {}, "other": {} });
        assert_eq!(
            keys_dropped_by_cloud_row(&local, "person", &cloud, true),
            vec!["first_name".to_string()]
        );
    }

    // ---- exclusions at the apply level ----

    /// `_` keys (`_declares`, `_seed`) are bookkeeping: a pull never removes them, and a
    /// seeded root (written through the batched update) loses only its dropped property.
    #[tokio::test]
    async fn a_seeded_root_loses_a_dropped_property_and_keeps_its_bookkeeping() {
        let (ns, _dir) = test_ns().await;
        let local = seed_task(
            &ns,
            serde_json::json!({
                "status": "in_progress",
                "priority": "high",
                "_seed": {"config_version": "mine"},
                "_declares": {"fields": []}
            }),
        )
        .await;
        let cloud = cloud_task(&local, serde_json::json!({"task": {"status": "done"}}));
        apply_one(&ns, &cloud, false).await;
        let after = ns.get_node(DROP).await.unwrap().unwrap();
        assert!(!task_bucket(&after).contains_key("priority"));
        assert_eq!(after.properties["_seed"]["config_version"], "mine");
    }

    /// The settings node and the state it holds (`sync_enabled`, `auth_status`,
    /// `bound_tenant_*`, `db_stamp`, `db_generation`) never lose a key to a pull. The apply
    /// paths skip the node before this point (`a_batched_replay_skips_the_settings_node_and_applies_the_rest`
    /// and its single-row twin), and the removal names nothing for it either.
    #[test]
    fn nothing_is_dropped_from_the_settings_node() {
        let mut local = node_of(
            "database-settings",
            serde_json::json!({ "database-settings": {
                "sync_enabled": true, "auth_status": "bound", "bound_tenant_schema": "t",
                "bound_tenant_collection": "c", "db_stamp": "s", "db_generation": 2 } }),
        );
        local.id = nodespace_sync::device_local::SETTINGS_NODE_ID.to_string();
        let cloud = serde_json::json!({ "database-settings": {} });
        assert!(keys_dropped_by_cloud_row(&local, &local.node_type, &cloud, true).is_empty());
    }
}
