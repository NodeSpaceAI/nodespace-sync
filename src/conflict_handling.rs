//! What the push paths do once a write has lost (ADR-026 as amended, ADR-068 §6,
//! ADR-096 §7): record the loser in the local conflict journal, tell the app, and
//! bring the local database into line with the cloud.
//!
//! The push consumer and the connect-heal sweep live in different crates from the
//! thing that can rewrite a local node (`NodeService`), so the local half is a trait
//! the daemon implements ([`LocalResolver`]). Order is deliberate and loss-averse:
//! the journal write comes FIRST, so a person's edit is on disk before anything
//! overwrites or deletes the local node.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::conflict_journal::{ConflictJournal, SupersededEdit};

/// A boxed, sendable future (the trait is used as `dyn`).
pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A local node a drop is about to destroy, read BEFORE the delete so each one can
/// be journaled (a subtree drop must not lose descendants unrecorded).
#[derive(Debug, Clone)]
pub struct LostNode {
    pub id: String,
    pub content: String,
    pub properties: Value,
    pub modified_at: DateTime<Utc>,
    /// The local version the snapshot was read at. A journaled node counts as
    /// recorded only while it is still at this version: an edit bumps it.
    pub version: i64,
    /// When the node was created. A node deleted and created again under the same id
    /// restarts at the same version, so only this tells it from the one journaled.
    /// `None` when the implementation cannot say (then only the version is compared).
    pub created_at: Option<DateTime<Utc>>,
}

/// What a subtree drop has put on disk: node id -> the version it was journaled at.
/// [`LocalResolver::drop_local`] may delete only nodes that carry data AND appear
/// here at their current version.
pub type Journaled = HashMap<String, i64>;

/// When each journaled node was created (node id -> `created_at`), taken with the
/// [`Journaled`] versions. A node without a stamp is compared by version alone.
pub type JournaledCreated = HashMap<String, DateTime<Utc>>;

/// The most enumerate-and-journal passes a drop makes before it gives up and keeps
/// the subtree (it is being typed into continuously; the next sweep retries).
pub const MAX_JOURNAL_PASSES: usize = 8;

/// Most nodes whose first RLS refusal is remembered. Past it the oldest is forgotten,
/// which only makes that node's next refusal a first one again (the safe direction).
pub const RLS_REPEAT_MAX_TRACKED: usize = 4096;

/// How long a first RLS refusal of a node INSERT must have stood before a second one
/// may drop the node. Matches the 5 minute membership poll, so access that an
/// admin has just granted has had one full poll to propagate.
pub const RLS_REPEAT_MIN_GAP: Duration = Duration::from_secs(5 * 60);

/// How long a drop waits for the per-node lock of an earlier resolve of the same node
/// before giving up with [`Resolution::LocalFailed`] (the next event or sweep retries):
/// a holder that hangs must not stall the live push of that node forever. Far above any
/// real drop.
pub const DROP_LOCK_TIMEOUT: Duration = Duration::from_secs(60);

/// Remembers when each node's INSERT was first refused, so a drop needs a refusal
/// that repeats at least `min_gap` later (membership lag and a child inserted ahead
/// of its collection are transient). Cleared when the node's push succeeds.
struct RlsRepeatGuard {
    first_refused: Mutex<HashMap<String, Instant>>,
    min_gap: Duration,
    max_tracked: usize,
}

/// The local half of a resolved conflict, implemented by the daemon.
pub trait LocalResolver: Send + Sync {
    /// Is the signed-in identity still an active member of the workspace? A removed
    /// or suspended identity can no longer read the cloud rows the other operations
    /// would copy down, so every resolution short-circuits when this is `false`
    /// (removal wipes the device through its own path). An unanswerable check
    /// (outage) must report `true`: an outage is not a removal.
    fn identity_active(&self) -> BoxFut<'_, bool>;

    /// Replace the local node with the cloud's current version of it. `Ok(false)`
    /// means there was nothing readable to replace it with.
    ///
    /// `at_version` is the local version of the snapshot that was journaled. If the
    /// local node has since moved past it (the person kept typing), it holds an edit
    /// the journal does not, so the implementation must leave it alone (`Ok(false)`):
    /// the next event or sweep re-decides from the current state.
    fn replace_with_cloud<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
    ) -> BoxFut<'a, Result<bool>>;

    /// Drop the local node (and its subtree) exactly like a lost-access subtree.
    /// `Ok(false)` means nothing was there.
    /// Every local node a [`Self::drop_local`] of `node_id` would delete, EXCLUDING
    /// `node_id` itself, parents before children, limited to nodes that carry content
    /// or properties. An error means the subtree cannot be enumerated and the drop
    /// must not happen.
    fn drop_preview<'a>(&'a self, node_id: &'a str) -> BoxFut<'a, Result<Vec<LostNode>>>;

    /// `at_version` has the same meaning as for [`Self::replace_with_cloud`].
    ///
    /// `journaled` is exactly what has been recorded for the subtree. A node that
    /// carries data and is missing from it, or is there at an older version (it was
    /// created or edited after the last enumeration), is NOT on disk: the
    /// implementation must re-check each node immediately before deleting it and,
    /// on finding one, keep it and everything not yet deleted (`Ok(false)`).
    /// `created` holds the creation time each stamped node had when it was journaled:
    /// a node with the journaled id and version but another creation time is a
    /// different node (deleted and created again) and counts as not journaled.
    fn drop_local<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
        journaled: &'a Journaled,
        created: &'a JournaledCreated,
    ) -> BoxFut<'a, Result<bool>>;

    /// [`Self::drop_local`] that also says which nodes it ACTUALLY deleted (on every
    /// outcome, a held drop included): only those had their journal record become the
    /// only copy. `None` means the implementation cannot say, and then no protection is
    /// lifted afterwards. The default delegates to [`Self::drop_local`] and says nothing.
    fn drop_local_reporting<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
        journaled: &'a Journaled,
        created: &'a JournaledCreated,
    ) -> BoxFut<'a, Result<(bool, Option<Vec<String>>)>> {
        Box::pin(async move {
            Ok((
                self.drop_local(node_id, at_version, journaled, created)
                    .await?,
                None,
            ))
        })
    }

    /// When the node `node_id` was created, as the drop snapshot at `at_version` saw
    /// it, so [`Self::drop_local`] can tell the root from one deleted and created again
    /// under the same id (its version restarts). `Ok(None)` when it cannot say (absent,
    /// already past `at_version`, or an implementation without creation times): the
    /// root is then guarded by version alone.
    fn root_created_at<'a>(
        &'a self,
        _node_id: &'a str,
        _at_version: Option<i64>,
    ) -> BoxFut<'a, Result<Option<DateTime<Utc>>>> {
        Box::pin(async { Ok(None) })
    }

    /// Is the node `node_id` on disk at all? A drop of a node that is gone has nothing
    /// to delete and nothing to protect. The default says yes (the conservative answer:
    /// the full journal-and-protect path runs).
    fn root_exists<'a>(&'a self, _node_id: &'a str) -> BoxFut<'a, Result<bool>> {
        Box::pin(async { Ok(true) })
    }

    /// Which of `journaled` (and `node_id`) are still on disk as the very node that was
    /// recorded: present, and created at the time `created` holds for it. A node
    /// without a stamp is never reported. The default reports none, which keeps every
    /// record protected.
    fn still_present<'a>(
        &'a self,
        _node_id: &'a str,
        _journaled: &'a Journaled,
        _created: &'a JournaledCreated,
    ) -> BoxFut<'a, Vec<String>> {
        Box::pin(async { Vec::new() })
    }
}

/// What happens to the local node after the loser is journaled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalAction {
    /// The cloud version replaces the local node (`occ`, and an `rls` UPDATE/DELETE).
    ReplaceWithCloud,
    /// The local node and its subtree are dropped (an `rls` INSERT whose refusal
    /// has repeated).
    DropLocal,
}

/// What [`ConflictHandling::resolve`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    /// Journaled and the local action was attempted.
    Resolved,
    /// The identity is no longer an active member: nothing was journaled and the
    /// local node was left untouched.
    SkippedInactiveIdentity,
    /// The loser could not be written to the journal, so the local node was left
    /// untouched (never destroy an edit that is not on disk). A later event or sweep
    /// retries.
    JournalFailed,
    /// Journaled, but the local action returned an error (for instance the cloud row
    /// could not be fetched): the local node was left as it was and the caller should
    /// try again.
    LocalFailed,
}

impl Resolution {
    /// Nothing more is owed by a caller that wants the action to happen: false when
    /// the journal or the local action failed and asking again can still succeed.
    pub fn is_settled(self) -> bool {
        !matches!(self, Resolution::JournalFailed | Resolution::LocalFailed)
    }
}

/// Journal + local resolver, shared by the live push consumer and the sweep.
#[derive(Clone)]
pub struct ConflictHandling {
    journal: Arc<ConflictJournal>,
    local: Arc<dyn LocalResolver>,
    repeat: Arc<RlsRepeatGuard>,
    /// One lock per node id being dropped: two resolves of the same `drop:{id}` group
    /// (the live push and the sweep) must not interleave, or one could lift the
    /// protection of a note the other has just deleted.
    drop_locks: Arc<std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>>,
}

impl ConflictHandling {
    pub fn new(journal: Arc<ConflictJournal>, local: Arc<dyn LocalResolver>) -> Self {
        Self {
            journal,
            local,
            repeat: Arc::new(RlsRepeatGuard {
                first_refused: Mutex::new(HashMap::new()),
                min_gap: RLS_REPEAT_MIN_GAP,
                max_tracked: RLS_REPEAT_MAX_TRACKED,
            }),
            drop_locks: Default::default(),
        }
    }

    /// Same, with a different minimum gap between the first and the confirming
    /// refusal (tests).
    pub fn with_repeat_gap(mut self, min_gap: Duration) -> Self {
        self.repeat = Arc::new(RlsRepeatGuard {
            first_refused: Mutex::new(HashMap::new()),
            min_gap,
            max_tracked: self.repeat.max_tracked,
        });
        self
    }

    /// Same, remembering at most `max_tracked` first refusals (tests).
    pub fn with_repeat_capacity(mut self, max_tracked: usize) -> Self {
        self.repeat = Arc::new(RlsRepeatGuard {
            first_refused: Mutex::new(HashMap::new()),
            min_gap: self.repeat.min_gap,
            max_tracked,
        });
        self
    }

    /// Record an RLS refusal of `node_id`'s INSERT and say whether the node may now
    /// be dropped: only when an EARLIER refusal of the same node stands at least the
    /// minimum gap in the past. The first refusal (and any that follow it too
    /// closely, e.g. two sweeps back to back) answers `false`.
    pub async fn rls_insert_may_drop(&self, node_id: &str) -> bool {
        let mut seen = self.repeat.first_refused.lock().await;
        match seen.get(node_id) {
            Some(first) => first.elapsed() >= self.repeat.min_gap,
            None => {
                // Bounded: a node that stops being refused and is never pushed
                // successfully would otherwise stay here for the process lifetime.
                // Forgetting the OLDEST only turns its next refusal into a first one.
                while seen.len() >= self.repeat.max_tracked.max(1) {
                    let Some(oldest) = seen
                        .iter()
                        .min_by_key(|(_, at)| **at)
                        .map(|(id, _)| id.clone())
                    else {
                        break;
                    };
                    seen.remove(&oldest);
                }
                seen.insert(node_id.to_string(), Instant::now());
                false
            }
        }
    }

    /// The node's push succeeded: forget any earlier refusal, so a refusal weeks
    /// later does not count as the confirming one.
    pub async fn rls_insert_cleared(&self, node_id: &str) {
        self.repeat.first_refused.lock().await.remove(node_id);
    }

    /// The journal this handling writes to.
    pub fn journal(&self) -> &Arc<ConflictJournal> {
        &self.journal
    }

    /// Record `edit` as superseded, notify, then apply `action` to the local node.
    ///
    /// A failing journal append or local action is logged and never propagated: it
    /// must not wedge the push loop (the next event or sweep retries the node).
    pub async fn resolve(&self, edit: SupersededEdit, action: LocalAction) -> Resolution {
        self.resolve_at(edit, action, None).await
    }

    /// Replace the local node with the cloud's version of it when this device edited
    /// nothing the cloud lacks (the content merge found the local content equal to the
    /// last synced one): nothing is journaled because nothing is lost. `at_version` has
    /// the meaning it has for [`LocalResolver::replace_with_cloud`]. `false` when the
    /// identity is no longer active or there was nothing to replace it with.
    pub async fn adopt_cloud(&self, node_id: &str, at_version: Option<i64>) -> bool {
        if !self.local.identity_active().await {
            debug!(
                node_id,
                "conflict handling: identity is not an active member — leaving the local node alone"
            );
            return false;
        }
        match self.local.replace_with_cloud(node_id, at_version).await {
            Ok(replaced) => replaced,
            Err(e) => {
                warn!(node_id, error = %e, "conflict handling: adopting the cloud version failed — the next event or sweep retries");
                false
            }
        }
    }

    /// [`Self::resolve`] for a loser read from a local snapshot at `at_version`; see
    /// [`LocalResolver::replace_with_cloud`] for what the version guards.
    pub async fn resolve_at(
        &self,
        edit: SupersededEdit,
        action: LocalAction,
        at_version: Option<i64>,
    ) -> Resolution {
        self.resolve_at_stamped(edit, action, at_version, None)
            .await
    }

    /// [`Self::resolve_at`] for a snapshot whose node creation time was read together
    /// with the text in `edit`. A drop compares it with the node's creation time now: a
    /// node deleted and created again since the snapshot (its version restarts, so
    /// `at_version` does not show it) is left alone. `None` when the caller's snapshot
    /// has no creation time; the resolver then reads it when the drop starts.
    pub async fn resolve_at_stamped(
        &self,
        edit: SupersededEdit,
        action: LocalAction,
        at_version: Option<i64>,
        snapshot_created: Option<DateTime<Utc>>,
    ) -> Resolution {
        // Drops of one node run one at a time (see `drop_locks`).
        let _drop_guard = if action == LocalAction::DropLocal {
            let lock = {
                let mut locks = self.drop_locks.lock().unwrap_or_else(|p| p.into_inner());
                // Forget locks nobody holds or waits on, so the map stays small.
                locks.retain(|_, l| Arc::strong_count(l) > 1);
                locks.entry(edit.node_id.clone()).or_default().clone()
            };
            match tokio::time::timeout(DROP_LOCK_TIMEOUT, lock.lock_owned()).await {
                Ok(guard) => Some(guard),
                Err(_) => {
                    warn!(node_id = %edit.node_id, "conflict handling: an earlier resolve of this node still holds it — the next event or sweep retries");
                    return Resolution::LocalFailed;
                }
            }
        } else {
            None
        };
        self.resolve_inner(edit, action, at_version, snapshot_created)
            .await
    }

    async fn resolve_inner(
        &self,
        edit: SupersededEdit,
        action: LocalAction,
        at_version: Option<i64>,
        snapshot_created: Option<DateTime<Utc>>,
    ) -> Resolution {
        if !self.local.identity_active().await {
            debug!(
                node_id = %edit.node_id,
                cause = edit.cause.as_str(),
                "conflict handling: identity is not an active member — leaving the local node alone"
            );
            return Resolution::SkippedInactiveIdentity;
        }
        let node_id = edit.node_id.clone();
        // A drop deletes the whole subtree, and journaling costs an fsync per record,
        // so the subtree can change while it is being recorded (a child typed under
        // the dropped root). Enumerate, journal what is not yet on disk at its
        // current version, and enumerate again until a pass finds nothing new: that
        // last pass is the verification, taken right before the delete, which then
        // re-checks every node itself. Failing to enumerate, to append, or to settle
        // counts as failing to journal and keeps everything.
        let mut journaled = Journaled::new();
        let mut created = JournaledCreated::new();
        if action == LocalAction::DropLocal {
            // A root that is already gone (an earlier drop finished) has nothing to
            // delete, so nothing is pinned: a protection taken now would never be
            // released. An earlier, unfinished attempt's pin under `drop:{node_id}` is
            // deliberately NOT released here either: that attempt may have deleted
            // descendants whose journal records are now the only copy, and a gone root
            // does not say they are safe to rotate out. Those pins stay bounded: the
            // protected-id cap in the journal evicts the oldest group (#831). The edit is still journaled unless the journal already holds
            // this very text for this node, because when a person deleted the node the
            // record is the only copy. Nothing is dropped from here, so a node created
            // again after this check is never touched.
            if matches!(self.local.root_exists(&node_id).await, Ok(false)) {
                let held = self.journal.read_all().iter().any(|e| {
                    e.node_id == edit.node_id
                        && e.losing_content == edit.losing_content
                        && e.losing_properties == edit.losing_properties
                });
                if !held && self.journal.record(&edit).is_err() {
                    return Resolution::JournalFailed;
                }
                debug!(node_id = %node_id, "conflict handling: the node to drop is already gone");
                return Resolution::Resolved;
            }
            // The root's creation time, taken before anything is journaled or deleted:
            // a root deleted and created again mid-cascade is a different note whose
            // text no journal entry holds, and only this tells it from the one recorded.
            match self.local.root_created_at(&edit.node_id, at_version).await {
                // The caller read the text it journals together with its creation
                // time: a root that is not that node any more was deleted and created
                // again since, and its text is in no snapshot.
                Ok(Some(now)) if snapshot_created.is_some_and(|at| at != now) => {
                    warn!(node_id = %edit.node_id, "conflict handling: the node was created again since the snapshot — leaving it");
                    return Resolution::JournalFailed;
                }
                Ok(Some(at)) => {
                    created.insert(edit.node_id.clone(), snapshot_created.unwrap_or(at));
                }
                Ok(None) => {
                    if let Some(at) = snapshot_created {
                        created.insert(edit.node_id.clone(), at);
                    }
                }
                Err(e) => {
                    warn!(node_id = %edit.node_id, error = %e, "conflict handling: cannot read the node to drop — leaving it");
                    return Resolution::JournalFailed;
                }
            }
            let mut settled = false;
            let mut root_recorded = false;
            for _ in 0..MAX_JOURNAL_PASSES {
                let nodes = match self.local.drop_preview(&edit.node_id).await {
                    Ok(nodes) => nodes,
                    Err(e) => {
                        warn!(node_id = %edit.node_id, error = %e, "conflict handling: cannot enumerate the subtree to drop — leaving it");
                        return Resolution::JournalFailed;
                    }
                };
                // Journal first: the edit is durable before the local node changes,
                // and a failed write (root or any descendant) stops the destructive
                // half.
                if !root_recorded {
                    if self.journal.record(&edit).is_err() {
                        return Resolution::JournalFailed;
                    }
                    root_recorded = true;
                }
                let mut found_new = false;
                for n in nodes {
                    // Same id and version is the same node only if it was also created
                    // at the same time: a delete-and-create restarts the version.
                    if journaled.get(&n.id) == Some(&n.version)
                        && created.get(&n.id) == n.created_at.as_ref()
                    {
                        continue;
                    }
                    let (id, version, created_at) = (n.id.clone(), n.version, n.created_at);
                    let child = SupersededEdit::new(n.id, edit.cause).losing(
                        Some(n.content),
                        Some(n.properties),
                        Some(n.modified_at),
                    );
                    if self.journal.record(&child).is_err() {
                        return Resolution::JournalFailed;
                    }
                    match created_at {
                        Some(at) => created.insert(id.clone(), at),
                        None => created.remove(&id),
                    };
                    journaled.insert(id, version);
                    found_new = true;
                }
                if !found_new {
                    settled = true;
                    break;
                }
            }
            if !settled {
                warn!(node_id = %edit.node_id, "conflict handling: the subtree kept changing while it was journaled — leaving it");
                return Resolution::JournalFailed;
            }
        } else if self.journal.record(&edit).is_err() {
            return Resolution::JournalFailed;
        }
        let drop_group = format!("drop:{node_id}");
        // What an earlier, unfinished attempt of this drop already holds: those
        // records may be the only copy of notes it deleted, so this attempt can
        // never narrow them.
        let held_before = if action == LocalAction::DropLocal {
            self.journal.protected_in(&drop_group)
        } else {
            Default::default()
        };
        if action == LocalAction::DropLocal {
            // Fail closed: if the protection cannot be made durable, nothing is
            // deleted (the records are about to become the only copy).
            if let Err(e) = self.journal.protect(
                &drop_group,
                journaled.keys().cloned().chain([node_id.clone()]),
            ) {
                warn!(node_id = %node_id, error = %e, "conflict handling: cannot persist the protection of the journaled subtree — leaving it");
                return Resolution::JournalFailed;
            }
        }
        let mut deleted: Option<Vec<String>> = None;
        let outcome = match action {
            LocalAction::ReplaceWithCloud => {
                self.local.replace_with_cloud(&node_id, at_version).await
            }
            LocalAction::DropLocal => {
                match self
                    .local
                    .drop_local_reporting(&node_id, at_version, &journaled, &created)
                    .await
                {
                    Ok((done, ids)) => {
                        deleted = ids;
                        Ok(done)
                    }
                    Err(e) => Err(e),
                }
            }
        };
        // A drop that does not complete may have deleted some of the journaled
        // nodes already, so their records are the only copy until a retry finishes.
        // That protection must exist BEFORE the first delete (rotation can happen
        // between two deletes), so it is taken above and only a completed drop lifts
        // it.
        if action == LocalAction::DropLocal && matches!(outcome, Ok(true)) {
            self.journal.release(&drop_group);
        } else if let (LocalAction::DropLocal, Ok(false), Some(deleted)) =
            (action, &outcome, &deleted)
        {
            // The drop stopped without finishing (a note changed after it was
            // journaled, the root was edited or created again): the next attempt
            // journals afresh and protects afresh. Records of notes that are still on
            // disk as the very node that was recorded are no longer the only copy of
            // anything, so they stop being pinned; only the records of notes this
            // attempt already deleted (and anything an earlier attempt held) stay
            // protected, because those are the only copy.
            // Only notes this attempt did NOT delete may be unpinned (a deleted note's
            // record is the only copy, whatever now stands under its id, even one with
            // the same creation time). The stamp check is a second requirement.
            let mut present = self
                .local
                .still_present(&node_id, &journaled, &created)
                .await;
            present.retain(|id| !held_before.contains(id) && !deleted.contains(id));
            if !present.is_empty() {
                self.journal.unprotect(&drop_group, present);
            }
        }
        match outcome {
            Ok(true) => {}
            Ok(false) => {
                debug!(
                    node_id,
                    ?action,
                    "conflict handling: nothing to change locally"
                )
            }
            Err(e) => {
                warn!(node_id, ?action, error = %e, "conflict handling: local action failed — the next event or sweep retries");
                return Resolution::LocalFailed;
            }
        }
        Resolution::Resolved
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    /// A scripted [`LocalResolver`] that records what it was asked to do.
    pub struct FakeLocal {
        pub active: AtomicBool,
        pub calls: Mutex<Vec<(String, LocalAction)>>,
        pub versions: Mutex<Vec<Option<i64>>>,
        /// What `drop_preview` reports as the subtree.
        pub lost: Mutex<Vec<LostNode>>,
        /// Make `drop_preview` fail (the subtree cannot be enumerated).
        pub preview_fails: AtomicBool,
        /// Scripted answers for successive `drop_preview` calls (a write landing
        /// between two enumerations); once empty, `lost` answers.
        pub previews: Mutex<std::collections::VecDeque<Vec<LostNode>>>,
        /// Make EVERY `drop_preview` answer differ from the last (a subtree that
        /// never settles): each call returns one node whose version is the call number.
        pub never_settles: AtomicBool,
        pub preview_calls: Mutex<usize>,
        /// What `drop_local` answers (a held drop answers `false`).
        pub drop_completes: AtomicBool,
        /// A journal that `drop_local` writes unrelated records into before it
        /// answers (rotation happening in the middle of a drop).
        pub rotate_during_drop: Mutex<Option<Arc<ConflictJournal>>>,
        /// The journaled set each `drop_local` was handed.
        pub dropped_with: Mutex<Vec<Journaled>>,
        /// The creation stamps each `drop_local` was handed.
        pub dropped_created: Mutex<Vec<JournaledCreated>>,
        /// Make `replace_with_cloud` fail (the cloud row could not be fetched).
        pub replace_errors: AtomicBool,
        /// Make `root_exists` answer `false` (the node to drop is already gone).
        pub root_gone: AtomicBool,
        /// Make `root_exists` and `root_created_at` fail (the root cannot be read).
        pub root_read_fails: AtomicBool,
    }

    impl FakeLocal {
        pub fn new(active: bool) -> Arc<Self> {
            Arc::new(Self {
                active: AtomicBool::new(active),
                calls: Mutex::new(Vec::new()),
                versions: Mutex::new(Vec::new()),
                lost: Mutex::new(Vec::new()),
                preview_fails: AtomicBool::new(false),
                previews: Mutex::new(Default::default()),
                never_settles: AtomicBool::new(false),
                preview_calls: Mutex::new(0),
                drop_completes: AtomicBool::new(true),
                rotate_during_drop: Mutex::new(None),
                dropped_with: Mutex::new(Vec::new()),
                dropped_created: Mutex::new(Vec::new()),
                replace_errors: AtomicBool::new(false),
                root_gone: AtomicBool::new(false),
                root_read_fails: AtomicBool::new(false),
            })
        }
        pub fn calls(&self) -> Vec<(String, LocalAction)> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl LocalResolver for FakeLocal {
        fn identity_active(&self) -> BoxFut<'_, bool> {
            Box::pin(async move { self.active.load(Ordering::SeqCst) })
        }
        fn replace_with_cloud<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
        ) -> BoxFut<'a, Result<bool>> {
            Box::pin(async move {
                self.versions.lock().unwrap().push(at_version);
                self.calls
                    .lock()
                    .unwrap()
                    .push((node_id.to_string(), LocalAction::ReplaceWithCloud));
                if self.replace_errors.load(Ordering::SeqCst) {
                    anyhow::bail!("cannot fetch the cloud row");
                }
                Ok(true)
            })
        }
        fn root_exists<'a>(&'a self, _node_id: &'a str) -> BoxFut<'a, Result<bool>> {
            Box::pin(async move {
                if self.root_read_fails.load(Ordering::SeqCst) {
                    anyhow::bail!("cannot read the root");
                }
                Ok(!self.root_gone.load(Ordering::SeqCst))
            })
        }
        fn root_created_at<'a>(
            &'a self,
            _node_id: &'a str,
            _at_version: Option<i64>,
        ) -> BoxFut<'a, Result<Option<DateTime<Utc>>>> {
            Box::pin(async move {
                if self.root_read_fails.load(Ordering::SeqCst) {
                    anyhow::bail!("cannot read the root");
                }
                Ok(None)
            })
        }
        fn drop_preview<'a>(&'a self, _node_id: &'a str) -> BoxFut<'a, Result<Vec<LostNode>>> {
            Box::pin(async move {
                if self.preview_fails.load(Ordering::SeqCst) {
                    anyhow::bail!("cannot enumerate");
                }
                let call = {
                    let mut c = self.preview_calls.lock().unwrap();
                    *c += 1;
                    *c
                };
                if self.never_settles.load(Ordering::SeqCst) {
                    return Ok(vec![LostNode {
                        id: "restless".into(),
                        content: "x".into(),
                        properties: serde_json::json!({}),
                        modified_at: Utc::now(),
                        version: call as i64,
                        created_at: None,
                    }]);
                }
                if let Some(next) = self.previews.lock().unwrap().pop_front() {
                    return Ok(next);
                }
                Ok(self.lost.lock().unwrap().clone())
            })
        }
        fn drop_local<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> BoxFut<'a, Result<bool>> {
            Box::pin(async move {
                self.versions.lock().unwrap().push(at_version);
                self.dropped_with.lock().unwrap().push(journaled.clone());
                self.dropped_created.lock().unwrap().push(created.clone());
                if let Some(j) = self.rotate_during_drop.lock().unwrap().clone() {
                    for i in 0..5 {
                        j.record(&SupersededEdit::new(
                            format!("mid{i}"),
                            crate::conflict_journal::ConflictCause::Occ,
                        ))
                        .unwrap();
                    }
                }
                self.calls
                    .lock()
                    .unwrap()
                    .push((node_id.to_string(), LocalAction::DropLocal));
                Ok(self.drop_completes.load(Ordering::SeqCst))
            })
        }
    }

    /// A handling over a temp journal and a [`FakeLocal`] with a ZERO repeat gap (so a
    /// second refusal confirms at once); the returned `TempDir` must outlive it.
    pub fn handling(active: bool) -> (ConflictHandling, Arc<FakeLocal>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let journal = Arc::new(ConflictJournal::for_user(
            dir.path(),
            "u",
            crate::conflict_journal::notice_channel(),
        ));
        let local = FakeLocal::new(active);
        (
            ConflictHandling::new(journal, local.clone()).with_repeat_gap(Duration::ZERO),
            local,
            dir,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::handling;
    use super::*;
    use crate::conflict_journal::ConflictCause;

    #[tokio::test]
    async fn journals_then_runs_the_local_action() {
        let (h, local, _dir) = handling(true);
        let r = h
            .resolve(
                SupersededEdit::new("n1", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;
        assert_eq!(r, Resolution::Resolved);
        assert_eq!(h.journal().read_all().len(), 1);
        assert_eq!(local.calls(), vec![("n1".into(), LocalAction::DropLocal)]);
    }

    #[tokio::test]
    async fn an_inactive_identity_short_circuits_every_cause() {
        let (h, local, _dir) = handling(false);
        for cause in [
            ConflictCause::Occ,
            ConflictCause::DeleteWins,
            ConflictCause::Rls,
        ] {
            let r = h
                .resolve(
                    SupersededEdit::new("n1", cause),
                    LocalAction::ReplaceWithCloud,
                )
                .await;
            assert_eq!(r, Resolution::SkippedInactiveIdentity);
        }
        assert!(
            h.journal().read_all().is_empty(),
            "nothing journaled for a removed or suspended identity"
        );
        assert!(
            local.calls().is_empty(),
            "no replace/drop with unreadable cloud data"
        );
    }

    #[tokio::test]
    async fn a_failed_journal_write_stops_the_local_action() {
        let dir = tempfile::tempdir().unwrap();
        let blocked = dir.path().join("j.jsonl");
        std::fs::create_dir(&blocked).unwrap(); // appends to a directory fail
        let journal = Arc::new(ConflictJournal::at(
            blocked,
            ConflictJournal::DEFAULT_MAX_BYTES,
            crate::conflict_journal::notice_channel(),
        ));
        let local = super::test_support::FakeLocal::new(true);
        let h = ConflictHandling::new(journal, local.clone());

        let r = h
            .resolve(
                SupersededEdit::new("n1", ConflictCause::Occ),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(r, Resolution::JournalFailed);
        assert!(
            local.calls().is_empty(),
            "an unjournaled edit is never destroyed"
        );
    }

    #[tokio::test]
    async fn the_snapshot_version_reaches_the_local_resolver() {
        let (h, local, _dir) = handling(true);
        h.resolve_at(
            SupersededEdit::new("n1", ConflictCause::Occ),
            LocalAction::ReplaceWithCloud,
            Some(7),
        )
        .await;
        assert_eq!(local.versions.lock().unwrap().clone(), vec![Some(7)]);
    }

    #[tokio::test]
    async fn a_drop_journals_every_descendant_with_the_root() {
        let (h, local, _dir) = handling(true);
        *local.lost.lock().unwrap() = (0..3)
            .map(|i| LostNode {
                id: format!("child-{i}"),
                content: format!("text {i}"),
                properties: serde_json::json!({"p": i}),
                modified_at: Utc::now(),
                version: 1,
                created_at: None,
            })
            .collect();

        let r = h
            .resolve(
                SupersededEdit::new("root", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(r, Resolution::Resolved);
        let ids: Vec<_> = h
            .journal()
            .read_all()
            .into_iter()
            .map(|e| e.node_id)
            .collect();
        assert_eq!(ids, vec!["root", "child-0", "child-1", "child-2"]);
        assert_eq!(local.calls().len(), 1, "then the single drop");
    }

    #[tokio::test]
    async fn a_replace_does_not_enumerate_a_subtree() {
        let (h, local, _dir) = handling(true);
        *local.lost.lock().unwrap() = vec![LostNode {
            id: "c".into(),
            content: "x".into(),
            properties: serde_json::json!({}),
            modified_at: Utc::now(),
            version: 1,
            created_at: None,
        }];
        h.resolve(
            SupersededEdit::new("n", ConflictCause::Occ),
            LocalAction::ReplaceWithCloud,
        )
        .await;
        assert_eq!(h.journal().read_all().len(), 1);
    }

    #[tokio::test]
    async fn the_rls_repeat_rule_needs_a_time_separated_second_refusal() {
        // Zero gap: the second refusal confirms; the first never does.
        let (h, _l, _d) = handling(true);
        let h = h.with_repeat_gap(Duration::ZERO);
        assert!(!h.rls_insert_may_drop("n").await, "first refusal");
        assert!(h.rls_insert_may_drop("n").await, "repeat");
        h.rls_insert_cleared("n").await;
        assert!(
            !h.rls_insert_may_drop("n").await,
            "cleared: a later refusal is a first again"
        );

        // A real gap: a refusal right behind the first (two sweeps back to back) is
        // not a confirmation.
        let (h, _l, _d) = handling(true);
        let h = h.with_repeat_gap(Duration::from_secs(3600));
        assert!(!h.rls_insert_may_drop("n").await);
        assert!(!h.rls_insert_may_drop("n").await, "too soon");
    }

    #[tokio::test]
    async fn a_subtree_that_cannot_be_enumerated_is_not_dropped() {
        let (h, local, _dir) = handling(true);
        local
            .preview_fails
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let r = h
            .resolve(
                SupersededEdit::new("root", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(r, Resolution::JournalFailed);
        assert!(local.calls().is_empty());
        assert!(h.journal().read_all().is_empty());
    }

    fn lost(id: &str, content: &str, version: i64) -> LostNode {
        LostNode {
            id: id.into(),
            content: content.into(),
            properties: serde_json::json!({}),
            modified_at: Utc::now(),
            version,
            created_at: None,
        }
    }

    /// A child typed under the dropped root while the first pass is being journaled
    /// (the second enumeration sees it) is journaled too, before the delete, and the
    /// delete is handed the full journaled set.
    #[tokio::test]
    async fn a_child_created_during_the_journaling_window_is_journaled_before_the_drop() {
        let (h, local, _dir) = handling(true);
        {
            let mut q = local.previews.lock().unwrap();
            q.push_back(vec![lost("c0", "first", 1)]);
            q.push_back(vec![
                lost("c0", "first", 1),
                lost("c1", "typed meanwhile", 1),
            ]);
            q.push_back(vec![
                lost("c0", "first", 1),
                lost("c1", "typed meanwhile", 1),
            ]);
        }

        let r = h
            .resolve(
                SupersededEdit::new("root", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(r, Resolution::Resolved);
        let ids: Vec<_> = h
            .journal()
            .read_all()
            .into_iter()
            .map(|e| e.node_id)
            .collect();
        assert_eq!(ids, vec!["root", "c0", "c1"], "the late child is on disk");
        let sets = local.dropped_with.lock().unwrap().clone();
        assert_eq!(sets.len(), 1);
        assert_eq!(
            sets[0].get("c1"),
            Some(&1),
            "the drop is told what is recorded"
        );
    }

    /// A node deleted and created again under the same id restarts at the same version:
    /// only its creation time tells it from the node already journaled. The new one is
    /// journaled with its own text and the drop is handed its creation time.
    #[tokio::test]
    async fn a_node_created_again_at_the_same_version_is_journaled_again() {
        let (h, local, _dir) = handling(true);
        let t1 = Utc::now();
        let t2 = t1 + chrono::Duration::seconds(5);
        let at = |mut n: LostNode, t| {
            n.created_at = Some(t);
            n
        };
        {
            let mut q = local.previews.lock().unwrap();
            q.push_back(vec![at(lost("c0", "the first c0", 1), t1)]);
            q.push_back(vec![at(lost("c0", "the second c0", 1), t2)]);
            q.push_back(vec![at(lost("c0", "the second c0", 1), t2)]);
        }

        let r = h
            .resolve(
                SupersededEdit::new("root", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(r, Resolution::Resolved);
        let texts: Vec<_> = h
            .journal()
            .read_all()
            .into_iter()
            .filter(|e| e.node_id == "c0")
            .filter_map(|e| e.losing_content)
            .collect();
        assert_eq!(texts, vec!["the first c0", "the second c0"]);
        let stamps = local.dropped_created.lock().unwrap().clone();
        assert_eq!(stamps[0].get("c0"), Some(&t2));
    }

    /// A descendant EDITED during the window (same id, new version) is journaled
    /// again with its new content.
    #[tokio::test]
    async fn a_descendant_edited_during_the_journaling_window_is_journaled_again() {
        let (h, local, _dir) = handling(true);
        {
            let mut q = local.previews.lock().unwrap();
            q.push_back(vec![lost("c0", "before", 1)]);
            q.push_back(vec![lost("c0", "after the keystroke", 2)]);
            q.push_back(vec![lost("c0", "after the keystroke", 2)]);
        }

        h.resolve(
            SupersededEdit::new("root", ConflictCause::Rls),
            LocalAction::DropLocal,
        )
        .await;

        let contents: Vec<_> = h
            .journal()
            .read_all()
            .into_iter()
            .filter(|e| e.node_id == "c0")
            .map(|e| e.losing_content.unwrap())
            .collect();
        assert_eq!(contents, vec!["before", "after the keystroke"]);
        assert_eq!(local.dropped_with.lock().unwrap()[0].get("c0"), Some(&2));
    }

    /// A subtree that never stops changing is kept (fail closed), not dropped.
    #[tokio::test]
    async fn a_subtree_that_never_settles_is_not_dropped() {
        let (h, local, _dir) = handling(true);
        local
            .never_settles
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let r = h
            .resolve(
                SupersededEdit::new("root", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(r, Resolution::JournalFailed);
        assert!(local.calls().is_empty(), "nothing is dropped");
        assert_eq!(
            *local.preview_calls.lock().unwrap(),
            MAX_JOURNAL_PASSES,
            "gives up after the pass cap"
        );
    }

    /// The first-refusal map is bounded: past the cap the oldest entry is forgotten,
    /// so that node's next refusal is a first one again.
    #[tokio::test]
    async fn the_repeat_guard_forgets_the_oldest_refusal_past_its_cap() {
        let (h, _l, _d) = handling(true);
        let h = h.with_repeat_gap(Duration::ZERO).with_repeat_capacity(2);
        assert!(!h.rls_insert_may_drop("a").await);
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(!h.rls_insert_may_drop("b").await);
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(!h.rls_insert_may_drop("c").await, "evicts a");
        assert!(h.rls_insert_may_drop("b").await, "b is still remembered");
        assert!(h.rls_insert_may_drop("c").await, "c is still remembered");
        assert!(
            !h.rls_insert_may_drop("a").await,
            "a was forgotten: a first again"
        );
        assert!(
            h.repeat.first_refused.lock().await.len() <= 2,
            "never grows past the cap"
        );
    }

    /// A held drop (it answered `false` after journaling) keeps the records of its
    /// nodes through rotation; a completed retry releases them.
    #[tokio::test]
    async fn a_held_drop_protects_its_records_until_a_retry_completes() {
        let dir = tempfile::tempdir().unwrap();
        // Cap of 1 byte: every append rotates.
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            1,
            crate::conflict_journal::notice_channel(),
        ));
        let local = test_support::FakeLocal::new(true);
        *local.lost.lock().unwrap() = vec![lost("c0", "child text", 1)];
        local
            .drop_completes
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let h = ConflictHandling::new(journal.clone(), local.clone());

        h.resolve(
            SupersededEdit::new("root", ConflictCause::Rls),
            LocalAction::DropLocal,
        )
        .await;
        // Unrelated losses push the journal through several rotations.
        for i in 0..4 {
            journal
                .record(&SupersededEdit::new(
                    format!("other{i}"),
                    ConflictCause::Occ,
                ))
                .unwrap();
        }
        let ids: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
        assert!(
            ids.contains(&"c0".to_string()) && ids.contains(&"root".to_string()),
            "the held operation's records survive rotation: {ids:?}"
        );

        // The retry completes: released, so rotation may drop them again.
        local
            .drop_completes
            .store(true, std::sync::atomic::Ordering::SeqCst);
        h.resolve(
            SupersededEdit::new("root", ConflictCause::Rls),
            LocalAction::DropLocal,
        )
        .await;
        for i in 4..9 {
            journal
                .record(&SupersededEdit::new(
                    format!("other{i}"),
                    ConflictCause::Occ,
                ))
                .unwrap();
        }
        let ids: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
        assert!(!ids.contains(&"c0".to_string()), "released: {ids:?}");
    }

    /// Journal rotation in the MIDDLE of a drop (between two deletes) must not drop
    /// the records of nodes the drop has already deleted: the protection exists
    /// before the first delete, not after the drop returns.
    #[tokio::test]
    async fn rotation_during_a_drop_does_not_evict_its_records() {
        let dir = tempfile::tempdir().unwrap();
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            1,
            crate::conflict_journal::notice_channel(),
        ));
        let local = test_support::FakeLocal::new(true);
        *local.lost.lock().unwrap() = vec![lost("c0", "child text", 1)];
        *local.rotate_during_drop.lock().unwrap() = Some(journal.clone());
        let h = ConflictHandling::new(journal.clone(), local.clone());

        h.resolve(
            SupersededEdit::new("root", ConflictCause::Rls),
            LocalAction::DropLocal,
        )
        .await;

        let ids: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
        assert!(ids.contains(&"c0".to_string()), "{ids:?}");
    }

    /// If the protection of the journaled subtree cannot be made durable, nothing is
    /// dropped (fail closed).
    #[tokio::test]
    async fn a_drop_is_not_started_when_its_protection_cannot_be_persisted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        let journal = Arc::new(ConflictJournal::at(
            path.clone(),
            ConflictJournal::DEFAULT_MAX_BYTES,
            crate::conflict_journal::notice_channel(),
        ));
        let mut tmp = path.clone().into_os_string();
        tmp.push(".protected.tmp");
        std::fs::create_dir_all(std::path::PathBuf::from(tmp)).unwrap();
        let local = test_support::FakeLocal::new(true);
        let h = ConflictHandling::new(journal, local.clone());

        let r = h
            .resolve(
                SupersededEdit::new("root", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(r, Resolution::JournalFailed);
        assert!(local.calls().is_empty(), "nothing is dropped");
    }

    /// A resolve that cannot get the per-node lock within the timeout gives up with
    /// `LocalFailed` (the next event retries) and journals nothing; once the holder
    /// lets go, the same drop goes through.
    #[tokio::test(start_paused = true)]
    async fn a_drop_stuck_behind_a_held_node_lock_fails_after_the_timeout() {
        let (h, local, _dir) = handling(true);
        let held = {
            let lock: Arc<Mutex<()>> = Default::default();
            h.drop_locks
                .lock()
                .unwrap()
                .insert("n1".into(), lock.clone());
            lock.lock_owned().await
        };
        let started = tokio::time::Instant::now();
        let r = h
            .resolve(
                SupersededEdit::new("n1", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;
        assert_eq!(r, Resolution::LocalFailed);
        assert!(!r.is_settled());
        assert_eq!(started.elapsed(), DROP_LOCK_TIMEOUT);
        assert!(h.journal().read_all().is_empty());
        assert!(local.calls().is_empty());
        drop(held);
        let r = h
            .resolve(
                SupersededEdit::new("n1", ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;
        assert_eq!(r, Resolution::Resolved);
        assert_eq!(local.calls(), vec![("n1".into(), LocalAction::DropLocal)]);
    }

    /// A drop of a node that is already gone, with text the journal already holds,
    /// journals nothing more and pins nothing new. An earlier attempt that did not
    /// finish keeps its pin: it may have deleted descendants whose records are the
    /// only copy, so the gone-root path must not release it.
    #[tokio::test]
    async fn a_second_drop_of_a_gone_node_neither_journals_again_nor_unpins() {
        use std::sync::atomic::Ordering;
        let (h, local, _dir) = handling(true);
        let edit = || {
            SupersededEdit::new("n1", ConflictCause::Rls).losing(Some("text".into()), None, None)
        };
        // The first attempt is held (the cascade did not finish): its pin stays.
        local.drop_completes.store(false, Ordering::SeqCst);
        assert_eq!(
            h.resolve(edit(), LocalAction::DropLocal).await,
            Resolution::Resolved
        );
        let pinned = h.journal().protected_in("drop:n1");
        assert_eq!(pinned, std::collections::HashSet::from(["n1".to_string()]));
        local.root_gone.store(true, Ordering::SeqCst);
        assert_eq!(
            h.resolve(edit(), LocalAction::DropLocal).await,
            Resolution::Resolved
        );
        assert_eq!(
            h.journal().read_all().len(),
            1,
            "same text is not recorded twice"
        );
        assert_eq!(
            h.journal().protected_in("drop:n1"),
            pinned,
            "the earlier attempt's pin is neither released nor extended"
        );
        assert_eq!(
            local.calls().len(),
            1,
            "a gone node is not dropped a second time"
        );
    }

    /// A node a person already deleted: the record of its text may be the only copy,
    /// so it is journaled (but still nothing is pinned or dropped).
    #[tokio::test]
    async fn a_drop_of_a_gone_node_still_journals_text_the_journal_lacks() {
        let (h, local, _dir) = handling(true);
        local
            .root_gone
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let r = h
            .resolve(
                SupersededEdit::new("n1", ConflictCause::Rls).losing(
                    Some("only copy".into()),
                    None,
                    None,
                ),
                LocalAction::DropLocal,
            )
            .await;
        assert_eq!(r, Resolution::Resolved);
        let all = h.journal().read_all();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].losing_content.as_deref(), Some("only copy"));
        assert!(h.journal().protected_in("drop:n1").is_empty());
        assert!(local.calls().is_empty());
    }
    /// Same text but different properties is not the same content: a gone node whose
    /// journaled copy has other properties is journaled again.
    #[tokio::test]
    async fn a_gone_node_with_the_same_text_but_other_properties_is_journaled_again() {
        let (h, local, _dir) = handling(true);
        local
            .root_gone
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let edit = |props: serde_json::Value| {
            SupersededEdit::new("n1", ConflictCause::Rls).losing(
                Some("same text".into()),
                Some(props),
                None,
            )
        };
        assert_eq!(
            h.resolve(edit(serde_json::json!({"a": 1})), LocalAction::DropLocal)
                .await,
            Resolution::Resolved
        );
        assert_eq!(
            h.resolve(edit(serde_json::json!({"a": 2})), LocalAction::DropLocal)
                .await,
            Resolution::Resolved
        );
        assert_eq!(
            h.journal().read_all().len(),
            2,
            "other properties are another copy, not a repeat"
        );
        assert!(local.calls().is_empty());
        assert!(h.journal().protected_in("drop:n1").is_empty());
    }

    /// A root that cannot be read is not taken for a gone one: nothing is deleted or
    /// pinned, the drop is reported as failed (the caller retries), and once the read
    /// works again the retry completes.
    #[tokio::test]
    async fn an_unreadable_root_is_neither_dropped_nor_taken_for_gone() {
        use std::sync::atomic::Ordering;
        let (h, local, _dir) = handling(true);
        let edit = || {
            SupersededEdit::new("n1", ConflictCause::Rls).losing(Some("text".into()), None, None)
        };
        local.root_read_fails.store(true, Ordering::SeqCst);
        assert_eq!(
            h.resolve(edit(), LocalAction::DropLocal).await,
            Resolution::JournalFailed
        );
        assert!(local.calls().is_empty(), "nothing is deleted");
        assert!(h.journal().protected_in("drop:n1").is_empty());
        local.root_read_fails.store(false, Ordering::SeqCst);
        assert_eq!(
            h.resolve(edit(), LocalAction::DropLocal).await,
            Resolution::Resolved
        );
        assert_eq!(local.calls(), vec![("n1".into(), LocalAction::DropLocal)]);
    }
}
