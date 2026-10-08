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
}

/// How long a first RLS refusal of a node INSERT must have stood before a second one
/// may drop the node. Matches the 5 minute membership poll, so access that an
/// admin has just granted has had one full poll to propagate.
pub const RLS_REPEAT_MIN_GAP: Duration = Duration::from_secs(5 * 60);

/// Remembers when each node's INSERT was first refused, so a drop needs a refusal
/// that repeats at least `min_gap` later (membership lag and a child inserted ahead
/// of its collection are transient). Cleared when the node's push succeeds.
struct RlsRepeatGuard {
    first_refused: Mutex<HashMap<String, Instant>>,
    min_gap: Duration,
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
    fn drop_local<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
    ) -> BoxFut<'a, Result<bool>>;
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
}

/// Journal + local resolver, shared by the live push consumer and the sweep.
#[derive(Clone)]
pub struct ConflictHandling {
    journal: Arc<ConflictJournal>,
    local: Arc<dyn LocalResolver>,
    repeat: Arc<RlsRepeatGuard>,
}

impl ConflictHandling {
    pub fn new(journal: Arc<ConflictJournal>, local: Arc<dyn LocalResolver>) -> Self {
        Self {
            journal,
            local,
            repeat: Arc::new(RlsRepeatGuard {
                first_refused: Mutex::new(HashMap::new()),
                min_gap: RLS_REPEAT_MIN_GAP,
            }),
        }
    }

    /// Same, with a different minimum gap between the first and the confirming
    /// refusal (tests).
    pub fn with_repeat_gap(mut self, min_gap: Duration) -> Self {
        self.repeat = Arc::new(RlsRepeatGuard {
            first_refused: Mutex::new(HashMap::new()),
            min_gap,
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

    /// [`Self::resolve`] for a loser read from a local snapshot at `at_version`; see
    /// [`LocalResolver::replace_with_cloud`] for what the version guards.
    pub async fn resolve_at(
        &self,
        edit: SupersededEdit,
        action: LocalAction,
        at_version: Option<i64>,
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
        // A drop deletes the whole subtree: enumerate it first and journal every
        // descendant that carries data, so none of it vanishes unrecorded. Failing
        // to enumerate counts as failing to journal.
        let mut lost = Vec::new();
        if action == LocalAction::DropLocal {
            match self.local.drop_preview(&edit.node_id).await {
                Ok(nodes) => lost = nodes,
                Err(e) => {
                    warn!(node_id = %edit.node_id, error = %e, "conflict handling: cannot enumerate the subtree to drop — leaving it");
                    return Resolution::JournalFailed;
                }
            }
        }
        // Journal first: the edit is durable before the local node changes, and a
        // failed write (root or any descendant) stops the destructive half.
        if self.journal.record(&edit).is_err() {
            return Resolution::JournalFailed;
        }
        for n in lost {
            let child = SupersededEdit::new(n.id, edit.cause).losing(
                Some(n.content),
                Some(n.properties),
                Some(n.modified_at),
            );
            if self.journal.record(&child).is_err() {
                return Resolution::JournalFailed;
            }
        }
        let outcome = match action {
            LocalAction::ReplaceWithCloud => {
                self.local.replace_with_cloud(&node_id, at_version).await
            }
            LocalAction::DropLocal => self.local.drop_local(&node_id, at_version).await,
        };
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
                warn!(node_id, ?action, error = %e, "conflict handling: local action failed — the next event or sweep retries")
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
    }

    impl FakeLocal {
        pub fn new(active: bool) -> Arc<Self> {
            Arc::new(Self {
                active: AtomicBool::new(active),
                calls: Mutex::new(Vec::new()),
                versions: Mutex::new(Vec::new()),
                lost: Mutex::new(Vec::new()),
                preview_fails: AtomicBool::new(false),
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
                Ok(true)
            })
        }
        fn drop_preview<'a>(&'a self, _node_id: &'a str) -> BoxFut<'a, Result<Vec<LostNode>>> {
            Box::pin(async move {
                if self.preview_fails.load(Ordering::SeqCst) {
                    anyhow::bail!("cannot enumerate");
                }
                Ok(self.lost.lock().unwrap().clone())
            })
        }
        fn drop_local<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
        ) -> BoxFut<'a, Result<bool>> {
            Box::pin(async move {
                self.versions.lock().unwrap().push(at_version);
                self.calls
                    .lock()
                    .unwrap()
                    .push((node_id.to_string(), LocalAction::DropLocal));
                Ok(true)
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
}
