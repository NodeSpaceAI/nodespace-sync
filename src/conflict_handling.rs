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

use anyhow::Result;
use tracing::{debug, warn};

use crate::conflict_journal::{ConflictJournal, SupersededEdit};

/// A boxed, sendable future (the trait is used as `dyn`).
pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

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
    /// The local node is dropped (an `rls` INSERT, and a cloud hard delete).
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
}

impl ConflictHandling {
    pub fn new(journal: Arc<ConflictJournal>, local: Arc<dyn LocalResolver>) -> Self {
        Self { journal, local }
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
        // Journal first: the edit is durable before the local node changes, and a
        // failed write stops the destructive half.
        if self.journal.record(&edit).is_err() {
            return Resolution::JournalFailed;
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
    }

    impl FakeLocal {
        pub fn new(active: bool) -> Arc<Self> {
            Arc::new(Self {
                active: AtomicBool::new(active),
                calls: Mutex::new(Vec::new()),
                versions: Mutex::new(Vec::new()),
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

    /// A handling over a temp journal and a [`FakeLocal`]; the returned `TempDir`
    /// must outlive the handling.
    pub fn handling(active: bool) -> (ConflictHandling, Arc<FakeLocal>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let journal = Arc::new(ConflictJournal::for_user(
            dir.path(),
            "u",
            crate::conflict_journal::notice_channel(),
        ));
        let local = FakeLocal::new(active);
        (ConflictHandling::new(journal, local.clone()), local, dir)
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
}
