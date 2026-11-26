//! Which local database a sign-in binds, and the person's answer when it needs one
//! (ADR-106).
//!
//! A workspace starts from one local database, chosen once by its owner. Every other
//! bind creates a new empty local database that fills from the workspace, and the
//! person's earlier database is set aside: it stays registered and unbound, and is
//! never read, pushed, merged or deleted.
//!
//! - The owner's first bind chooses between binding the database they have and
//!   starting fresh.
//! - Every other bind (a member, the owner on another device or after unbinding)
//!   creates a new empty database, after a confirmation that names the workspace and
//!   says the current database is kept.
//!
//! Nothing is created or bound before the answer. A sign-in that needs one parks here
//! (its browser result in memory, nothing on disk), the status stream reports
//! `AWAITING_BIND_CHOICE`, and `ConfirmBind` resumes it. Declining is `CancelSignIn`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::{watch, Mutex};

use super::grpc::SigninTask;
use crate::auth::pkce::PkceOutcome;
use crate::pb::sync_status_event::State as PbState;
use crate::pb::SyncStatusEvent;

/// The person's answer to the bind choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BindChoice {
    /// Owner's first bind only: bind the local database the owner has.
    UseCurrent,
    /// Create a new empty local database for the workspace.
    StartFresh,
}

/// Which local database a sign-in binds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SigninTarget {
    /// The database the sign-in started on: it is already bound to the workspace, or
    /// (the owner's first bind, by choice) it is the database that becomes the workspace.
    Current,
    /// A registered database that is already bound to the workspace: a tenant binds to
    /// at most one local database per machine, so the sign-in goes there.
    Existing(String),
    /// A new empty database is created, registered, bound and activated.
    New,
}

/// What the sign-in does next.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Go(SigninTarget),
    /// The person has to answer first. Nothing has been created or bound.
    Ask {
        owner_first_bind: bool,
    },
}

/// Decide the database for a sign-in to `workspace`, given the binding of the database it
/// started on (`current_schema`, empty when unbound), the OTHER registered database that
/// already carries `workspace` (if any), whether this is the owner's first bind, and the
/// person's answer so far.
///
/// A database that is not already bound to `workspace` is never bound as it is, except
/// by the owner's explicit choice at the workspace's first bind.
pub(crate) fn decide(
    current_schema: &str,
    workspace: &str,
    existing: Option<String>,
    owner_first_bind: bool,
    choice: Option<BindChoice>,
) -> Result<Step, &'static str> {
    if current_schema == workspace {
        return Ok(Step::Go(SigninTarget::Current));
    }
    if let Some(id) = existing {
        return Ok(Step::Go(SigninTarget::Existing(id)));
    }
    // The database the owner has can become the workspace only when it is not already
    // another workspace's.
    let may_use_current = owner_first_bind && current_schema.is_empty();
    match choice {
        None => Ok(Step::Ask {
            owner_first_bind: may_use_current,
        }),
        Some(BindChoice::StartFresh) => Ok(Step::Go(SigninTarget::New)),
        Some(BindChoice::UseCurrent) if may_use_current => Ok(Step::Go(SigninTarget::Current)),
        Some(BindChoice::UseCurrent) => {
            Err("Only the owner's first bind of a workspace can bind the current database.")
        }
    }
}

/// Suffix of the name a set-aside database is listed under in the Databases list.
pub(crate) const LOCAL_COPY_SUFFIX: &str = " (local copy)";

/// The name a set-aside database is listed under: its own name followed by "(local copy)",
/// unless it already ends that way (optionally with a number), so the suffix never stacks.
pub(crate) fn set_aside_name(name: &str) -> String {
    let name = name.trim();
    if name.is_empty() {
        return format!("Local database{LOCAL_COPY_SUFFIX}");
    }
    let lower = name.to_lowercase();
    let without_number = match lower.rsplit_once(' ') {
        Some((head, tail)) if !tail.is_empty() && tail.chars().all(|c| c.is_ascii_digit()) => head,
        _ => lower.as_str(),
    };
    if without_number.ends_with(LOCAL_COPY_SUFFIX.trim_start()) {
        return name.to_string();
    }
    format!("{name}{LOCAL_COPY_SUFFIX}")
}

/// `base`, or `base 2`, `base 3`, ... the first one no entry of `taken` already has
/// (compared trimmed and ignoring case), so every database in the Databases list is told
/// apart by its name.
pub(crate) fn unique_database_name(base: &str, taken: &[String]) -> String {
    let is_taken = |c: &str| {
        taken
            .iter()
            .any(|t| t.trim().to_lowercase() == c.trim().to_lowercase())
    };
    if !is_taken(base) {
        return base.to_string();
    }
    (2u32..)
        .map(|n| format!("{base} {n}"))
        .find(|candidate| !is_taken(candidate))
        .expect("an unbounded counter finds a free name")
}

/// How long a sign-in waits for the person's answer. Then it is dropped, with the token it
/// holds, and the status goes back to what it was.
pub(crate) const BIND_CHOICE_TTL: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// A sign-in waiting for the person's answer.
pub(crate) struct Pending {
    pub task: SigninTask,
    pub outcome: PkceOutcome,
    /// The status to go back to when the sign-in ends without binding (cancel, timeout).
    pub prior: SyncStatusEvent,
    /// The question, sent when the sign-in is parked.
    prompt: SyncStatusEvent,
    /// The attempt epoch the sign-in began in (see [`BindChoiceGate::begin_attempt`]).
    epoch: u64,
    generation: u64,
}

impl Pending {
    pub(crate) fn new(
        task: SigninTask,
        outcome: PkceOutcome,
        prior: SyncStatusEvent,
        prompt: SyncStatusEvent,
        epoch: u64,
    ) -> Self {
        Self {
            task,
            outcome,
            prior,
            prompt,
            epoch,
            generation: 0,
        }
    }

    /// A second copy, to put back when an answer is refused before anything changed.
    pub(crate) fn duplicate(&self) -> Self {
        Self {
            task: self.task.clone(),
            outcome: self.outcome.clone(),
            prior: self.prior.clone(),
            prompt: self.prompt.clone(),
            epoch: self.epoch,
            generation: 0,
        }
    }
}

/// Put `prior` back, but only while the stream still shows the bind question: anything that
/// moved it on since (a newer attempt, a result) owns the stream now.
pub(crate) fn restore_prior(status_tx: &watch::Sender<SyncStatusEvent>, prior: SyncStatusEvent) {
    if status_tx.borrow().state == PbState::AwaitingBindChoice as i32 {
        let _ = status_tx.send(prior);
    }
}

/// The one sign-in waiting for an answer. Cheap to clone; clones share the slot.
///
/// Every attempt takes an epoch when it begins ([`Self::begin_attempt`]), and every end of a
/// wait (cancel, sign-out, a switch, a newer attempt) moves the epoch on. A sign-in is parked
/// only while its own epoch is still the current one, under the slot's lock, so a sign-in
/// that was cancelled or replaced while its answer was being worked on is dropped, with the
/// token it holds, instead of being put back.
#[derive(Clone, Default)]
pub(crate) struct BindChoiceGate {
    slot: Arc<Mutex<Option<Pending>>>,
    next_generation: Arc<AtomicU64>,
    epoch: Arc<AtomicU64>,
}

impl BindChoiceGate {
    /// A new attempt begins: it is the newest, and every older one is superseded.
    pub(crate) fn begin_attempt(&self) -> u64 {
        self.epoch.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Hold `pending`, announce its question and start its timeout, unless a newer attempt
    /// began or the wait was ended since `pending` began. Then it is dropped (and, when
    /// nothing else is parked and the stream still shows the question, the status goes back).
    /// Returns whether it was parked.
    pub(crate) async fn park(
        &self,
        mut pending: Pending,
        status_tx: watch::Sender<SyncStatusEvent>,
    ) -> bool {
        let mut slot = self.slot.lock().await;
        if pending.epoch != self.epoch.load(Ordering::SeqCst) {
            if slot.is_none() {
                restore_prior(&status_tx, pending.prior.clone());
            }
            return false;
        }
        let generation = self.next_generation.fetch_add(1, Ordering::SeqCst) + 1;
        pending.generation = generation;
        let _ = status_tx.send(pending.prompt.clone());
        *slot = Some(pending);
        drop(slot);
        let gate = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(BIND_CHOICE_TTL).await;
            let mut slot = gate.slot.lock().await;
            if slot.as_ref().is_some_and(|p| p.generation == generation) {
                if let Some(expired) = slot.take() {
                    gate.epoch.fetch_add(1, Ordering::SeqCst);
                    restore_prior(&status_tx, expired.prior);
                }
            }
        });
        true
    }

    /// Take the parked sign-in to answer it. The wait it was in is over for everyone else.
    pub(crate) async fn take(&self) -> Option<Pending> {
        self.slot.lock().await.take()
    }

    /// End the wait (cancel, sign-out, a database switch, a newer attempt): drop a parked
    /// sign-in and supersede any that is being answered right now. Gives back the status the
    /// parked one was to restore, when one was waiting.
    pub(crate) async fn clear(&self) -> Option<SyncStatusEvent> {
        let mut slot = self.slot.lock().await;
        self.epoch.fetch_add(1, Ordering::SeqCst);
        slot.take().map(|p| p.prior)
    }

    #[cfg(test)]
    pub(crate) async fn is_pending(&self) -> bool {
        self.slot.lock().await.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_local_copy_suffix_never_stacks() {
        assert_eq!(set_aside_name("Notes"), "Notes (local copy)");
        assert_eq!(set_aside_name("Notes (local copy)"), "Notes (local copy)");
        assert_eq!(
            set_aside_name("Notes (local copy) 2"),
            "Notes (local copy) 2"
        );
        assert_eq!(set_aside_name("  "), "Local database (local copy)");
    }

    #[test]
    fn names_collide_ignoring_case_and_surrounding_space() {
        let taken = vec!["notes (local copy) ".to_string()];
        assert_eq!(
            unique_database_name("Notes (local copy)", &taken),
            "Notes (local copy) 2"
        );
    }

    #[test]
    fn a_database_name_is_made_unique_with_a_numeric_suffix() {
        let taken = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            unique_database_name("Notes (local copy)", &taken(&["Notes"])),
            "Notes (local copy)"
        );
        assert_eq!(
            unique_database_name("Notes (local copy)", &taken(&["Notes (local copy)"])),
            "Notes (local copy) 2"
        );
        assert_eq!(
            unique_database_name(
                "Notes (local copy)",
                &taken(&["Notes (local copy)", "Notes (local copy) 2"])
            ),
            "Notes (local copy) 3"
        );
    }

    fn go(t: SigninTarget) -> Result<Step, &'static str> {
        Ok(Step::Go(t))
    }

    #[test]
    fn a_database_already_bound_to_the_workspace_is_kept_without_a_question() {
        assert_eq!(
            decide("ws", "ws", None, false, None),
            go(SigninTarget::Current)
        );
        assert_eq!(
            decide("", "ws", Some("db2".into()), false, None),
            go(SigninTarget::Existing("db2".into()))
        );
    }

    #[test]
    fn a_member_never_binds_an_unbound_database_as_it_is() {
        // Unbound or bound elsewhere: a new database after the person's answer, never Current.
        for cur in ["", "other"] {
            assert_eq!(
                decide(cur, "ws", None, false, None),
                Ok(Step::Ask {
                    owner_first_bind: false
                })
            );
            assert_eq!(
                decide(cur, "ws", None, false, Some(BindChoice::StartFresh)),
                go(SigninTarget::New)
            );
            assert!(decide(cur, "ws", None, false, Some(BindChoice::UseCurrent)).is_err());
        }
    }

    #[test]
    fn the_owners_first_bind_offers_both_choices_only_for_an_unbound_database() {
        assert_eq!(
            decide("", "ws", None, true, None),
            Ok(Step::Ask {
                owner_first_bind: true
            })
        );
        assert_eq!(
            decide("", "ws", None, true, Some(BindChoice::UseCurrent)),
            go(SigninTarget::Current)
        );
        assert_eq!(
            decide("", "ws", None, true, Some(BindChoice::StartFresh)),
            go(SigninTarget::New)
        );
        // A database bound to another workspace cannot become this one.
        assert_eq!(
            decide("other", "ws", None, true, None),
            Ok(Step::Ask {
                owner_first_bind: false
            })
        );
        assert!(decide("other", "ws", None, true, Some(BindChoice::UseCurrent)).is_err());
    }
}
