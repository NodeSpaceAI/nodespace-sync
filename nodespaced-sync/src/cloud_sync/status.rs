//! Workspace status machinery (ADR-096 §7): what the daemon does when the person is
//! removed from the workspace or the workspace is suspended.
//!
//! The daemon reads the person's own rows of `my_tenant_memberships()` and applies
//! the state of the workspace its database is bound to:
//!
//! * **`removed`** — sync stops and the data that came from the workspace is wiped
//!   from this device: everything the database's synced-state map records, plus the
//!   nodes created locally after the bind that never reached the cloud. The person's
//!   local-only AI chats, the settings node, the bound person node, everything that
//!   existed before the bind and was never pushed, and every other database are never
//!   touched. The state is sticky ([`WorkspaceTerminal::Removed`]): only "Sign out and
//!   unbind" lifts it, so a re-admitted person unbinds and binds again (`readmitted`).
//! * **`suspended`** — live sync stops (no push, no pull) and NOTHING is deleted. The
//!   daemon polls again every [`SUSPENDED_POLL_INTERVAL`] and resumes when the row is
//!   `active`. The state is persisted, so a restart while offline stays stopped.
//!
//! Detection points: on connect, after every token refresh, on the first
//! row-level-security rejection of a write and, while suspended, every five minutes.
//! The same check gates the five-minute collection reconcile: an identity that is
//! suspended or removed reads an EMPTY `my_collection_ids()`, which taken literally
//! would drop every synced subtree, so the reconcile only ever runs on a row the
//! check has just proven `active`.
//!
//! A fetch error is an OUTAGE, never a terminal state: the daemon never guesses
//! "removed" from a transport failure.
//!
//! A row that proves the workspace `active` for the bound account also gives the signed-in
//! person's role, which the state keeps for the comment rule (`crate::comment_editors`).

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use nodespace_core::{Node, NodeFilter, NodeService};
use nodespace_sync::built_in_policy::{BuiltInGate, Verdict as BuiltInVerdict};
use nodespace_sync::conflict_journal::{ConflictJournal, UnsyncedNoteAtRemoval, UnsyncedReason};
use nodespace_sync::device_local::is_settings_node;
use nodespace_sync::migration::push::is_ai_chat_type;
use nodespace_sync::pull::membership::{
    fetch_my_tenant_memberships, status_for_tenant, MembershipStatus, TerminalState,
};
use nodespace_sync::state::{SyncStateManager, WorkspaceRole, WorkspaceTerminal};
use tokio::sync::{watch, Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use super::reconnect::{reconcile_membership, CycleToken};
use super::SyncConfig;

/// How often a suspended workspace is polled for its row turning `active`.
pub const SUSPENDED_POLL_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// How often a connected session re-checks the status and then reconciles
/// collection membership.
pub const MEMBERSHIP_RECONCILE_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Minimum spacing between status checks triggered by rejected writes. A person who
/// lost access to one collection gets rejections for as long as they edit it; the
/// status RPC answers the question once.
pub const RLS_RECHECK_MIN_SPACING: Duration = Duration::from_secs(60);

/// What the app shows while the workspace is suspended.
pub const SUSPENDED_MESSAGE: &str = "Sync is suspended. Please contact your admin or owner.";

/// What the app shows once the person was removed. The app pairs it with the
/// "Sign out and unbind" action.
pub const REMOVED_MESSAGE: &str = "You have been removed from this workspace.";

/// One reading of the person's row for the bound workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceStatus {
    /// The row says `active`.
    Active,
    /// The row says `suspended`.
    Suspended,
    /// The row says `removed`.
    Removed,
    /// Nothing proves a state: the fetch failed, the workspace is absent from the
    /// answer, or the row carries a status this build does not know. Never terminal.
    Unverified,
}

/// Read the person's own row for `config.schema` from `my_tenant_memberships()`.
pub async fn check_workspace_status(config: &SyncConfig, jwt: &str) -> WorkspaceStatus {
    read_workspace_row(config, jwt).await.status
}

/// One reading of the person's row: its status, and the role and person it names.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkspaceReading {
    status: WorkspaceStatus,
    /// The person's role in the workspace, when the row names one.
    role: Option<String>,
    /// The person node the row is for, when it names one.
    person_node_id: Option<String>,
}

impl WorkspaceReading {
    fn unverified() -> Self {
        Self {
            status: WorkspaceStatus::Unverified,
            role: None,
            person_node_id: None,
        }
    }
}

/// [`check_workspace_status`] with the role and person of the row.
async fn read_workspace_row(config: &SyncConfig, jwt: &str) -> WorkspaceReading {
    let http = match super::bounded_http_client() {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(error = %e, "workspace status: no bounded HTTP client — status unverified");
            return WorkspaceReading::unverified();
        }
    };
    match fetch_my_tenant_memberships(&http, &config.base_url, &config.anon_key, jwt).await {
        Ok(rows) => {
            let status = match status_for_tenant(&rows, &config.schema) {
                Some(MembershipStatus::Active) => WorkspaceStatus::Active,
                Some(MembershipStatus::Suspended) => WorkspaceStatus::Suspended,
                Some(MembershipStatus::Removed) => WorkspaceStatus::Removed,
                Some(MembershipStatus::Unknown(_)) | None => WorkspaceStatus::Unverified,
            };
            let row = rows.iter().find(|m| {
                m.tenant == config.schema || m.schema.as_deref() == Some(config.schema.as_str())
            });
            WorkspaceReading {
                status,
                role: row.and_then(|m| m.role.clone()),
                person_node_id: row.and_then(|m| m.person_node_id.clone()),
            }
        }
        Err(e) => {
            if !nodespace_sync::auth::is_repeat_of_open_expiry(&format!("{e:#}")) {
                warn!(error = %e, "workspace status: my_tenant_memberships failed — treating as an outage");
            }
            WorkspaceReading::unverified()
        }
    }
}

/// Keep the role an `active` row of the bound account names for the signed-in person. A row
/// for another person, or nobody signed in, records nothing; a row that names no role
/// forgets the one kept. Best effort: a role that cannot be saved stays in memory.
async fn record_workspace_role(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    reading: &WorkspaceReading,
) {
    let mut st = sync_state.lock().await;
    let Some(me) = st.bound_person_id().map(str::to_owned) else {
        return;
    };
    if reading.person_node_id.as_deref().is_some_and(|p| p != me) {
        return;
    }
    let role = reading.role.as_ref().map(|role| WorkspaceRole {
        person_id: me,
        role: role.clone(),
    });
    if st.set_workspace_role(role) {
        if let Err(e) = st.save() {
            warn!(error = %e, "workspace status: could not persist the person's role");
        }
    }
}

/// Does `jwt` belong to the account this database was bound for? A row read for a
/// different account says nothing about the bound one, so it must never trigger a
/// wipe. Unknown on either side counts as a match (nothing to compare).
async fn account_match(jwt: &str, sync_state: &Arc<Mutex<SyncStateManager>>) -> AccountMatch {
    let bound = sync_state.lock().await.account_uid().map(str::to_owned);
    match (bound, super::identity::jwt_subject(jwt)) {
        (Some(bound), Some(sub)) if bound == sub => AccountMatch::Same,
        (Some(_), Some(_)) => AccountMatch::Different,
        _ => AccountMatch::Unknown,
    }
}

/// Whether a token belongs to the account the database was bound for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AccountMatch {
    Same,
    /// Both known and different: the row says nothing about the bound account.
    Different,
    /// The bound account was never recorded (a database bound before it was) or the
    /// token cannot be read. Enough to show a state, never enough to delete data.
    Unknown,
}

/// The state that stops sync for the bound workspace, if the person's row says so:
/// `removed` or `suspended`. `None` for anything else, including every error. For
/// display and for the "is this identity usable" question; never for a deletion.
pub(super) async fn detect_terminal_state(config: &SyncConfig, jwt: &str) -> Option<TerminalState> {
    match check_workspace_status(config, jwt).await {
        WorkspaceStatus::Removed => Some(TerminalState::Removed),
        WorkspaceStatus::Suspended => Some(TerminalState::Suspended),
        WorkspaceStatus::Active | WorkspaceStatus::Unverified => None,
    }
}

/// What the orchestrator does after the status check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    /// Run the live sync session.
    Proceed,
    /// Sync is stopped, the local database is untouched; poll again later.
    Suspended,
    /// Sync is stopped and the workspace's data is gone from this device.
    Removed,
}

/// Apply the workspace status before a sync session is built.
///
/// A persisted `removed` is final until an unbind: it needs no network and finishes a
/// wipe that a crash interrupted. Otherwise the person's row decides. A persisted
/// `suspended` survives an unreachable server (the session must not resume on an
/// outage), and is lifted only by a row that reads `active`.
pub async fn evaluate_gate(
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    journal: &Arc<ConflictJournal>,
) -> Gate {
    let persisted = sync_state.lock().await.workspace_terminal();
    match persisted {
        Some(WorkspaceTerminal::Removed) => return Gate::Removed,
        Some(WorkspaceTerminal::RemovedPendingWipe) => {
            finish_removal(ns, sync_state, journal).await;
            return Gate::Removed;
        }
        Some(WorkspaceTerminal::Suspended) | None => {}
    }

    let account = account_match(jwt, sync_state).await;
    let reading = if account == AccountMatch::Different {
        warn!("workspace status: the signed-in account is not the one this database was bound for — not acting on its row");
        WorkspaceReading::unverified()
    } else {
        read_workspace_row(config, jwt).await
    };
    if reading.status == WorkspaceStatus::Active && account == AccountMatch::Same {
        record_workspace_role(sync_state, &reading).await;
    }
    match reading.status {
        WorkspaceStatus::Removed if account != AccountMatch::Same => {
            // Deleting data needs proof the row is the bound account's own.
            warn!("workspace status: removed, but the account cannot be matched to the bound one — nothing wiped");
            Gate::Removed
        }
        WorkspaceStatus::Removed => {
            // Record the intent BEFORE deleting anything, so a crash mid-wipe is
            // finished on the next start instead of leaving a half-wiped database that
            // looks like a normal one. If the intent cannot be saved nothing is deleted.
            if !set_terminal(sync_state, WorkspaceTerminal::RemovedPendingWipe).await {
                return Gate::Removed;
            }
            finish_removal(ns, sync_state, journal).await;
            Gate::Removed
        }
        WorkspaceStatus::Suspended => {
            if persisted != Some(WorkspaceTerminal::Suspended) {
                set_terminal(sync_state, WorkspaceTerminal::Suspended).await;
                info!(schema = %config.schema, "workspace suspended — sync stopped, local data untouched");
            }
            Gate::Suspended
        }
        WorkspaceStatus::Active => {
            if persisted == Some(WorkspaceTerminal::Suspended) {
                clear_terminal(sync_state).await;
                info!(schema = %config.schema, "workspace active again — resuming sync");
            }
            Gate::Proceed
        }
        WorkspaceStatus::Unverified => {
            if persisted == Some(WorkspaceTerminal::Suspended) {
                Gate::Suspended
            } else {
                Gate::Proceed
            }
        }
    }
}

/// Record a stop state. Returns whether it was saved; when it was not, the in-memory
/// state is put back, so nothing later can act on a state the disk does not hold.
async fn set_terminal(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    terminal: WorkspaceTerminal,
) -> bool {
    let mut st = sync_state.lock().await;
    let previous = st.workspace_terminal();
    let previous_removal_at = st.removal_at();
    st.set_workspace_terminal(terminal);
    match st.save() {
        Ok(()) => true,
        Err(e) => {
            error!(error = %e, ?terminal, "workspace status: could not persist the stop state");
            match previous {
                Some(p) => st.set_workspace_terminal(p),
                None => st.clear_workspace_terminal(),
            }
            st.restore_removal_at(previous_removal_at);
            false
        }
    }
}

async fn clear_terminal(sync_state: &Arc<Mutex<SyncStateManager>>) {
    let mut st = sync_state.lock().await;
    st.clear_workspace_terminal();
    if let Err(e) = st.save() {
        error!(error = %e, "workspace status: could not persist the resumed state");
    }
}

/// Finish a removal wipe that was left pending, for an unbind that must not strand
/// leftovers. `Ok` when no wipe is pending or it now completed; an error naming the
/// retry when deletions still fail.
pub(super) async fn complete_pending_wipe(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    journal: &Arc<ConflictJournal>,
) -> anyhow::Result<()> {
    // Always the sync service's own handle, as in `wipe_workspace_data`: the deletes
    // must carry the origin the push channel excludes.
    let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(ns));
    complete_pending_wipe_with(&ns, sync_state, journal, |id, version| {
        let ns = ns.clone();
        async move { delete_at_version(&ns, &id, version).await }
    })
    .await
}

async fn complete_pending_wipe_with<D, Fut>(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    journal: &Arc<ConflictJournal>,
    delete: D,
) -> anyhow::Result<()>
where
    D: Fn(String, i64) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    if sync_state.lock().await.workspace_terminal() != Some(WorkspaceTerminal::RemovedPendingWipe) {
        return Ok(());
    }
    let result = wipe_with(ns, sync_state, journal, delete).await;
    record_wipe_outcome(result, sync_state).await;
    restore_seed_after_removal(ns, sync_state).await;
    if sync_state.lock().await.workspace_terminal() == Some(WorkspaceTerminal::RemovedPendingWipe) {
        anyhow::bail!("removal wipe incomplete, retry");
    }
    Ok(())
}

/// Run the wipe and record how it ended.
async fn finish_removal(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    journal: &Arc<ConflictJournal>,
) {
    let result = wipe_workspace_data(ns, sync_state, journal).await;
    record_wipe_outcome(result, sync_state).await;
    restore_seed_after_removal(ns, sync_state).await;
}

/// Once the removal is complete the session that archived the member's seeded person
/// is over: give it back if it was never adopted.
async fn restore_seed_after_removal(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    if sync_state.lock().await.workspace_terminal() == Some(WorkspaceTerminal::Removed) {
        super::seed_adoption::restore_unadopted_seed(ns, sync_state).await;
    }
}

/// Mark the removal complete only if every deletion succeeded. A failed deletion
/// leaves `RemovedPendingWipe`, so the next start retries it.
async fn record_wipe_outcome(
    result: anyhow::Result<WipeReport>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    match result {
        Ok(report) if report.failed == 0 => {
            info!(
                wiped = report.wiped,
                kept = report.kept,
                saved_unsynced = report.saved,
                "removed from the workspace — its data is wiped from this device"
            );
            set_terminal(sync_state, WorkspaceTerminal::Removed).await;
        }
        Ok(report) => warn!(
            wiped = report.wiped,
            failed = report.failed,
            saved_unsynced = report.saved,
            "removal wipe incomplete — it will be retried on the next start"
        ),
        Err(e) => warn!(error = %e, "removal wipe could not start — it will be retried"),
    }
}

// ── The wipe ─────────────────────────────────────────────────────────────────

/// Why a node survives the wipe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeepReason {
    /// The database's settings singleton (device-local, never synced).
    SettingsNode,
    /// The person's own bound person node.
    BoundPerson,
    /// An AI chat. Local-only chats exist nowhere else and are never wiped.
    AiChat,
    /// A schema node: the type system, not workspace content.
    Schema,
    /// Not in the synced-state map and not created after the bind: the person's own
    /// content from before the workspace.
    NotWorkspaceData,
}

/// Why a node is wiped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WipeReason {
    /// The synced-state map records it as synced with the workspace.
    Synced,
    /// Created after the bind and never pushed.
    CreatedWhileBoundNeverSynced,
    /// A pulled row was being written to it when the daemon stopped: the write-ahead
    /// flag of an incoming row is on disk and the pull never settled. The row came from
    /// the workspace, and it keeps the time it was created on the device that wrote it,
    /// so its creation time says nothing about the bind.
    IncomingFromWorkspace,
}

/// The wipe's decision for one node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WipeVerdict {
    Keep(KeepReason),
    Wipe(WipeReason),
}

/// THE wipe-scope predicate. Every deletion the removal makes goes through it.
///
/// Exemptions come first, so nothing below can override them. A node is then wiped
/// only if the synced-state map recorded it, a pulled row was coming to it
/// (`incoming`: the write-ahead flag of a pull that never settled), or it was created at
/// or after `bound_at` and no later than `removed_at` (and, by being outside the map,
/// never reached the cloud). A pulled node keeps the creation time it has in the
/// workspace, which may be before the bind, so only the first two rules find it. With
/// no `bound_at` recorded the last rule selects nothing; the `removed_at` cap keeps a
/// retried wipe from deleting what the person made after the removal.
pub fn wipe_verdict(
    node: &Node,
    synced: &HashSet<String>,
    incoming: &HashSet<String>,
    bound_at: Option<DateTime<Utc>>,
    removed_at: Option<DateTime<Utc>>,
    bound_person: Option<&str>,
) -> WipeVerdict {
    if is_settings_node(&node.id) {
        return WipeVerdict::Keep(KeepReason::SettingsNode);
    }
    if bound_person == Some(node.id.as_str()) {
        return WipeVerdict::Keep(KeepReason::BoundPerson);
    }
    if is_ai_chat_type(&node.node_type) {
        return WipeVerdict::Keep(KeepReason::AiChat);
    }
    if node.node_type == "schema" {
        return WipeVerdict::Keep(KeepReason::Schema);
    }
    if synced.contains(&node.id) {
        return WipeVerdict::Wipe(WipeReason::Synced);
    }
    if incoming.contains(&node.id) {
        return WipeVerdict::Wipe(WipeReason::IncomingFromWorkspace);
    }
    let before_removal = removed_at.is_none_or(|r| node.created_at <= r);
    if before_removal && bound_at.is_some_and(|b| node.created_at >= b) {
        return WipeVerdict::Wipe(WipeReason::CreatedWhileBoundNeverSynced);
    }
    WipeVerdict::Keep(KeepReason::NotWorkspaceData)
}

/// What a wipe did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WipeReport {
    pub wiped: usize,
    pub kept: usize,
    pub failed: usize,
    /// Unsynced notes of the person that are saved in the conflict journal (written by
    /// this pass or found there from an earlier, unfinished one).
    pub saved: usize,
}

/// Delete the workspace's data from the database `ns` serves and reset `sync_state`,
/// the synced-state map of that same database.
///
/// Only [`wipe_verdict`] chooses what goes. Each node is deleted ALONE: the delete
/// removes the node and its edges but not its children, so a kept chat or a
/// pre-bind node under a wiped parent survives as a root instead of being swept away
/// with the parent's subtree. `ns` must be the sync service's own handle (the one
/// whose writes are excluded from the push channel), so the deletions are never
/// pushed to the cloud.
///
/// A node the cloud does not hold (never synced, or edited after its last confirmed
/// version) is written to `journal` BEFORE it is deleted; a node whose journal write
/// fails is kept and counted in `failed`, so the removal stays pending and retries.
/// What the cloud does hold is wiped without a record.
///
/// On full success the synced-state map, both cursors and the collection set are
/// reset, so binding the same workspace again pulls everything afresh. If any
/// deletion fails the state is left as it was and `failed` says so.
pub async fn wipe_workspace_data(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    journal: &Arc<ConflictJournal>,
) -> anyhow::Result<WipeReport> {
    // Always the sync service's own handle, whatever the caller passed: its writes
    // carry the origin the push channel excludes, so the deletes are never sent.
    let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(ns));
    wipe_with(&ns, sync_state, journal, |id, version| {
        let ns = ns.clone();
        async move { delete_at_version(&ns, &id, version).await }
    })
    .await
}

/// [`wipe_workspace_data`] with the single-node delete supplied, so a test can make
/// one deletion fail.
async fn wipe_with<D, Fut>(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    journal: &Arc<ConflictJournal>,
    delete: D,
) -> anyhow::Result<WipeReport>
where
    D: Fn(String, i64) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    // The pull apply and the forced replace take this gate around "check, write, mark".
    // Held for the whole wipe, no pull can land a node (or move a sync mark) between
    // the verdict, the journal write and the delete of the same node.
    let apply_gate = sync_state.lock().await.apply_gate();
    let _apply_step = apply_gate.lock().await;
    let (synced, incoming, bound_at, removed_at, bound_person, workspace) = {
        let st = sync_state.lock().await;
        (
            st.synced_node_ids(),
            st.incoming_node_ids(),
            st.bound_at(),
            st.removal_at(),
            st.local_person_id().map(str::to_owned),
            st.workspace_name().map(str::to_owned),
        )
    };
    let nodes = ns
        .query_nodes(NodeFilter {
            include_archived: true,
            ..NodeFilter::default()
        })
        .await
        .map_err(|e| anyhow::anyhow!("list local nodes: {e}"))?;

    // Everything filed under a node the wipe keeps is kept with it. Walked through
    // `get_children`, so it does not depend on what the default listing hides
    // (chat messages are excluded from it).
    let mut under_kept: HashSet<String> = HashSet::new();
    for node in &nodes {
        let kept_root = node.node_type == "schema"
            || is_ai_chat_type(&node.node_type)
            || is_settings_node(&node.id);
        if !kept_root {
            continue;
        }
        let mut stack = vec![node.id.clone()];
        while let Some(id) = stack.pop() {
            if let Ok(children) = ns.get_children(&id).await {
                for c in children {
                    if under_kept.insert(c.id.clone()) {
                        stack.push(c.id);
                    }
                }
            }
        }
    }

    let saver = NoteSaver {
        ns,
        sync_state,
        journal,
        built_in: BuiltInGate::new(ns.clone()),
        removed_at: removed_at.unwrap_or_else(Utc::now),
        workspace,
    };
    let mut report = WipeReport::default();
    let mut doomed: Vec<(&Node, WipeReason)> = Vec::new();
    for node in &nodes {
        if under_kept.contains(&node.id) {
            report.kept += 1;
            continue;
        }
        match wipe_verdict(
            node,
            &synced,
            &incoming,
            bound_at,
            removed_at,
            bound_person.as_deref(),
        ) {
            WipeVerdict::Keep(_) => report.kept += 1,
            WipeVerdict::Wipe(reason) => doomed.push((node, reason)),
        }
    }

    // Pass 1: save the person's unsynced notes BEFORE anything is deleted, so each
    // one still has its parent to name. A failure here is only logged: pass 2 saves the
    // note again right before deleting it and keeps it if that fails too.
    for (node, reason) in &doomed {
        match saver.save(&node.id, *reason).await {
            Ok(out) => report.saved += usize::from(out.saved),
            Err(e) => {
                warn!(node_id = %node.id, ?reason, error = %e, "removal wipe: the person's unsynced note could not be saved yet");
            }
        }
    }

    // Pass 2: delete. The person may have kept typing since pass 1, so each note is
    // saved again first (a note already saved as it stands is not written twice), and a
    // note that cannot be saved is not deleted.
    for (node, reason) in &doomed {
        let mut outcome: Result<(), String> = Err("not attempted".into());
        for _ in 0..=MAX_SAVE_PASSES {
            let version = match saver.save(&node.id, *reason).await {
                Ok(SaveOutcome { version: None, .. }) => {
                    outcome = Ok(()); // already gone
                    break;
                }
                Ok(SaveOutcome {
                    version: Some(v), ..
                }) => v,
                Err(e) => {
                    outcome = Err(format!("the person's latest edit could not be saved: {e}"));
                    break;
                }
            };
            match delete(node.id.clone(), version).await {
                Ok(()) => {
                    outcome = Ok(());
                    break;
                }
                // Typed into after the save: save the newer text, then try again.
                Err(e) if e.downcast_ref::<NoteMovedBeforeDelete>().is_some() => {
                    outcome = Err("the note kept changing while it was being deleted".into());
                }
                Err(e) => {
                    outcome = Err(format!("delete failed: {e}"));
                    break;
                }
            }
        }
        match outcome {
            Ok(()) => report.wiped += 1,
            Err(why) => {
                report.failed += 1;
                warn!(node_id = %node.id, ?reason, %why, "removal wipe: keeping the note");
            }
        }
    }

    if report.failed == 0 {
        let mut st = sync_state.lock().await;
        st.reset_workspace_data();
        st.save()
            .map_err(|e| anyhow::anyhow!("persist the reset synced-state map: {e}"))?;
        // The held tombstones went with the workspace data, so no held removal is
        // waiting on the protection of its journaled text any more.
        st.release_dropped_held_removals(journal);
    }
    Ok(report)
}

/// The row changed between the last save and the delete: an edit landed in that gap.
#[derive(Debug)]
struct NoteMovedBeforeDelete;

impl std::fmt::Display for NoteMovedBeforeDelete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the note changed after it was saved")
    }
}

impl std::error::Error for NoteMovedBeforeDelete {}

/// Delete one node only if it is still at `version`, the version the journal save
/// (or the cloud-held verdict) was made at. The check runs inside the store, immediately before its delete (the store reads the
/// row and deletes it in the same call, with no caller code in between), so the gap a
/// keystroke can fall into is the store's own read-then-delete, not the whole of a
/// re-read, a classification and a journal write. A row that moved is not deleted:
/// the caller saves the newer text first.
async fn delete_at_version(ns: &Arc<NodeService>, id: &str, version: i64) -> anyhow::Result<()> {
    let rows = ns
        .delete_with_version_check(id, version)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    if rows == 0
        && ns
            .get_node(id)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .is_some()
    {
        return Err(NoteMovedBeforeDelete.into());
    }
    Ok(())
}

/// Most times a note is re-read and saved again because the person kept typing into it
/// while the wipe ran, before the wipe gives up on it and keeps it.
const MAX_SAVE_PASSES: usize = 3;

/// What saving a note needs, fixed for one wipe.
struct NoteSaver<'a> {
    ns: &'a Arc<NodeService>,
    sync_state: &'a Arc<Mutex<SyncStateManager>>,
    journal: &'a Arc<ConflictJournal>,
    built_in: BuiltInGate,
    /// When the removal was detected (stamped on every record).
    removed_at: DateTime<Utc>,
    /// The name of the workspace the database was bound to.
    workspace: Option<String>,
}

impl NoteSaver<'_> {
    async fn save(&self, node_id: &str, reason: WipeReason) -> anyhow::Result<SaveOutcome> {
        save_unsynced_note_with(self, node_id, reason).await
    }
}

/// What one save pass found.
#[derive(Debug, Clone, Copy)]
struct SaveOutcome {
    /// The note is on disk in the journal (now or earlier).
    saved: bool,
    /// The version the note was last read at (the one the verdict and the journal
    /// record describe); `None` when it is already gone.
    version: Option<i64>,
}

/// Save `node_id` to the journal if it is the person's own note and the cloud does not
/// hold what it says. `saved`: the note is on disk in the journal (now or earlier).
/// Not saved: the cloud holds it (or may: see below), it is empty or built in, or it
/// is already gone. `Err`: it could not be classified or written, so the caller
/// must not delete it.
///
/// The cloud is presumed to hold a note unless there is positive local evidence that
/// it does not. A note is "never synced" only when it was created after the bind (the
/// wipe verdict) AND the durable per-node state has no trace of the cloud: no
/// acknowledged push, no pulled landing, no write-ahead flag of an incoming row. A note
/// is "edited since last sync" only when its version is past the version at which
/// this device last held the cloud's text (`confirmed_local_version`, which a version
/// tie the cloud won sets one above the sweep mark). The write-ahead flag counts as the
/// cloud's only while the note still holds exactly the row it announced
/// (`incoming_content`, compared with `merge::same_content`).
async fn save_unsynced_note_with(
    c: &NoteSaver<'_>,
    node_id: &str,
    reason: WipeReason,
) -> anyhow::Result<SaveOutcome> {
    let NoteSaver {
        ns,
        sync_state,
        journal,
        built_in,
        removed_at,
        workspace,
    } = c;
    let mut saved_at_version: Option<i64> = None;
    for _ in 0..=MAX_SAVE_PASSES {
        let Some(node) = ns
            .get_node(node_id)
            .await
            .map_err(|e| anyhow::anyhow!("read the note: {e}"))?
        else {
            return Ok(SaveOutcome {
                saved: saved_at_version.is_some(),
                version: None,
            });
        };
        if saved_at_version == Some(node.version) {
            // Saved at this very version and unchanged since the write.
            return Ok(SaveOutcome {
                saved: true,
                version: Some(node.version),
            });
        }
        let not_saved = SaveOutcome {
            saved: saved_at_version.is_some(),
            version: Some(node.version),
        };
        let (synced_version, confirmed, incoming) = {
            let st = sync_state.lock().await;
            let state = st.get_node_state(node_id);
            (
                state
                    .map(|s| s.last_synced_cloud_version)
                    .filter(|v| *v > 0),
                state.map_or(0, |s| s.confirmed_local_version),
                state
                    .filter(|s| s.incoming_from_cloud)
                    .map(|s| s.incoming_content.clone()),
            )
        };
        if let Some(incoming_content) = incoming {
            // A pulled row whose apply did not settle (the daemon stopped mid-write):
            // the cloud holds it, while the local row still holds the content that was
            // coming. A row flagged and never written (a page that halted before it, or
            // was aborted) or edited here since holds the person's own text: the checks
            // below judge it.
            let cloud_held = incoming_content.is_none_or(|fingerprint| {
                nodespace_sync::merge::same_content(
                    &fingerprint,
                    &nodespace_sync::merge::fingerprint_of_node(&node),
                )
            });
            if cloud_held {
                return Ok(not_saved);
            }
        }
        let why = if confirmed > 0 {
            // The cloud held this note's text at `confirmed`: only a later local
            // version is the person's own.
            if node.version.max(0) as u64 > confirmed {
                UnsyncedReason::EditedSinceLastSync
            } else {
                return Ok(not_saved);
            }
        } else if synced_version.is_some() {
            // A sweep mark without a confirmed local version: the cloud has had this
            // note but we cannot say which local text. Presumed held.
            return Ok(not_saved);
        } else {
            match reason {
                WipeReason::CreatedWhileBoundNeverSynced => UnsyncedReason::NeverSynced,
                // The note no longer holds the row that was coming (the check above): it
                // was changed here after the pull wrote it, or the pull never wrote it and
                // it holds the person's own text.
                WipeReason::IncomingFromWorkspace => UnsyncedReason::EditedSinceLastSync,
                WipeReason::Synced => return Ok(not_saved),
            }
        };
        if !super::apply::has_user_data(&node.content, &node.properties) {
            return Ok(not_saved);
        }
        // A seeded root syncs but is core's: an install creates it for itself, so it is
        // not a note of the person's to save.
        if nodespace_sync::built_in_policy::is_seed_root(&node) {
            return Ok(not_saved);
        }
        match built_in.judge_node(node_id).await {
            BuiltInVerdict::BuiltIn => return Ok(not_saved),
            BuiltInVerdict::Unknown => anyhow::bail!("cannot tell whether the note is built in"),
            BuiltInVerdict::Clear => {}
        }
        let parent_id = ns
            .get_parent(node_id)
            .await
            .map_err(|e| anyhow::anyhow!("read the note's parent: {e}"))?
            .map(|p| p.id);
        let record = UnsyncedNoteAtRemoval {
            node_id: node.id.clone(),
            node_type: node.node_type.clone(),
            content: node.content.clone(),
            properties: node.properties.clone(),
            parent_id,
            mentions: node.mentions.clone(),
            created_at: node.created_at,
            modified_at: node.modified_at,
            local_version: node.version,
            last_synced_version: synced_version.map(|v| v as i64),
            reason: why,
            removed_at: *removed_at,
            workspace: workspace.clone(),
            saved_at: Utc::now(),
        };
        journal
            .record_unsynced_note(&record)
            .map_err(|e| anyhow::anyhow!("write the conflict journal: {e}"))?;
        saved_at_version = Some(node.version);
        // Loop: re-read once more, so an edit made during the write is saved too.
    }
    anyhow::bail!("the note kept changing while it was being saved")
}

// ── Waiting, and the in-session watcher ──────────────────────────────────────

/// How long a stopped session waits before it reads the status again: a suspension
/// polls, a removal is final until the unbind and does not.
pub fn poll_interval(gate: Gate) -> Option<Duration> {
    match gate {
        Gate::Suspended => Some(SUSPENDED_POLL_INTERVAL),
        Gate::Removed | Gate::Proceed => None,
    }
}

/// Park a stopped session. Wakes on cancellation, on a token change (the person
/// signed in again) or, when `poll` is `Some`, after that long. `None` waits for the
/// first two only.
pub async fn park_until_recheck(
    cancel: &CancellationToken,
    token_changed: impl Future<Output = ()>,
    poll: Option<Duration>,
) {
    let timer = async {
        match poll {
            Some(d) => tokio::time::sleep(d).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = cancel.cancelled() => {}
        _ = timer => {}
        _ = token_changed => {}
    }
}

/// Why the watcher woke.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// The access token was refreshed.
    TokenRefresh,
    /// A write was rejected by row-level security.
    RlsRejection,
    /// The five-minute timer.
    Timer,
}

/// What a trigger led to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchOutcome {
    /// Keep watching.
    Continue,
    /// The workspace is suspended or removed: the session must stop.
    Stop(WorkspaceStatus),
}

/// The in-session watcher's inputs.
pub struct StatusWatch {
    pub config: SyncConfig,
    /// The live access token; a change is a refresh.
    pub token_rx: watch::Receiver<String>,
    /// Raised by the push path on a write the database refused.
    pub rls_rejection: Arc<Notify>,
    /// Cancelled to stop the live session when the workspace is no longer active.
    pub stop_session: CancellationToken,
    /// Held while a reconcile runs, so it never overlaps a catch-up cycle.
    pub catch_up_lock: Arc<Mutex<()>>,
    pub ns: Arc<NodeService>,
    pub sync_state: Arc<Mutex<SyncStateManager>>,
}

impl StatusWatch {
    /// Handle one trigger: check the status, then (for a refresh or the timer, and
    /// only on a status just proven `active`) reconcile collection membership.
    ///
    /// The order is the point. A suspended or removed identity reads an EMPTY
    /// `my_collection_ids()`, which taken literally is "access to every collection
    /// lost" and would drop each synced subtree; suspension wipes nothing. Anything
    /// but a proven `active` therefore skips the reconcile outright.
    pub async fn on_trigger(&self, trigger: Trigger) -> WatchOutcome {
        let jwt = self.token_rx.borrow().clone();
        let account = account_match(&jwt, &self.sync_state).await;
        let reading = if account == AccountMatch::Different {
            WorkspaceReading::unverified()
        } else {
            read_workspace_row(&self.config, &jwt).await
        };
        if reading.status == WorkspaceStatus::Active && account == AccountMatch::Same {
            record_workspace_role(&self.sync_state, &reading).await;
        }
        match reading.status {
            status @ (WorkspaceStatus::Suspended | WorkspaceStatus::Removed) => {
                warn!(
                    ?trigger,
                    ?status,
                    "workspace no longer active — stopping the live session"
                );
                self.stop_session.cancel();
                WatchOutcome::Stop(status)
            }
            WorkspaceStatus::Active => {
                if trigger != Trigger::RlsRejection {
                    let _lock = match self.catch_up_lock.try_lock() {
                        Ok(guard) => guard,
                        Err(_) => {
                            // A catch-up cycle holds the lock, possibly for minutes:
                            // the proof of "active" above may be stale by now.
                            let guard = self.catch_up_lock.lock().await;
                            match check_workspace_status(&self.config, &jwt).await {
                                WorkspaceStatus::Active => guard,
                                status
                                @ (WorkspaceStatus::Suspended | WorkspaceStatus::Removed) => {
                                    self.stop_session.cancel();
                                    return WatchOutcome::Stop(status);
                                }
                                WorkspaceStatus::Unverified => return WatchOutcome::Continue,
                            }
                        }
                    };
                    let _ = reconcile_membership(
                        &self.config,
                        &jwt,
                        &self.ns,
                        &self.sync_state,
                        CycleToken::mint(),
                        // No replay ran here, so the local edges are not known to be
                        // complete: the probe alone judges (keep).
                        false,
                    )
                    .await;
                }
                WatchOutcome::Continue
            }
            WorkspaceStatus::Unverified => WatchOutcome::Continue,
        }
    }

    /// Watch until cancelled or the workspace stops being active.
    pub async fn run(mut self, cancel: CancellationToken) {
        let mut last_rls_check: Option<tokio::time::Instant> = None;
        // A fixed schedule: refused-write wake-ups must not keep pushing it back.
        let mut ticker = tokio::time::interval_at(
            tokio::time::Instant::now() + MEMBERSHIP_RECONCILE_INTERVAL,
            MEMBERSHIP_RECONCILE_INTERVAL,
        );
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let trigger = tokio::select! {
                _ = cancel.cancelled() => return,
                changed = self.token_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    Trigger::TokenRefresh
                }
                _ = self.rls_rejection.notified() => {
                    if last_rls_check.is_some_and(|t| t.elapsed() < RLS_RECHECK_MIN_SPACING) {
                        continue;
                    }
                    last_rls_check = Some(tokio::time::Instant::now());
                    Trigger::RlsRejection
                }
                _ = ticker.tick() => Trigger::Timer,
            };
            let outcome = tokio::select! {
                _ = cancel.cancelled() => return,
                o = self.on_trigger(trigger) => o,
            };
            if matches!(outcome, WatchOutcome::Stop(_)) {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration as ChronoDuration;
    use nodespace_core::{InsertPosition, SqliteStore};
    use nodespace_sync::device_local::SETTINGS_NODE_ID;
    use std::sync::Mutex as StdMutex;

    const A: &str = "tenant_a";
    const B: &str = "tenant_b";

    // ── fixtures ────────────────────────────────────────────────────────────

    /// A decodable access token whose subject is `sub`.
    fn jwt_for(sub: &str) -> String {
        use base64::Engine;
        let enc = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        format!(
            "{}.{}.sig",
            enc.encode(r#"{"alg":"none"}"#),
            enc.encode(format!(r#"{{"sub":"{sub}"}}"#))
        )
    }

    /// A stable UUID for a readable fixture name (the store only takes UUID ids).
    fn uid(name: &str) -> String {
        use std::hash::{Hash, Hasher};
        if name == nodespace_sync::device_local::SETTINGS_NODE_ID {
            return name.to_string();
        }
        let mut h = std::collections::hash_map::DefaultHasher::new();
        name.hash(&mut h);
        format!(
            "00000000-0000-4000-8000-{:012x}",
            h.finish() & 0xffff_ffff_ffff
        )
    }

    type Script = dyn Fn(&str) -> (u16, String) + Send + Sync;

    /// A scripted PostgREST stand-in. Serves `script(path-without-query)` and records
    /// every path it was asked for, so a test can assert which calls were (not) made.
    async fn spawn_cloud(script: Arc<Script>) -> (String, Arc<StdMutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let seen_srv = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let script = script.clone();
                let seen = seen_srv.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 1024];
                    let head_end = loop {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let content_length = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + content_length {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let path = head
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("")
                        .split('?')
                        .next()
                        .unwrap_or("")
                        .to_string();
                    seen.lock().unwrap().push(path.clone());
                    let (status, body) = script(&path);
                    let resp = format!(
                        "HTTP/1.1 {status} Scripted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), seen)
    }

    const MEMBERSHIPS: &str = "/rest/v1/rpc/my_tenant_memberships";
    const COLLECTIONS: &str = "/rest/v1/rpc/my_collection_ids";

    fn rows(rows: &[(&str, &str)]) -> String {
        let items: Vec<String> = rows
            .iter()
            .map(|(tenant, status)| {
                format!(
                    r#"{{"tenant":"{tenant}","display_name":"{tenant}","person_node_id":"p","role":"member","status":"{status}","source":"bound"}}"#
                )
            })
            .collect();
        format!("[{}]", items.join(","))
    }

    fn calls(seen: &Arc<StdMutex<Vec<String>>>, path: &str) -> usize {
        seen.lock().unwrap().iter().filter(|p| *p == path).count()
    }

    fn config(base_url: &str, schema: &str) -> SyncConfig {
        SyncConfig {
            base_url: base_url.to_string(),
            anon_key: "anon".into(),
            schema: schema.into(),
            collection: "c0000000-0000-0000-0000-000000000001".into(),
            user_id: "alice".into(),
            worker_host: String::new(),
            #[cfg(debug_assertions)]
            access_token: String::new(),
        }
    }

    struct Db {
        ns: Arc<NodeService>,
        state: Arc<Mutex<SyncStateManager>>,
        journal: Arc<ConflictJournal>,
        dir: tempfile::TempDir,
    }

    impl Db {
        async fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
            let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
                &NodeService::new(&mut store)
                    .await
                    .map_err(|e| e.to_string())
                    .unwrap(),
            ));
            crate::sync_types::declare_state_fixture(&ns).await;
            crate::sync_types::declare_test_fields(&ns).await;
            let state = Arc::new(Mutex::new(
                SyncStateManager::load(dir.path().join("state.json")).unwrap(),
            ));
            let journal = Arc::new(ConflictJournal::at(
                dir.path().join("journal.jsonl"),
                ConflictJournal::DEFAULT_MAX_BYTES,
                nodespace_sync::conflict_journal::notice_channel(),
            ));
            Self {
                ns,
                state,
                journal,
                dir,
            }
        }

        /// A node of `node_type`, created now.
        async fn add(&self, name: &str, node_type: &str) {
            let id = uid(name);
            let properties = if is_ai_chat_type(node_type) {
                serde_json::json!({ "agent": "test-agent" })
            } else {
                serde_json::json!({})
            };
            let node = Node::new_with_id(
                id.clone(),
                node_type.to_string(),
                format!("content of {name}"),
                properties,
            );
            self.ns.create_node(node).await.unwrap();
        }

        async fn child_of(&self, child: &str, parent: &str) {
            self.ns
                .create_parent_edge(&uid(child), &uid(parent), InsertPosition::End)
                .await
                .unwrap();
        }

        async fn synced(&self, id: &str) {
            let mut st = self.state.lock().await;
            st.mark_synced(&uid(id), 3);
            st.confirm_local(&uid(id), 3);
        }

        /// Bind the database to a workspace. Nodes added before this call predate the
        /// bind, nodes added after it were created while bound; the gaps keep the
        /// store's timestamps strictly on either side of the recorded instant.
        async fn bind(&self) {
            tokio::time::sleep(Duration::from_millis(15)).await;
            self.state
                .lock()
                .await
                .set_bound_person_id(&uid("person-me"), "uid-me");
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        async fn has(&self, id: &str) -> bool {
            self.ns.get_node(&uid(id)).await.unwrap().is_some()
        }

        async fn terminal(&self) -> Option<WorkspaceTerminal> {
            self.state.lock().await.workspace_terminal()
        }
    }

    const HOUR: fn() -> ChronoDuration = || ChronoDuration::hours(1);
    const NOW: fn() -> ChronoDuration = || ChronoDuration::zero();

    fn node_with(id: &str, node_type: &str, age: ChronoDuration) -> Node {
        let mut n = Node::new_with_id(
            id.into(),
            node_type.into(),
            String::new(),
            serde_json::json!({}),
        );
        n.created_at = Utc::now() - age;
        n
    }

    // ── the wipe-scope predicate ────────────────────────────────────────────

    #[test]
    fn verdict_wipes_what_the_synced_map_records_and_keeps_every_exemption() {
        let synced: HashSet<String> = ["n-synced", "chat", "settings", "me", "schema-n"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let bound_at = Some(Utc::now() - HOUR());
        let me = Some("me");

        let v = |id: &str, ty: &str, age| {
            wipe_verdict(
                &node_with(id, ty, age),
                &synced,
                &HashSet::new(),
                bound_at,
                None,
                me,
            )
        };
        assert_eq!(
            v("n-synced", "text", HOUR() * 5),
            WipeVerdict::Wipe(WipeReason::Synced)
        );
        // Exempt even though the map records them.
        assert_eq!(
            v("chat", "ai-chat-native", NOW()),
            WipeVerdict::Keep(KeepReason::AiChat)
        );
        assert_eq!(
            v("chat", "ai-chat-pty", NOW()),
            WipeVerdict::Keep(KeepReason::AiChat)
        );
        assert_eq!(
            v("database-settings-singleton", "database-settings", NOW()),
            WipeVerdict::Keep(KeepReason::SettingsNode)
        );
        assert_eq!(
            v("me", "person", NOW()),
            WipeVerdict::Keep(KeepReason::BoundPerson)
        );
        assert_eq!(
            v("schema-n", "schema", NOW()),
            WipeVerdict::Keep(KeepReason::Schema)
        );
    }

    #[test]
    fn verdict_never_synced_nodes_are_wiped_only_when_created_after_the_bind() {
        let synced = HashSet::new();
        let bound_at = Some(Utc::now() - HOUR());
        // Created after the bind, never pushed: the workspace's never-synced node.
        assert_eq!(
            wipe_verdict(
                &node_with("new", "text", NOW()),
                &synced,
                &HashSet::new(),
                bound_at,
                None,
                None
            ),
            WipeVerdict::Wipe(WipeReason::CreatedWhileBoundNeverSynced)
        );
        // Created before the bind: the person's own pre-bind content.
        assert_eq!(
            wipe_verdict(
                &node_with("old", "text", HOUR() * 2),
                &synced,
                &HashSet::new(),
                bound_at,
                None,
                None
            ),
            WipeVerdict::Keep(KeepReason::NotWorkspaceData)
        );
        // A pulled row was coming to it when the daemon stopped: workspace data, however
        // long before the bind it was created on the device that wrote it.
        let incoming: HashSet<String> = ["pulled".to_string()].into();
        assert_eq!(
            wipe_verdict(
                &node_with("pulled", "text", HOUR() * 2),
                &synced,
                &incoming,
                bound_at,
                None,
                None
            ),
            WipeVerdict::Wipe(WipeReason::IncomingFromWorkspace)
        );
        // Created after the removal was applied: a retried wipe leaves it alone.
        let removed_at = Some(Utc::now() - ChronoDuration::minutes(10));
        assert_eq!(
            wipe_verdict(
                &node_with("later", "text", NOW()),
                &synced,
                &HashSet::new(),
                bound_at,
                removed_at,
                None
            ),
            WipeVerdict::Keep(KeepReason::NotWorkspaceData)
        );
        // No bind instant recorded: the second rule selects nothing.
        assert_eq!(
            wipe_verdict(
                &node_with("new", "text", NOW()),
                &synced,
                &HashSet::new(),
                None,
                None,
                None
            ),
            WipeVerdict::Keep(KeepReason::NotWorkspaceData)
        );
    }

    // ── the wipe itself ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn wipe_removes_synced_and_bound_never_synced_nodes_and_keeps_everything_else() {
        let db = Db::new().await;
        // Before the bind: the person's own notes, one of them later pushed.
        db.add("pre-local", "text").await;
        db.add("pre-pushed", "text").await;
        db.synced("pre-pushed").await;
        // The settings singleton is device-local, but even if the map recorded it ...
        assert!(
            db.has(SETTINGS_NODE_ID).await,
            "a fresh database seeds its settings singleton"
        );
        db.synced(SETTINGS_NODE_ID).await;
        db.bind().await;
        // After the bind.
        db.add("ws-parent", "text").await;
        db.synced("ws-parent").await;
        db.add("ws-child", "text").await;
        db.synced("ws-child").await;
        db.child_of("ws-child", "ws-parent").await;
        db.add("ws-draft", "text").await; // created in the workspace, never pushed
        db.add("local-chat", "ai-chat-pty").await;
        // A local-only chat filed UNDER a synced parent must survive the parent's wipe.
        db.add("nested-chat", "ai-chat-native").await;
        db.child_of("nested-chat", "ws-parent").await;
        // The bound person node, recorded as synced (the owner's is pushed at bind).
        db.add("person-me", "text").await;
        db.synced("person-me").await;

        let report = wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        for gone in ["ws-parent", "ws-child", "ws-draft", "pre-pushed"] {
            assert!(!db.has(gone).await, "{gone} came from the workspace");
        }
        for kept in [
            "pre-local",
            SETTINGS_NODE_ID,
            "local-chat",
            "nested-chat",
            "person-me",
        ] {
            assert!(db.has(kept).await, "{kept} must survive the wipe");
        }
        assert_eq!(report.wiped, 4);
        assert_eq!(report.failed, 0);

        // The synced-state map and cursors are reset, the identity stays.
        let st = db.state.lock().await;
        assert!(st.synced_node_ids().is_empty());
        assert_eq!(st.last_sync_cursor(), None);
        assert!(st.known_collections().is_empty());
        assert_eq!(st.bound_person_id(), Some(uid("person-me").as_str()));
    }

    /// The wipe is chosen by the state of the database it was handed, and by nothing
    /// else: another database holding the very same ids is not reached.
    /// The held tombstones go with the workspace data, so the journal protection that
    /// held removals took goes too (a held group would otherwise never expire); a group
    /// that is not held keeps its normal bounds.
    #[tokio::test]
    async fn a_completed_wipe_releases_the_protection_of_held_removals() {
        let db = Db::new().await;
        db.bind().await;
        db.state.lock().await.hold_tombstone("held-root");
        db.journal
            .protect("tombstone:held-root", ["leaf".to_string()])
            .unwrap();
        db.journal.hold("tombstone:held-root").unwrap();
        db.journal
            .protect("other-operation", ["x".to_string()])
            .unwrap();
        // Another database's held removal, in the same journal file.
        db.journal
            .protect("tombstone:other-db-root", ["y".to_string()])
            .unwrap();
        db.journal.hold("tombstone:other-db-root").unwrap();

        wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        assert!(db.state.lock().await.held_tombstones().is_empty());
        assert!(db.journal.protected_in("tombstone:held-root").is_empty());
        assert!(!db.journal.is_held("tombstone:held-root"));
        assert!(
            !db.journal.protected_in("other-operation").is_empty(),
            "a group that is not held is kept"
        );
        assert!(
            db.journal.is_held("tombstone:other-db-root"),
            "another database's held removal is kept"
        );
    }

    #[tokio::test]
    async fn wipe_only_ever_touches_the_database_and_map_it_is_given() {
        let a = Db::new().await;
        let b = Db::new().await;
        for db in [&a, &b] {
            db.bind().await;
            db.add("shared-id", "text").await;
            db.synced("shared-id").await;
            db.add("b-draft", "text").await;
        }
        b.state.lock().await.set_known_collections(vec![uid("c1")]);

        wipe_workspace_data(&a.ns, &a.state, &a.journal)
            .await
            .unwrap();

        assert!(!a.has("shared-id").await);
        assert!(
            b.has("shared-id").await,
            "the other database keeps its node"
        );
        assert!(b.has("b-draft").await);
        let st = b.state.lock().await;
        assert!(
            st.synced_node_ids().contains(&uid("shared-id")),
            "its map is intact"
        );
        assert_eq!(st.known_collections(), [uid("c1")]);
    }

    /// A deletion that fails leaves the synced-state map and cursors alone and the
    /// removal unfinished, so the next start can try again with the map intact.
    #[tokio::test]
    async fn a_failed_deletion_keeps_the_map_and_leaves_the_removal_pending() {
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-ok", "text").await;
        db.synced("ws-ok").await;
        db.add("ws-stuck", "text").await;
        db.synced("ws-stuck").await;
        db.state.lock().await.set_known_collections(vec![uid("c1")]);
        let stuck = uid("ws-stuck");

        let ns = db.ns.clone();
        let report = wipe_with(&db.ns, &db.state, &db.journal, |id, _v| {
            let ns = ns.clone();
            let stuck = stuck.clone();
            async move {
                if id == stuck {
                    anyhow::bail!("disk error");
                }
                ns.delete_node_unchecked(&id)
                    .await
                    .map(|_| ())
                    .map_err(Into::into)
            }
        })
        .await
        .unwrap();

        assert_eq!(report.failed, 1);
        assert!(!db.has("ws-ok").await);
        assert!(db.has("ws-stuck").await);
        {
            let st = db.state.lock().await;
            assert!(
                st.synced_node_ids().contains(&stuck),
                "the map still names it"
            );
            assert_eq!(st.known_collections(), [uid("c1")]);
        }

        record_wipe_outcome(Ok(report), &db.state).await;
        assert_eq!(db.terminal().await, None, "not recorded as complete");
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;
        record_wipe_outcome(Ok(report), &db.state).await;
        assert_eq!(
            db.terminal().await,
            Some(WorkspaceTerminal::RemovedPendingWipe),
            "a partial wipe stays pending"
        );
        record_wipe_outcome(
            Ok(WipeReport {
                failed: 0,
                ..report
            }),
            &db.state,
        )
        .await;
        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
    }

    /// Whatever is filed under a kept chat (or schema node) is kept with it, even a
    /// note made after the bind that never synced, and even a note that the map names.
    #[tokio::test]
    async fn everything_filed_under_a_kept_chat_is_kept() {
        let db = Db::new().await;
        db.bind().await;
        db.add("chat", "ai-chat-native").await;
        db.add("chat-note", "text").await;
        db.child_of("chat-note", "chat").await;
        db.add("chat-subnote", "text").await;
        db.child_of("chat-subnote", "chat-note").await;
        db.synced("chat-subnote").await;
        db.add("outside", "text").await;

        wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        for id in ["chat", "chat-note", "chat-subnote"] {
            assert!(db.has(id).await, "{id} belongs to the kept chat");
        }
        assert!(!db.has("outside").await, "the control node is wiped");
    }

    /// A sign-out clears the bound person id; the person's own node must still survive
    /// a removal that is applied at the next sign-in.
    #[tokio::test]
    async fn the_persons_own_node_survives_a_removal_after_a_sign_out() {
        let db = Db::new().await;
        db.add("person-me", "text").await;
        db.bind().await;
        db.synced("person-me").await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;
        db.state.lock().await.clear_bound_person_id();

        wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        assert!(db.has("person-me").await);
        assert!(!db.has("ws-note").await);
    }

    /// Archive the database's seeded person and record it as the seed the bound session
    /// withheld (what session start does), returning its id.
    async fn archive_recorded_seed(db: &Db) -> String {
        let seed = super::super::bind::local_person(&db.ns)
            .await
            .unwrap()
            .expect("seeded person");
        db.ns
            .update_node(
                &seed.id,
                seed.version,
                nodespace_core::NodeUpdate::new().with_lifecycle_status("archived".to_string()),
            )
            .await
            .unwrap();
        let mut st = db.state.lock().await;
        st.set_bind_record("W", Some(&seed.id));
        st.save().unwrap();
        seed.id
    }

    /// A removal that completes before the seeded person was adopted gives it back when
    /// no workspace person is local.
    #[tokio::test]
    async fn a_completed_removal_gives_back_an_unadopted_seed() {
        let db = Db::new().await;
        db.bind().await;
        let seed = archive_recorded_seed(&db).await;

        finish_removal(&db.ns, &db.state, &db.journal).await;

        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
        let node = db.ns.get_node(&seed).await.unwrap().unwrap();
        assert_eq!(node.lifecycle_status, "active");
    }

    /// With the workspace person kept locally (the wipe keeps the bound person), the
    /// seed is not restored beside it: two active people would share an email.
    #[tokio::test]
    async fn a_removal_keeping_the_workspace_person_leaves_the_seed_archived() {
        let db = Db::new().await;
        db.ns
            .create_node(Node::new_with_id(
                uid("person-me"),
                "person".to_string(),
                String::new(),
                serde_json::json!({ "person": { "email": "member@example.com" } }),
            ))
            .await
            .unwrap();
        db.bind().await;
        let seed = archive_recorded_seed(&db).await;

        finish_removal(&db.ns, &db.state, &db.journal).await;

        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
        assert!(db.has("person-me").await);
        let node = db.ns.get_node(&seed).await.unwrap().unwrap();
        assert_eq!(node.lifecycle_status, "archived");
    }

    /// A wipe retried after a partial failure never deletes what the person made
    /// after the removal was first applied.
    #[tokio::test]
    async fn a_retried_wipe_leaves_notes_made_after_the_removal() {
        let db = Db::new().await;
        db.bind().await;
        db.add("before-removal", "text").await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        db.add("after-removal", "text").await;

        wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        assert!(!db.has("before-removal").await);
        assert!(db.has("after-removal").await);
    }

    /// The wipe's own deletes carry the sync-service origin, which the push channel
    /// excludes, so they are never sent to the cloud; a user delete is (control).
    #[tokio::test]
    async fn the_wipes_deletes_never_reach_the_push_channel() {
        let db = Db::new().await;
        // The clone shares the service's origin-exclusion setting: setting it here is what
        // makes the subscription below skip the sync service's own events.
        let mut origin = (*db.ns).clone();
        origin.set_excluded_event_origin(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID);
        let mut push_rx = db.ns.subscribe_to_events_excluding_origin();
        db.bind().await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;
        db.add("user-note", "text").await;
        let user = Arc::new(db.ns.with_client("user"));
        user.delete_node_unchecked(&uid("user-note")).await.unwrap();

        // Even handed an ordinary (pushed) handle, the wipe deletes as the sync service.
        let plain = Arc::new(db.ns.with_client("user"));
        wipe_workspace_data(&plain, &db.state, &db.journal)
            .await
            .unwrap();

        let mut deleted = Vec::new();
        while let Ok(env) = push_rx.try_recv() {
            if let nodespace_core::DomainEvent::NodeDeleted { id, .. } = env.event {
                deleted.push(id);
            }
        }
        assert_eq!(
            deleted,
            vec![uid("user-note")],
            "only the user's delete is pushed"
        );
    }

    /// Finishing a pending removal wipe deletes as the sync service too, so none of its
    /// deletes reach the push channel even when handed an ordinary handle.
    #[tokio::test]
    async fn a_completed_pending_wipes_deletes_never_reach_the_push_channel() {
        let db = Db::new().await;
        // The clone shares the service's origin-exclusion setting: setting it here is what
        // makes the subscription below skip the sync service's own events.
        let mut origin = (*db.ns).clone();
        origin.set_excluded_event_origin(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID);
        let mut push_rx = db.ns.subscribe_to_events_excluding_origin();
        db.bind().await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;

        let plain = Arc::new(db.ns.with_client("user"));
        complete_pending_wipe(&plain, &db.state, &db.journal)
            .await
            .unwrap();
        assert!(!db.has("ws-note").await);

        let mut deleted = Vec::new();
        while let Ok(env) = push_rx.try_recv() {
            if let nodespace_core::DomainEvent::NodeDeleted { id, .. } = env.event {
                deleted.push(id);
            }
        }
        assert!(
            deleted.is_empty(),
            "the wipe's deletes are never pushed: {deleted:?}"
        );
    }

    /// An active row of the bound account keeps the signed-in person's role for the comment
    /// rule. A row of another account, or one naming another person, keeps nothing; a row
    /// without a role forgets the role kept; a sign-out forgets it too.
    #[tokio::test]
    async fn an_active_row_keeps_the_signed_in_persons_role() {
        let me = uid("person-me");
        let body = Arc::new(StdMutex::new(String::new()));
        let served = body.clone();
        let (base, _seen) =
            spawn_cloud(Arc::new(move |_| (200, served.lock().unwrap().clone()))).await;
        let serve = |person: &str, role: Option<&str>| {
            let role = role.map_or("null".to_string(), |r| format!(r#""{r}""#));
            *body.lock().unwrap() = format!(
                r#"[{{"tenant":"{A}","display_name":"{A}","person_node_id":"{person}","role":{role},"status":"active","source":"bound"}}]"#
            );
        };
        let db = Db::new().await;
        db.bind().await; // bound for uid-me
        let role = || async { db.state.lock().await.workspace_role().cloned() };
        let gate = |sub: &'static str| {
            let config = config(&base, A);
            let db = &db;
            async move { evaluate_gate(&config, &jwt_for(sub), &db.ns, &db.state, &db.journal).await }
        };

        serve(&me, Some("owner"));
        assert_eq!(gate("uid-other").await, Gate::Proceed);
        assert_eq!(role().await, None, "another account's row keeps nothing");
        let unreadable = evaluate_gate(
            &config(&base, A),
            "not-a-token",
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;
        assert_eq!(unreadable, Gate::Proceed);
        assert_eq!(
            role().await,
            None,
            "a row whose account cannot be matched keeps nothing"
        );

        serve("someone-else", Some("owner"));
        assert_eq!(gate("uid-me").await, Gate::Proceed);
        assert_eq!(
            role().await,
            None,
            "a row naming another person keeps nothing"
        );

        serve(&me, Some("owner"));
        assert_eq!(gate("uid-me").await, Gate::Proceed);
        let kept = Some(WorkspaceRole {
            person_id: me.clone(),
            role: "owner".into(),
        });
        assert_eq!(role().await, kept);
        let reloaded = SyncStateManager::load(db.state.lock().await.file_path().to_path_buf())
            .unwrap()
            .workspace_role()
            .cloned();
        assert_eq!(reloaded, kept, "the role is saved");

        serve(&me, None);
        assert_eq!(gate("uid-me").await, Gate::Proceed);
        assert_eq!(role().await, None, "a row without a role forgets it");

        serve(&me, Some("member"));
        gate("uid-me").await;
        assert!(role().await.is_some());
        db.state.lock().await.clear_bound_person_id();
        assert_eq!(role().await, None, "a sign-out forgets it");
    }

    /// A row read for a different signed-in account says nothing about the bound one.
    #[tokio::test]
    async fn another_accounts_removed_row_never_wipes_this_database() {
        let (base, _seen) = spawn_cloud(Arc::new(|_| (200, rows(&[(A, "removed")])))).await;
        let db = Db::new().await;
        db.bind().await; // bound for uid-me
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;

        let other = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-other"),
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;
        assert_eq!(other, Gate::Proceed);
        assert!(db.has("ws-note").await);

        let own = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-me"),
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;
        assert_eq!(own, Gate::Removed);
        assert!(!db.has("ws-note").await);
    }

    /// Without proof the signed-in account is the bound one, a `removed` row is shown
    /// as the stopped state but deletes nothing: a database bound before the account
    /// was recorded, or a token that cannot be read.
    #[tokio::test]
    async fn an_unknown_or_other_account_never_wipes_even_after_a_sign_out() {
        let (base, _seen) = spawn_cloud(Arc::new(|_| (200, rows(&[(A, "removed")])))).await;

        // The account was never recorded (a database bound before it existed).
        let old = Db::new().await;
        old.add("ws-note", "text").await;
        old.synced("ws-note").await;
        let gate = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-other"),
            &old.ns,
            &old.state,
            &old.journal,
        )
        .await;
        assert_eq!(gate, Gate::Removed);
        assert!(
            old.has("ws-note").await,
            "unknown bound account: nothing wiped"
        );
        assert_eq!(old.terminal().await, None);

        // Bound, then signed out (which clears the bound uid): still no wipe for
        // another account or an unreadable token, but the bound account's own does.
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;
        db.state.lock().await.clear_bound_person_id();
        for jwt in [jwt_for("uid-other"), "not-a-jwt".to_string()] {
            evaluate_gate(&config(&base, A), &jwt, &db.ns, &db.state, &db.journal).await;
            assert!(db.has("ws-note").await);
            assert_eq!(db.terminal().await, None);
        }
        let own = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-me"),
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;
        assert_eq!(own, Gate::Removed);
        assert!(!db.has("ws-note").await);
    }

    /// The removal intent must be on disk before anything is deleted: when it cannot
    /// be saved, nothing is wiped and nothing is left pending in memory either.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_removal_whose_intent_cannot_be_saved_deletes_nothing() {
        use std::os::unix::fs::PermissionsExt;
        let (base, _seen) = spawn_cloud(Arc::new(|_| (200, rows(&[(A, "removed")])))).await;
        let db = Db::new().await;
        let state_dir = db.dir.path().join("state-dir");
        std::fs::create_dir(&state_dir).unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(state_dir.join("state.json")).unwrap(),
        ));
        {
            let mut st = state.lock().await;
            st.set_bound_person_id(&uid("person-me"), "uid-me");
            st.mark_synced(&uid("ws-note"), 3);
        }
        db.add("ws-note", "text").await;
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        let gate = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-me"),
            &db.ns,
            &state,
            &db.journal,
        )
        .await;

        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(gate, Gate::Removed);
        assert!(db.has("ws-note").await, "no intent on disk, no deletion");
        assert_eq!(state.lock().await.workspace_terminal(), None);
    }

    /// An unbind finishes an unfinished wipe, or refuses with a retry message; it never
    /// resets the map over leftovers.
    #[tokio::test]
    async fn completing_a_pending_wipe_fails_loudly_then_succeeds_on_retry() {
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-stuck", "text").await;
        db.synced("ws-stuck").await;
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;

        let err = complete_pending_wipe_with(&db.ns, &db.state, &db.journal, |_, _| async {
            anyhow::bail!("disk error")
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("removal wipe incomplete, retry"));
        assert!(db.has("ws-stuck").await);
        assert_eq!(
            db.terminal().await,
            Some(WorkspaceTerminal::RemovedPendingWipe)
        );
        assert!(db
            .state
            .lock()
            .await
            .synced_node_ids()
            .contains(&uid("ws-stuck")));

        complete_pending_wipe(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();
        assert!(!db.has("ws-stuck").await);
        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
        // Nothing pending: a no-op.
        complete_pending_wipe(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();
    }

    /// A pulled row whose apply the gate declined was never recorded as synced and
    /// the local row predates the bind, so a removal keeps it. Pinned as the current
    /// behaviour: the wipe selects only what the map records or what was created
    /// while bound.
    #[test]
    fn a_pulled_row_whose_apply_was_declined_survives_a_removal() {
        let synced = HashSet::new();
        let bound_at = Some(Utc::now());
        assert_eq!(
            wipe_verdict(
                &node_with("declined", "text", HOUR()),
                &synced,
                &HashSet::new(),
                bound_at,
                None,
                None
            ),
            WipeVerdict::Keep(KeepReason::NotWorkspaceData)
        );
    }

    /// The catch-up lock can be held for minutes; the proof of "active" read before
    /// waiting for it must be read again, or the reconcile runs on a stale answer.
    #[tokio::test]
    async fn the_reconcile_rechecks_the_status_after_waiting_for_the_lock() {
        let reads = Arc::new(StdMutex::new(0usize));
        let counter = reads.clone();
        let (base, seen) = spawn_cloud(Arc::new(move |p| match p {
            MEMBERSHIPS => {
                let mut n = counter.lock().unwrap();
                *n += 1;
                // Active for the first read, suspended from then on.
                (
                    200,
                    rows(&[(A, if *n == 1 { "active" } else { "suspended" })]),
                )
            }
            COLLECTIONS => (200, format!(r#"["{}"]"#, uid("coll-1"))),
            _ => (200, "[]".into()),
        }))
        .await;
        let db = Db::new().await;
        two_known_collections(&db).await;
        let (w, _tx, stop) = watch_for(&base, &db);
        let w = Arc::new(w);
        let held = w.catch_up_lock.clone().lock_owned().await;
        let task = {
            let w = w.clone();
            tokio::spawn(async move { w.on_trigger(Trigger::Timer).await })
        };
        wait_for(|| calls(&seen, MEMBERSHIPS) == 1).await;
        drop(held);

        let outcome = task.await.unwrap();

        assert!(matches!(outcome, WatchOutcome::Stop(_)), "{outcome:?}");
        assert_eq!(
            calls(&seen, COLLECTIONS),
            0,
            "no reconcile on the stale proof"
        );
        assert!(stop.is_cancelled());
        assert!(db.has("coll-2").await);
    }

    // ── the gate ────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn removed_wipes_stops_and_stays_removed_without_asking_again() {
        let (base, seen) = spawn_cloud(Arc::new(|p| match p {
            MEMBERSHIPS => (200, rows(&[(A, "removed")])),
            _ => (500, "unexpected".into()),
        }))
        .await;
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;
        db.add("local-chat", "ai-chat-pty").await;

        let gate = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-me"),
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;

        assert_eq!(gate, Gate::Removed);
        assert!(!db.has("ws-note").await);
        assert!(db.has("local-chat").await);
        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
        assert_eq!(calls(&seen, MEMBERSHIPS), 1);

        // Final until the unbind: a second evaluation needs no network.
        let again = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-me"),
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;
        assert_eq!(again, Gate::Removed);
        assert_eq!(calls(&seen, MEMBERSHIPS), 1);
    }

    /// A crash between "record the removal" and "finish the wipe" is finished on the
    /// next start, offline.
    #[tokio::test]
    async fn an_interrupted_removal_is_finished_without_the_network() {
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;
        {
            let mut st = db.state.lock().await;
            st.set_workspace_terminal(WorkspaceTerminal::RemovedPendingWipe);
            st.save().unwrap();
        }
        // An address nothing listens on: any network use would fail loudly.
        let gate = evaluate_gate(
            &config("http://127.0.0.1:1", A),
            "jwt",
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;
        assert_eq!(gate, Gate::Removed);
        assert!(!db.has("ws-note").await);
        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
    }

    #[tokio::test]
    async fn suspended_stops_sync_and_wipes_nothing() {
        let (base, _seen) = spawn_cloud(Arc::new(|p| match p {
            MEMBERSHIPS => (200, rows(&[(A, "suspended")])),
            _ => (500, "unexpected".into()),
        }))
        .await;
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;
        db.add("ws-draft", "text").await;
        db.add("local-chat", "ai-chat-native").await;
        db.state.lock().await.set_known_collections(vec![uid("c1")]);

        let gate = evaluate_gate(&config(&base, A), "jwt", &db.ns, &db.state, &db.journal).await;

        assert_eq!(gate, Gate::Suspended);
        for id in ["ws-note", "ws-draft", "local-chat"] {
            assert!(db.has(id).await, "suspension deletes nothing: {id}");
        }
        let st = db.state.lock().await;
        assert!(
            st.synced_node_ids().contains(&uid("ws-note")),
            "the map is kept"
        );
        assert_eq!(st.known_collections(), [uid("c1")]);
        assert_eq!(st.workspace_terminal(), Some(WorkspaceTerminal::Suspended));
    }

    /// Suspension survives a restart: with the server unreachable the persisted state
    /// keeps sync stopped, and only a row that reads `active` resumes it.
    #[tokio::test]
    async fn suspension_survives_a_restart_and_resumes_only_on_an_active_row() {
        let answer = Arc::new(StdMutex::new((200u16, rows(&[(A, "suspended")]))));
        let served = answer.clone();
        let (base, _seen) = spawn_cloud(Arc::new(move |p| {
            if p == MEMBERSHIPS {
                served.lock().unwrap().clone()
            } else {
                (500, "unexpected".into())
            }
        }))
        .await;
        let db = Db::new().await;
        db.bind().await;
        assert_eq!(
            evaluate_gate(&config(&base, A), "jwt", &db.ns, &db.state, &db.journal).await,
            Gate::Suspended
        );

        // "Restart": the state is read back from disk; the server now fails.
        let reloaded = Arc::new(Mutex::new(
            SyncStateManager::load(db.dir.path().join("state.json")).unwrap(),
        ));
        *answer.lock().unwrap() = (503, "down".into());
        assert_eq!(
            evaluate_gate(&config(&base, A), "jwt", &db.ns, &reloaded, &db.journal).await,
            Gate::Suspended,
            "an outage must not resume a suspended session"
        );

        // Reactivated: the polled row reads active and the session resumes.
        *answer.lock().unwrap() = (200, rows(&[(A, "active")]));
        assert_eq!(
            evaluate_gate(&config(&base, A), "jwt", &db.ns, &reloaded, &db.journal).await,
            Gate::Proceed
        );
        assert_eq!(reloaded.lock().await.workspace_terminal(), None);
    }

    #[tokio::test]
    async fn an_outage_or_an_unknown_row_never_wipes_or_stops_a_healthy_session() {
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-note", "text").await;
        db.synced("ws-note").await;

        // The server errors.
        let (down, _) = spawn_cloud(Arc::new(|_| (500, "boom".into()))).await;
        assert_eq!(
            evaluate_gate(&config(&down, A), "jwt", &db.ns, &db.state, &db.journal).await,
            Gate::Proceed
        );
        // The workspace is missing from the answer.
        let (other, _) = spawn_cloud(Arc::new(|_| (200, rows(&[(B, "removed")])))).await;
        assert_eq!(
            evaluate_gate(&config(&other, A), "jwt", &db.ns, &db.state, &db.journal).await,
            Gate::Proceed
        );
        // A status this build does not know.
        let (odd, _) = spawn_cloud(Arc::new(|_| (200, rows(&[(A, "frozen")])))).await;
        assert_eq!(
            evaluate_gate(&config(&odd, A), "jwt", &db.ns, &db.state, &db.journal).await,
            Gate::Proceed
        );
        assert!(db.has("ws-note").await);
        assert_eq!(db.terminal().await, None);
    }

    /// One answer, two workspaces: a removal in one leaves the other (its own
    /// database and map) untouched.
    #[tokio::test]
    async fn mixed_rows_apply_per_workspace() {
        let (base, _seen) = spawn_cloud(Arc::new(|p| match p {
            MEMBERSHIPS => (200, rows(&[(A, "removed"), (B, "active")])),
            _ => (500, "unexpected".into()),
        }))
        .await;
        let db_a = Db::new().await;
        let db_b = Db::new().await;
        for db in [&db_a, &db_b] {
            db.bind().await;
            db.add("note", "text").await;
            db.synced("note").await;
        }

        assert_eq!(
            evaluate_gate(
                &config(&base, A),
                &jwt_for("uid-me"),
                &db_a.ns,
                &db_a.state,
                &db_a.journal
            )
            .await,
            Gate::Removed
        );
        assert_eq!(
            evaluate_gate(
                &config(&base, B),
                "jwt",
                &db_b.ns,
                &db_b.state,
                &db_b.journal
            )
            .await,
            Gate::Proceed
        );
        assert!(!db_a.has("note").await);
        assert!(db_b.has("note").await);
        assert_eq!(db_b.terminal().await, None);
    }

    // ── cadence ─────────────────────────────────────────────────────────────

    #[test]
    fn only_a_suspension_polls_and_it_polls_every_five_minutes() {
        assert_eq!(SUSPENDED_POLL_INTERVAL, Duration::from_secs(300));
        assert_eq!(MEMBERSHIP_RECONCILE_INTERVAL, Duration::from_secs(300));
        assert_eq!(
            poll_interval(Gate::Suspended),
            Some(Duration::from_secs(300))
        );
        assert_eq!(poll_interval(Gate::Removed), None);
        assert_eq!(poll_interval(Gate::Proceed), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_parked_suspension_wakes_after_exactly_five_minutes() {
        let cancel = CancellationToken::new();
        let park = park_until_recheck(
            &cancel,
            std::future::pending::<()>(),
            poll_interval(Gate::Suspended),
        );
        tokio::pin!(park);
        assert!(futures::poll!(park.as_mut()).is_pending(), "parks at once");
        tokio::time::advance(Duration::from_secs(299)).await;
        assert!(
            futures::poll!(park.as_mut()).is_pending(),
            "still parked at 4m59s"
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(
            futures::poll!(park.as_mut()).is_ready(),
            "re-reads the status at 5 minutes"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_parked_removal_never_polls_but_wakes_on_sign_in_or_cancel() {
        let cancel = CancellationToken::new();
        let (signed_in, signed_in_rx) = tokio::sync::oneshot::channel::<()>();
        let park = park_until_recheck(
            &cancel,
            async {
                let _ = signed_in_rx.await;
            },
            poll_interval(Gate::Removed),
        );
        tokio::pin!(park);
        assert!(futures::poll!(park.as_mut()).is_pending(), "parks at once");
        tokio::time::advance(Duration::from_secs(24 * 3600)).await;
        assert!(
            futures::poll!(park.as_mut()).is_pending(),
            "a removal has no timer"
        );
        signed_in.send(()).unwrap();
        assert!(futures::poll!(park.as_mut()).is_ready());
    }

    // ── reconcile ordering ──────────────────────────────────────────────────

    /// Two collections, each with a child, both recorded as known.
    async fn two_known_collections(db: &Db) {
        for (c, child) in [("coll-1", "kid-1"), ("coll-2", "kid-2")] {
            db.add(c, "text").await;
            db.add(child, "text").await;
            db.child_of(child, c).await;
        }
        db.state
            .lock()
            .await
            .set_known_collections(vec![uid("coll-1"), uid("coll-2")]);
    }

    fn watch_for(base: &str, db: &Db) -> (StatusWatch, watch::Sender<String>, CancellationToken) {
        let (token_tx, token_rx) = watch::channel("jwt".to_string());
        let stop = CancellationToken::new();
        let w = StatusWatch {
            config: config(base, A),
            token_rx,
            rls_rejection: Arc::new(Notify::new()),
            stop_session: stop.clone(),
            catch_up_lock: Arc::new(Mutex::new(())),
            ns: db.ns.clone(),
            sync_state: db.state.clone(),
        };
        (w, token_tx, stop)
    }

    fn collections_cloud(status: &'static str) -> Arc<Script> {
        Arc::new(move |p| match p {
            MEMBERSHIPS => (200, rows(&[(A, status)])),
            // The caller keeps only the first collection.
            COLLECTIONS => (200, format!(r#"["{}"]"#, uid("coll-1"))),
            "/rest/v1/nodes" => (200, format!(r#"[{{"id":"{}"}}]"#, uid("coll-1"))),
            _ => (200, "[]".into()),
        })
    }

    /// The control: on a proven-active row the reconcile does run and does drop the
    /// subtree of a collection the person really lost. Without this the suspension
    /// tests below could pass on a reconcile that never works.
    #[tokio::test]
    async fn an_active_workspace_reconciles_and_drops_a_lost_collection() {
        let (base, seen) = spawn_cloud(collections_cloud("active")).await;
        let db = Db::new().await;
        two_known_collections(&db).await;
        let (w, _tx, stop) = watch_for(&base, &db);

        assert_eq!(w.on_trigger(Trigger::Timer).await, WatchOutcome::Continue);

        assert_eq!(calls(&seen, COLLECTIONS), 1, "the reconcile ran");
        assert!(db.has("coll-1").await && db.has("kid-1").await);
        assert!(!db.has("coll-2").await && !db.has("kid-2").await);
        assert!(!stop.is_cancelled());
    }

    /// The architect's open risk: a suspended or removed identity must never be read
    /// as "lost every collection". The status check comes first and the reconcile is
    /// skipped outright, so no subtree is dropped and the known set is not touched.
    #[tokio::test]
    async fn a_suspended_or_removed_workspace_never_runs_the_reconcile_or_drops_a_subtree() {
        for status in ["suspended", "removed"] {
            let (base, seen) = spawn_cloud(collections_cloud(status)).await;
            let db = Db::new().await;
            two_known_collections(&db).await;
            let (w, _tx, stop) = watch_for(&base, &db);

            for trigger in [Trigger::Timer, Trigger::TokenRefresh] {
                let outcome = w.on_trigger(trigger).await;
                assert!(
                    matches!(outcome, WatchOutcome::Stop(_)),
                    "{status}: {outcome:?}"
                );
            }

            assert_eq!(
                calls(&seen, COLLECTIONS),
                0,
                "{status}: reconcile must not run"
            );
            for id in ["coll-1", "kid-1", "coll-2", "kid-2"] {
                assert!(db.has(id).await, "{status}: {id} must survive");
            }
            assert_eq!(
                db.state.lock().await.known_collections(),
                [uid("coll-1"), uid("coll-2")]
            );
            assert!(stop.is_cancelled(), "{status}: the live session is stopped");
        }
    }

    #[tokio::test]
    async fn an_outage_skips_the_reconcile_without_stopping_the_session() {
        let (base, seen) = spawn_cloud(Arc::new(|p| match p {
            MEMBERSHIPS => (503, "down".into()),
            _ => (200, r#"[]"#.into()),
        }))
        .await;
        let db = Db::new().await;
        two_known_collections(&db).await;
        let (w, _tx, stop) = watch_for(&base, &db);

        assert_eq!(w.on_trigger(Trigger::Timer).await, WatchOutcome::Continue);
        assert_eq!(calls(&seen, COLLECTIONS), 0);
        assert!(!stop.is_cancelled());
        assert!(db.has("coll-2").await);
    }

    #[tokio::test]
    async fn a_refused_write_checks_the_status_but_does_not_reconcile() {
        let (base, seen) = spawn_cloud(collections_cloud("active")).await;
        let db = Db::new().await;
        two_known_collections(&db).await;
        let (w, _tx, _stop) = watch_for(&base, &db);

        assert_eq!(
            w.on_trigger(Trigger::RlsRejection).await,
            WatchOutcome::Continue
        );
        assert_eq!(calls(&seen, MEMBERSHIPS), 1);
        assert_eq!(calls(&seen, COLLECTIONS), 0);
    }

    /// The catch-up cycle (connect and gap recovery) obeys the same ordering: on a
    /// stopped workspace it replays, reconciles and persists nothing.
    #[tokio::test]
    async fn a_catch_up_cycle_on_a_suspended_workspace_does_nothing() {
        use super::super::reconnect::run_catch_up_cycle;
        let (base, seen) = spawn_cloud(collections_cloud("suspended")).await;
        let db = Db::new().await;
        two_known_collections(&db).await;
        let (progress_tx, _rx) = watch::channel(String::new());

        let completed = run_catch_up_cycle(
            &config(&base, A),
            "jwt",
            &db.ns,
            &db.state,
            &progress_tx,
            &super::super::apply::LiveEdges::empty(),
        )
        .await;

        assert!(!completed);
        assert_eq!(
            *seen.lock().unwrap(),
            vec![MEMBERSHIPS.to_string()],
            "only the status was read: no replay, no reconcile"
        );
        assert!(db.has("coll-2").await);
        assert_eq!(db.state.lock().await.last_sync_cursor(), None);
    }

    /// A workspace without cloud migration 49 refuses the node replay for the author columns:
    /// the catch-up names it on the status pill, and a later cycle whose replay goes through
    /// takes the notice away.
    #[tokio::test]
    async fn a_catch_up_names_a_missing_migration_49_until_a_replay_goes_through() {
        use super::super::reconnect::run_catch_up_cycle;
        let missing: Arc<Script> = Arc::new(move |p| {
            match p {
            MEMBERSHIPS => (200, rows(&[(A, "active")])),
            COLLECTIONS => (200, format!(r#"["{}"]"#, uid("coll-1"))),
            "/rest/v1/nodes" => (
                400,
                r#"{"code":"42703","details":null,"hint":null,"message":"column nodes.created_by_person does not exist"}"#.into(),
            ),
            _ => (200, "[]".into()),
        }
        });
        let db = Db::new().await;
        two_known_collections(&db).await;
        let (progress_tx, _rx) = watch::channel(String::new());
        let live = super::super::apply::LiveEdges::empty();

        let (base, _seen) = spawn_cloud(missing).await;
        assert!(
            !run_catch_up_cycle(
                &config(&base, A),
                "jwt",
                &db.ns,
                &db.state,
                &progress_tx,
                &live
            )
            .await
        );
        let notice = db.state.lock().await.status_notice().unwrap_or_default();
        assert!(
            notice.contains(nodespace_sync::pull::replay::MISSING_AUTHOR_COLUMNS),
            "{notice}"
        );

        // Once applied: the workspace's nodes are read again (none are new here).
        let applied: Arc<Script> = Arc::new(move |p| match p {
            MEMBERSHIPS => (200, rows(&[(A, "active")])),
            COLLECTIONS => (200, format!(r#"["{}"]"#, uid("coll-1"))),
            _ => (200, "[]".into()),
        });
        let (base, _seen) = spawn_cloud(applied).await;
        run_catch_up_cycle(
            &config(&base, A),
            "jwt",
            &db.ns,
            &db.state,
            &progress_tx,
            &live,
        )
        .await;
        let notice = db.state.lock().await.status_notice().unwrap_or_default();
        assert!(
            !notice.contains(nodespace_sync::pull::replay::MISSING_AUTHOR_COLUMNS),
            "{notice}"
        );
    }

    // ── the running watcher ─────────────────────────────────────────────────

    async fn wait_for(mut cond: impl FnMut() -> bool) {
        for _ in 0..200 {
            if cond() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("condition not reached in time");
    }

    #[tokio::test]
    async fn the_watcher_checks_after_a_token_refresh_and_stops_the_session_when_removed() {
        let (base, seen) = spawn_cloud(Arc::new(|p| match p {
            MEMBERSHIPS => (200, rows(&[(A, "removed")])),
            _ => (200, "[]".into()),
        }))
        .await;
        let db = Db::new().await;
        let (w, token_tx, stop) = watch_for(&base, &db);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(w.run(cancel.clone()));

        assert_eq!(calls(&seen, MEMBERSHIPS), 0, "no check before a trigger");
        token_tx.send("refreshed-jwt".into()).unwrap();
        wait_for(|| stop.is_cancelled()).await;
        assert_eq!(calls(&seen, MEMBERSHIPS), 1);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn the_watcher_checks_on_a_refused_write_and_not_more_than_once_a_minute() {
        let (base, seen) = spawn_cloud(Arc::new(|p| match p {
            MEMBERSHIPS => (200, rows(&[(A, "active")])),
            _ => (200, "[]".into()),
        }))
        .await;
        let db = Db::new().await;
        let (w, _token_tx, _stop) = watch_for(&base, &db);
        let rls = w.rls_rejection.clone();
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(w.run(cancel.clone()));

        rls.notify_one();
        wait_for(|| calls(&seen, MEMBERSHIPS) == 1).await;
        // A burst of further refusals inside the spacing window costs no further check.
        for _ in 0..3 {
            rls.notify_one();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(calls(&seen, MEMBERSHIPS), 1);

        cancel.cancel();
        handle.await.unwrap();
    }

    // ── rebinding after a removal ───────────────────────────────────────────

    /// "Sign out and unbind" (an unbind) lifts the removal; a re-admitted person then
    /// binds again and the gate lets the session run.
    #[tokio::test]
    async fn an_unbind_lifts_a_removal_so_a_readmitted_person_can_bind_again() {
        let (base, _seen) = spawn_cloud(Arc::new(|p| match p {
            MEMBERSHIPS => (200, rows(&[(A, "active")])),
            _ => (500, "unexpected".into()),
        }))
        .await;
        let db = Db::new().await;
        db.bind().await;
        {
            let mut st = db.state.lock().await;
            st.set_workspace_terminal(WorkspaceTerminal::Removed);
            st.save().unwrap();
        }
        // Still removed even though the server now says active: the unbind comes first.
        assert_eq!(
            evaluate_gate(&config(&base, A), "jwt", &db.ns, &db.state, &db.journal).await,
            Gate::Removed
        );

        {
            let mut st = db.state.lock().await;
            st.clear_workspace_binding();
            st.save().unwrap();
        }
        assert_eq!(
            evaluate_gate(&config(&base, A), "jwt", &db.ns, &db.state, &db.journal).await,
            Gate::Proceed
        );
        let st = db.state.lock().await;
        assert_eq!(st.bound_person_id(), None);
        assert_eq!(st.bound_at(), None);
    }

    // ── the person's own unsynced notes are saved before the wipe ───────────

    use nodespace_core::NodeUpdate;
    use nodespace_sync::conflict_journal::{notice_channel, ConflictCause};

    impl Db {
        async fn add_with(&self, name: &str, content: &str, properties: serde_json::Value) {
            let node = Node::new_with_id(uid(name), "text".into(), content.into(), properties);
            self.ns.create_node(node).await.unwrap();
        }

        /// A journal at `path` with the default cap.
        fn journal_at(path: std::path::PathBuf) -> Arc<ConflictJournal> {
            Arc::new(ConflictJournal::at(
                path,
                ConflictJournal::DEFAULT_MAX_BYTES,
                notice_channel(),
            ))
        }

        async fn removed_cloud() -> String {
            spawn_cloud(Arc::new(|p| match p {
                MEMBERSHIPS => (200, rows(&[(A, "removed")])),
                _ => (500, "unexpected".into()),
            }))
            .await
            .0
        }
    }

    /// The person wrote a note after the bind that the cloud never confirmed (its push
    /// was refused): the removal saves it in the journal, then wipes it, and wipes the
    /// synced notes WITHOUT a record. The journal holds none of the workspace's text.
    #[tokio::test]
    async fn removal_saves_the_unsynced_note_then_wipes_and_journals_nothing_the_cloud_holds() {
        let base = Db::removed_cloud().await;
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-parent", "text").await;
        db.synced("ws-parent").await;
        db.add_with("theirs", "text the cloud has", serde_json::json!({}))
            .await;
        db.synced("theirs").await;
        db.add_with(
            "mine",
            "a note I wrote after the cloud stopped taking my writes",
            serde_json::json!({"mood": "tired"}),
        )
        .await;
        db.child_of("mine", "ws-parent").await;
        db.state.lock().await.set_bind_record("Acme", None);
        let mut notices = db.journal.subscribe();

        let gate = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-me"),
            &db.ns,
            &db.state,
            &db.journal,
        )
        .await;

        assert_eq!(gate, Gate::Removed);
        assert!(!db.has("mine").await && !db.has("theirs").await && !db.has("ws-parent").await);
        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
        let saved = db.journal.read_unsynced_notes();
        assert_eq!(saved.len(), 1, "only the unsynced note is saved: {saved:?}");
        let n = &saved[0];
        assert_eq!(n.node_id, uid("mine"));
        assert_eq!(n.node_type, "text");
        assert_eq!(
            n.content,
            "a note I wrote after the cloud stopped taking my writes"
        );
        assert_eq!(n.properties["text"]["mood"], "tired");
        assert_eq!(n.parent_id.as_deref(), Some(uid("ws-parent").as_str()));
        assert_eq!(n.reason, UnsyncedReason::NeverSynced);
        assert_eq!(n.workspace.as_deref(), Some("Acme"));
        assert_eq!(n.last_synced_version, None);
        assert!(n.removed_at <= n.saved_at && n.created_at <= n.modified_at);
        // Privacy: nothing the cloud holds is on this device's journal.
        let raw = std::fs::read_to_string(db.journal.path()).unwrap();
        assert!(!raw.contains("text the cloud has") && !raw.contains("content of ws-parent"));
        assert_eq!(raw.lines().count(), 1);
        // One notice, with the new cause, per saved note.
        let notice = notices.try_recv().unwrap();
        assert_eq!(notice.cause, ConflictCause::UnsyncedAtRemoval);
        assert_eq!(notice.node_id, uid("mine"));
        assert!(notices.try_recv().is_err());
    }

    /// A note that is in the synced-state map but was edited after its last confirmed
    /// version holds text the cloud lacks: saved. The same note unedited is not.
    #[tokio::test]
    async fn an_edit_made_after_the_last_confirmed_version_is_saved_the_confirmed_text_is_not() {
        let db = Db::new().await;
        db.bind().await;
        db.add_with("edited", "version the cloud has", serde_json::json!({}))
            .await;
        db.add_with("untouched", "text the cloud has", serde_json::json!({}))
            .await;
        for id in ["edited", "untouched"] {
            let mut st = db.state.lock().await;
            st.mark_synced(&uid(id), 1);
            st.confirm_local(&uid(id), 1);
        }
        let v = db
            .ns
            .get_node(&uid("edited"))
            .await
            .unwrap()
            .unwrap()
            .version;
        db.ns
            .update_node(
                &uid("edited"),
                v,
                NodeUpdate {
                    content: Some("version I typed offline".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let report = wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        assert_eq!((report.wiped, report.failed, report.saved), (2, 0, 1));
        assert!(!db.has("edited").await && !db.has("untouched").await);
        let saved = db.journal.read_unsynced_notes();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].content, "version I typed offline");
        assert_eq!(saved[0].reason, UnsyncedReason::EditedSinceLastSync);
        assert_eq!(saved[0].last_synced_version, Some(1));
        assert!(!std::fs::read_to_string(db.journal.path())
            .unwrap()
            .contains("text the cloud has"));
    }

    /// Fail closed: when the journal cannot be written the note is KEPT, the wipe is
    /// reported incomplete and stays pending; the synced notes are still wiped. Once
    /// the journal works the retry saves the note and finishes.
    #[tokio::test]
    async fn a_note_whose_journal_write_failed_is_kept_and_the_wipe_stays_pending() {
        let base = Db::removed_cloud().await;
        let db = Db::new().await;
        db.bind().await;
        db.add("theirs", "text").await;
        db.synced("theirs").await;
        db.add_with("mine", "only copy", serde_json::json!({}))
            .await;
        // A journal whose directory is a regular file cannot be written.
        let blocker = db.dir.path().join("blocker");
        std::fs::write(&blocker, "x").unwrap();
        let broken = Db::journal_at(blocker.join("j.jsonl"));

        let gate = evaluate_gate(
            &config(&base, A),
            &jwt_for("uid-me"),
            &db.ns,
            &db.state,
            &broken,
        )
        .await;

        assert_eq!(gate, Gate::Removed);
        assert!(db.has("mine").await, "an unsaved note is never deleted");
        assert!(!db.has("theirs").await);
        assert_eq!(
            db.terminal().await,
            Some(WorkspaceTerminal::RemovedPendingWipe)
        );
        assert!(complete_pending_wipe(&db.ns, &db.state, &broken)
            .await
            .unwrap_err()
            .to_string()
            .contains("removal wipe incomplete, retry"));
        assert!(db.has("mine").await);

        complete_pending_wipe(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();
        assert!(!db.has("mine").await);
        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
        assert_eq!(db.journal.read_unsynced_notes()[0].content, "only copy");
    }

    /// A retry of an unfinished wipe does not save a note twice (nor announce it twice).
    #[tokio::test]
    async fn a_retried_wipe_does_not_save_the_same_note_twice() {
        let db = Db::new().await;
        db.bind().await;
        db.add_with("mine", "saved once", serde_json::json!({}))
            .await;
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;
        let mut notices = db.journal.subscribe();
        let stuck = uid("mine");

        // The note is saved, then its delete fails.
        complete_pending_wipe_with(&db.ns, &db.state, &db.journal, move |id, _v| {
            let stuck = stuck.clone();
            async move {
                if id == stuck {
                    anyhow::bail!("disk error")
                }
                Ok(())
            }
        })
        .await
        .unwrap_err();
        assert!(db.has("mine").await);
        assert_eq!(db.journal.read_unsynced_notes().len(), 1);

        complete_pending_wipe(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        assert!(!db.has("mine").await);
        assert_eq!(
            db.journal.read_unsynced_notes().len(),
            1,
            "saved exactly once"
        );
        assert_eq!(
            std::fs::read_to_string(db.journal.path())
                .unwrap()
                .lines()
                .count(),
            1
        );
        assert!(notices.try_recv().is_ok());
        assert!(notices.try_recv().is_err(), "announced exactly once");
        assert_eq!(db.terminal().await, Some(WorkspaceTerminal::Removed));
    }

    /// Only the person's own written notes are saved: not a local-only chat (it is
    /// kept anyway), not core's built-in items, not an empty placeholder, not a note
    /// from before the bind (kept), and not a note the cloud holds.
    #[tokio::test]
    async fn the_journal_only_ever_takes_the_persons_own_unsynced_notes() {
        let db = Db::new().await;
        db.add_with(
            "pre-bind",
            "from before the workspace",
            serde_json::json!({}),
        )
        .await;
        db.bind().await;
        db.add("chat", "ai-chat-native").await;
        db.add_with(
            "seeded",
            "built in guidance",
            serde_json::json!({"_seed": {"id": "x"}}),
        )
        .await;
        db.add_with("empty", "", serde_json::json!({})).await;
        db.add("pulled", "text").await;
        db.synced("pulled").await;

        let report = wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        assert_eq!(report.saved, 0);
        assert!(db.has("pre-bind").await && db.has("chat").await);
        assert!(!db.has("seeded").await && !db.has("empty").await && !db.has("pulled").await);
        assert!(db.journal.read_records().is_empty());
        assert!(!db.journal.path().exists(), "nothing written at all");
    }

    /// The saved notes outlive the wipe: an unbind, a new journal handle (a restart)
    /// and the re-sign-in find them, and nothing puts them back into the workspace.
    #[tokio::test]
    async fn saved_notes_survive_the_unbind_and_are_never_replayed() {
        let db = Db::new().await;
        db.bind().await;
        db.add_with("mine", "keep me", serde_json::json!({})).await;
        wipe_workspace_data(&db.ns, &db.state, &db.journal)
            .await
            .unwrap();

        db.state.lock().await.clear_workspace_binding();
        let reopened = Db::journal_at(db.journal.path().to_path_buf());

        assert_eq!(reopened.read_unsynced_notes().len(), 1);
        assert_eq!(reopened.read_unsynced_notes()[0].content, "keep me");
        assert!(reopened.read_all().is_empty(), "not a superseded edit");
        assert!(!db.has("mine").await, "not put back into the database");
    }

    /// The person keeps typing while the wipe runs: the text typed after the first
    /// save is saved too before the note is deleted.
    #[tokio::test]
    async fn text_typed_while_the_wipe_runs_is_saved_before_the_note_goes() {
        let db = Db::new().await;
        db.bind().await;
        db.add_with("first", "first original", serde_json::json!({}))
            .await;
        db.add_with("second", "second original", serde_json::json!({}))
            .await;
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;
        let ns = db.ns.clone();
        let edited = Arc::new(std::sync::atomic::AtomicBool::new(false));

        // The first delete is the moment the person edits whichever note is still there.
        complete_pending_wipe_with(&db.ns, &db.state, &db.journal, move |id, _v| {
            let ns = ns.clone();
            let edited = edited.clone();
            async move {
                if !edited.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    for name in ["first", "second"] {
                        let other = uid(name);
                        if other != id {
                            let v = ns.get_node(&other).await.unwrap().unwrap().version;
                            ns.update_node(
                                &other,
                                v,
                                NodeUpdate {
                                    content: Some(format!("{name} typed during the wipe")),
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                        }
                    }
                }
                ns.delete_node_unchecked(&id)
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("{e}"))
            }
        })
        .await
        .unwrap();

        assert!(!db.has("first").await && !db.has("second").await);
        let texts: Vec<String> = db
            .journal
            .read_unsynced_notes()
            .into_iter()
            .map(|n| n.content)
            .collect();
        assert!(
            texts.iter().any(|t| t.ends_with("typed during the wipe")),
            "the late edit is on disk: {texts:?}"
        );
        for original in ["first original", "second original"] {
            assert!(
                texts.iter().any(|t| t == original),
                "{original} in {texts:?}"
            );
        }
    }

    /// A keystroke lands on the very note being deleted, after its last save and
    /// right before the delete. The delete is checked against the version that was
    /// saved, so it does nothing; the newer text is saved and the note goes on the
    /// next try. Holds for a note the cloud has too (an edit after its confirmed
    /// version is unsynced text).
    #[tokio::test]
    async fn a_keystroke_between_the_last_save_and_the_delete_is_not_lost() {
        let db = Db::new().await;
        db.bind().await;
        db.add_with("mine", "never sent", serde_json::json!({}))
            .await;
        db.add_with("theirs", "text the cloud has", serde_json::json!({}))
            .await;
        {
            let mut st = db.state.lock().await;
            st.mark_synced(&uid("theirs"), 1);
            st.confirm_local(&uid("theirs"), 1);
        }
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;
        let ns = db.ns.clone();
        let typed = Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));

        complete_pending_wipe_with(&db.ns, &db.state, &db.journal, move |id, version| {
            let (ns, typed) = (ns.clone(), typed.clone());
            async move {
                // The first attempt on each note: the person types just before it.
                if typed.lock().unwrap().insert(id.clone()) {
                    ns.update_node(
                        &id,
                        version,
                        NodeUpdate {
                            content: Some("typed in the gap".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                }
                delete_at_version(&ns, &id, version).await
            }
        })
        .await
        .unwrap();

        assert!(!db.has("mine").await && !db.has("theirs").await);
        let texts: Vec<String> = db
            .journal
            .read_unsynced_notes()
            .into_iter()
            .map(|n| n.content)
            .collect();
        assert_eq!(
            texts.iter().filter(|t| *t == "typed in the gap").count(),
            2,
            "both notes' late text is on disk: {texts:?}"
        );
        assert!(
            !texts.iter().any(|t| t == "text the cloud has"),
            "the cloud's text was journaled: {texts:?}"
        );
    }

    /// Every unsynced note is on disk before the first deletion starts, so each one
    /// still names its parent whatever order the nodes are deleted in.
    #[tokio::test]
    async fn all_unsynced_notes_are_saved_before_the_first_delete() {
        let db = Db::new().await;
        db.bind().await;
        db.add("ws-parent", "text").await;
        db.synced("ws-parent").await;
        for name in ["a", "b", "c"] {
            db.add_with(name, &format!("note {name}"), serde_json::json!({}))
                .await;
            db.child_of(name, "ws-parent").await;
        }
        set_terminal(&db.state, WorkspaceTerminal::RemovedPendingWipe).await;
        let on_disk_at_first_delete = Arc::new(StdMutex::new(None::<Vec<Option<String>>>));
        let (ns, journal, seen) = (
            db.ns.clone(),
            db.journal.clone(),
            on_disk_at_first_delete.clone(),
        );

        complete_pending_wipe_with(&db.ns, &db.state, &db.journal, move |id, _v| {
            let (ns, journal, seen) = (ns.clone(), journal.clone(), seen.clone());
            async move {
                seen.lock().unwrap().get_or_insert_with(|| {
                    journal
                        .read_unsynced_notes()
                        .into_iter()
                        .map(|n| n.parent_id)
                        .collect()
                });
                ns.delete_node_unchecked(&id)
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("{e}"))
            }
        })
        .await
        .unwrap();

        let parents = on_disk_at_first_delete.lock().unwrap().clone().unwrap();
        assert_eq!(parents.len(), 3, "all three were saved before any delete");
        assert!(parents
            .iter()
            .all(|p| p.as_deref() == Some(uid("ws-parent").as_str())));
    }
}
